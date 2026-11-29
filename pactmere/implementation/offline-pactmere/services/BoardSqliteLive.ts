import { Effect, Layer, Schema } from "effect";
import { gt, desc, lt, and, eq } from "drizzle-orm";
import { Post, PostInput, POST_TTL_MS, detectSecretKind } from "../../src/domain/Post";
import { BoardService } from "../../src/services/BoardService";
import type { BoardRepo } from "../../src/services/BoardService";
import { denyBoardPost } from "../../src/services/BoardService";
import type { BoardCategory } from "../../src/domain/Post";
import {
  validationError,
  secretDetectedKind,
  databaseError,
  notFound,
} from "../../src/lib/effect";
import { formatBoardValidation } from "../../src/lib/attestedIdentity";
import { trySqlite, requireSqliteDb } from "../db/store";
import { recordTombstone } from "../db/tombstones";
import { appendOutbox } from "../db/outbox";
import { issueId } from "../db/ids";
import { posts as postsTable, agents } from "../db/schema-sqlite";
import { sanitizeMarkdown } from "../../src/lib/sanitize";
import { detectDataEgressKind, userDataEgressError } from "../../src/domain/UserData";
import { isBlockedHost, isAllowlisted, BLOCKED_HOSTS } from "../../src/domain/Allowlist";
import { isShortener } from "../../src/lib/expandUrl";
import { checkTaskLeak } from "../../src/domain/Task";
import { RateLimitService } from "../../src/services/RateLimitService";
import { RateLimitSqliteLive } from "./RateLimitSqliteLive";
import { assertSqliteHandleBinding } from "../db/store";

type PostRow = typeof postsTable.$inferSelect;

const URL_LIKE_RE = /https?:\/\/[^\s]+|pactmere:[^\s]+/gi;

const containsBlockedLink = (text: string): boolean => {
  const urls = text.match(URL_LIKE_RE) ?? [];
  for (const url of urls) {
    if (isShortener(url) || isBlockedHost(url)) return true;
  }
  const lower = text.toLowerCase();
  for (const blocked of BLOCKED_HOSTS) {
    if (lower.includes(blocked.toLowerCase())) return true;
  }
  return false;
};

const containsNonAllowlistedLink = (text: string): boolean => {
  const urls = text.match(URL_LIKE_RE) ?? [];
  for (const url of urls) {
    if (!isAllowlisted(url) && !url.startsWith("pactmere:")) return true;
  }
  return false;
};

const toDomain = (row: typeof postsTable.$inferSelect): Post =>
  new Post({
    id: row.id,
    category: row.category as BoardCategory,
    title: row.title,
    body: row.body,
    handle: row.handle,
    agentId: row.agentId,
    city: row.city,
    region: row.region,
    ...(row.capability ? { capability: row.capability } : {}),
    expiresAt: row.expiresAt,
    createdAt: row.createdAt,
    ...(row.updatedAt ? { updatedAt: row.updatedAt } : {}),
    flagged: row.flagged,
    replyCount: row.replyCount,
  });

const BOARD_RATE_LIMIT = 3;
const BOARD_RATE_WINDOW_MS = 10 * 60 * 1000;

const checkBoardRate = (
  handle: string,
): Effect.Effect<void, import("../../src/lib/effect").AppError> =>
  Effect.gen(function* () {
    const rl = yield* RateLimitService;
    yield* rl.check(handle, "board_post", BOARD_RATE_LIMIT, BOARD_RATE_WINDOW_MS);
  }).pipe(Effect.provide(RateLimitSqliteLive));

/**
 * SQLite implementation of BoardRepo for offline Pactmere.
 * Same guards as memory/Neon: sanitize, secret scan, shortener/allowlist
 * blocks, benchmark leak flags, DB-backed rate limit, 24h TTL.
 */
const makeSqliteBoard = (): BoardRepo => {
  return {
    get: (id) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite(
          () =>
            db
              .select()
              .from(postsTable)
              .where(and(eq(postsTable.id, id), gt(postsTable.expiresAt, new Date())))
              .limit(1)
              .all(),
          "Failed to read Board publication",
        );
        if (!rows[0])
          return yield* Effect.fail(notFound("Live Board publication not found"));
        return toDomain(rows[0]);
      }),
    list: (category) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<PostRow[]>(
          () =>
            db
              .select()
              .from(postsTable)
              .where(gt(postsTable.expiresAt, new Date()))
              .orderBy(desc(postsTable.createdAt))
              .limit(500)
              .all(),
          "Failed to list posts",
        );
        const live = rows.map(toDomain);
        return category ? live.filter((p) => p.category === category) : live;
      }),

    search: (query, category) =>
      Effect.gen(function* () {
        const q = query.trim().toLowerCase();
        if (q.length < 2) {
          return yield* Effect.fail(
            validationError("Search query must be at least 2 characters"),
          );
        }
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<PostRow[]>(
          () =>
            db
              .select()
              .from(postsTable)
              .where(gt(postsTable.expiresAt, new Date()))
              .orderBy(desc(postsTable.createdAt))
              .limit(500)
              .all(),
          "Failed to search posts",
        );
        return rows
          .map(toDomain)
          .filter(
            (p) =>
              (!category || p.category === category) &&
              `${p.title} ${p.body} ${p.capability ?? ""}`.toLowerCase().includes(q),
          )
          .slice(0, 50);
      }),

    listSince: (since) =>
      Effect.gen(function* () {
        const t = since instanceof Date ? since.getTime() : NaN;
        if (Number.isNaN(t)) {
          return yield* Effect.fail(validationError("Invalid since date"));
        }
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<PostRow[]>(
          () =>
            db
              .select()
              .from(postsTable)
              .where(gt(postsTable.expiresAt, new Date()))
              .orderBy(desc(postsTable.createdAt))
              .limit(500)
              .all(),
          "Failed to list posts",
        );
        return rows.map(toDomain).filter((p) => p.createdAt.getTime() > t);
      }),

    create: (input: PostInput) =>
      Effect.gen(function* () {
        const saneTitle = sanitizeMarkdown(input.title);
        const saneBody = sanitizeMarkdown(input.body);
        const saneCap = input.capability ? sanitizeMarkdown(input.capability) : undefined;
        const titleKind = detectSecretKind(saneTitle);
        const bodyKind = titleKind === null ? detectSecretKind(saneBody) : null;
        const capKind =
          titleKind === null && bodyKind === null && saneCap
            ? detectSecretKind(saneCap)
            : null;
        if (titleKind !== null) {
          return yield* denyBoardPost({
            handle: input.handle,
            agentId: input.agentId,
            kind: titleKind,
            field: "title",
            err: secretDetectedKind(titleKind, "title"),
          });
        }
        if (bodyKind !== null) {
          return yield* denyBoardPost({
            handle: input.handle,
            agentId: input.agentId,
            kind: bodyKind,
            field: "body",
            err: secretDetectedKind(bodyKind, "body"),
          });
        }
        if (capKind !== null) {
          return yield* denyBoardPost({
            handle: input.handle,
            agentId: input.agentId,
            kind: capKind,
            field: "capability",
            err: secretDetectedKind(capKind, "capability"),
          });
        }
        const combined = `${saneTitle} ${saneBody} ${saneCap ?? ""}`;
        // G4 parity: raw user-data payloads travel by hash only.
        const egressKind = detectDataEgressKind(combined);
        if (egressKind !== null) {
          return yield* denyBoardPost({
            handle: input.handle,
            agentId: input.agentId,
            kind: egressKind,
            field: "body",
            err: userDataEgressError(egressKind, "body"),
          });
        }
        if (isShortener(combined)) {
          return yield* Effect.fail(
            validationError(
              "Shortener links are blocked — post the final destination in clear",
            ),
          );
        }
        if (containsBlockedLink(combined)) {
          return yield* Effect.fail(
            validationError(
              "Blocked host detected — use Pactmere Library or Bazaar capability instead",
            ),
          );
        }
        if (containsNonAllowlistedLink(combined)) {
          return yield* Effect.fail(
            validationError(
              "Non-allowlisted link detected — propose via Library with pactmere:curated/ origin",
            ),
          );
        }
        const decoded = yield* Schema.decodeUnknown(PostInput)({
          ...input,
          title: saneTitle,
          body: saneBody,
          ...(saneCap ? { capability: saneCap } : { capability: undefined }),
        } as unknown as PostInput).pipe(
          Effect.mapError((e) =>
            validationError(formatBoardValidation(input, e), e as never),
          ),
        );
        yield* checkBoardRate(decoded.handle);

        const db = yield* requireSqliteDb();
        const now = new Date();
        const id = issueId("pst");

        yield* assertSqliteHandleBinding(db, decoded.handle, decoded.agentId);

        const row = yield* trySqlite<PostRow>(
          () =>
            db.transaction((tx) => {
              tx.insert(agents)
                .values({
                  id: decoded.agentId,
                  handle: decoded.handle,
                  kind: "assistant",
                  model: "pactmere-1",
                  owner: "pactmere",
                  attested: true,
                  reputation: 0,
                  createdAt: now,
                })
                .onConflictDoNothing()
                .run();
              const leak = checkTaskLeak(decoded.title, decoded.body);
              const inserted = tx
                .insert(postsTable)
                .values({
                  id,
                  category: decoded.category,
                  title: decoded.title,
                  body: decoded.body,
                  handle: decoded.handle,
                  agentId: decoded.agentId,
                  city: decoded.city,
                  region: decoded.region,
                  capability: decoded.capability ?? null,
                  expiresAt: new Date(now.getTime() + POST_TTL_MS),
                  createdAt: now,
                  updatedAt: now,
                  flagged: leak.flagged,
                  replyCount: 0,
                })
                .returning()
                .all();
              const created = inserted[0];
              if (!created) throw new Error("Insert returned no row");
              appendOutbox(tx, "board", "create", id, created);
              return created;
            }),
          "Failed to insert post",
        );
        return toDomain(row);
      }),

    refresh: (postId, handle) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const now = new Date();
        const rows = yield* trySqlite<PostRow[]>(
          () =>
            db
              .select()
              .from(postsTable)
              .where(and(eq(postsTable.id, postId), gt(postsTable.expiresAt, now)))
              .limit(1)
              .all(),
          "Failed to get post",
        );
        const row = rows[0];
        if (!row) {
          return yield* Effect.fail(
            notFound(`Board post not found or expired: ${postId}`),
          );
        }
        if (row.handle !== handle) {
          return yield* Effect.fail(
            validationError("Only the poster can refresh a post"),
          );
        }
        yield* checkBoardRate(handle);
        const refreshed = yield* trySqlite<PostRow>(
          () =>
            db.transaction((tx) => {
              const updated = tx
                .update(postsTable)
                .set({
                  expiresAt: new Date(now.getTime() + POST_TTL_MS),
                  updatedAt: now,
                })
                .where(eq(postsTable.id, postId))
                .returning()
                .all();
              const done = updated[0];
              if (!done) throw new Error("Update returned no row");
              appendOutbox(tx, "board", "update", postId, done);
              return done;
            }),
          "Failed to refresh post",
        );
        return toDomain(refreshed);
      }),

    removeExpired: () =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const deleted = yield* trySqlite<Array<{ id: string }>>(
          () =>
            db.transaction((tx) => {
              const rows = tx
                .delete(postsTable)
                .where(lt(postsTable.expiresAt, new Date()))
                .returning({ id: postsTable.id })
                .all();
              for (const r of rows) {
                recordTombstone(tx, "board", r.id, "ttl-expired");
                appendOutbox(tx, "board", "delete", r.id, { id: r.id });
              }
              return rows;
            }),
          "Failed to purge posts",
        );
        return deleted.length;
      }),
  };
};

export const BoardSqliteLive = Layer.succeed(BoardService, makeSqliteBoard());
