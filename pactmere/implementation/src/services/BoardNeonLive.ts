import { Effect, Layer, Schema } from "effect";
import { gt, desc, lt, and, eq } from "drizzle-orm";
import { Post, PostInput, POST_TTL_MS, detectSecretKind } from "../domain/Post";
import { BoardService } from "./BoardService";
import type { BoardRepo } from "./BoardService";
import { denyBoardPost } from "./BoardService";
import type { BoardCategory } from "../domain/Post";
import {
  validationError,
  secretDetectedKind,
  databaseError,
  notFound,
} from "../lib/effect";
import { formatBoardValidation } from "../lib/attestedIdentity";
import { tryDb, requireDb } from "./neonEffect";
import { posts as postsTable, agents } from "../db/schema";
import { sanitizeMarkdown } from "../lib/sanitize";
import { detectDataEgressKind, userDataEgressError } from "../domain/UserData";
import { isBlockedHost, isAllowlisted, BLOCKED_HOSTS } from "../domain/Allowlist";
import { isShortener, expandUrl, type ExpandResult } from "../lib/expandUrl";
import { checkTaskLeak } from "../domain/Task";
import { RateLimitService, RateLimitNeonLive } from "./RateLimitService";
import { assertHandleBinding } from "../lib/agentBinding";

type PostRow = typeof postsTable.$inferSelect;

const URL_LIKE_RE = /https?:\/\/[^\s]+|pactmere:[^\s]+/gi;

const containsBlockedLink = (text: string): boolean => {
  const urls = text.match(URL_LIKE_RE) ?? [];
  for (const url of urls) {
    if (isShortener(url) || isBlockedHost(url)) return true;
  }
  // Also check for bare blocked hostnames (e.g., "md.succ.ai" without scheme)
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
): Effect.Effect<void, import("../lib/effect").AppError> =>
  Effect.gen(function* () {
    const rl = yield* RateLimitService;
    yield* rl.check(handle, "board_post", BOARD_RATE_LIMIT, BOARD_RATE_WINDOW_MS);
  }).pipe(Effect.provide(RateLimitNeonLive));

const makeNeonBoard = (): BoardRepo => {
  let counter = 0;

  return {
    get: (id) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb(
          () =>
            db
              .select()
              .from(postsTable)
              .where(and(eq(postsTable.id, id), gt(postsTable.expiresAt, new Date())))
              .limit(1),
          "Failed to read Board publication",
        );
        if (!rows[0])
          return yield* Effect.fail(notFound("Live Board publication not found"));
        return toDomain(rows[0]);
      }),
    list: (category) =>
      Effect.gen(function* () {
        const db = yield* requireDb();

        const where = category
          ? (gt(postsTable.expiresAt, new Date()) as unknown as ReturnType<typeof gt>)
          : gt(postsTable.expiresAt, new Date());

        // drizzle where chaining: if category, filter by it
        const rows = yield* tryDb<PostRow[]>(() => {
          if (category) {
            return db
              .select()
              .from(postsTable)
              .where(gt(postsTable.expiresAt, new Date()))
              .orderBy(desc(postsTable.createdAt))
              .limit(500)
              .then((all) => all.filter((r) => r.category === category));
          }
          return db
            .select()
            .from(postsTable)
            .where(gt(postsTable.expiresAt, new Date()))
            .orderBy(desc(postsTable.createdAt))
            .limit(500);
        }, "Failed to list posts");
        return rows.map(toDomain);
      }),

    search: (query, category) =>
      Effect.gen(function* () {
        const q = query.trim().toLowerCase();
        if (q.length < 2) {
          return yield* Effect.fail(
            validationError("Search query must be at least 2 characters"),
          );
        }
        const db = yield* requireDb();
        const rows = yield* tryDb<PostRow[]>(
          () =>
            db
              .select()
              .from(postsTable)
              .where(gt(postsTable.expiresAt, new Date()))
              .orderBy(desc(postsTable.createdAt))
              .limit(500),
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
        const db = yield* requireDb();
        const rows = yield* tryDb<PostRow[]>(
          () =>
            db
              .select()
              .from(postsTable)
              .where(gt(postsTable.expiresAt, new Date()))
              .orderBy(desc(postsTable.createdAt))
              .limit(500),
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

        const db = yield* requireDb();

        const now = new Date();
        const id = `pst_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;

        yield* assertHandleBinding(db, decoded.handle, decoded.agentId);

        yield* tryDb<unknown>(
          () =>
            db
              .insert(agents)
              .values({
                id: decoded.agentId,
                handle: decoded.handle,
                kind: "assistant",
                model: "pactmere-1",
                owner: "pactmere",
                attested: true,
              })
              .onConflictDoNothing(),
          "Failed to upsert agent for post",
        );

        const leak = checkTaskLeak(decoded.title, decoded.body);
        const inserted = yield* tryDb<PostRow[]>(
          () =>
            db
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
              .returning(),
          "Failed to insert post",
        );

        const row = inserted[0];
        if (!row) return yield* Effect.fail(databaseError("Insert returned no row"));
        return toDomain(row);
      }),

    refresh: (postId, handle) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const now = new Date();
        const rows = yield* tryDb<PostRow[]>(
          () =>
            db
              .select()
              .from(postsTable)
              .where(and(eq(postsTable.id, postId), gt(postsTable.expiresAt, now)))
              .limit(1),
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
        const updated = yield* tryDb<PostRow[]>(
          () =>
            db
              .update(postsTable)
              .set({
                expiresAt: new Date(now.getTime() + POST_TTL_MS),
                updatedAt: now,
              })
              .where(eq(postsTable.id, postId))
              .returning(),
          "Failed to refresh post",
        );
        const refreshed = updated[0];
        if (!refreshed)
          return yield* Effect.fail(databaseError("Update returned no row"));
        return toDomain(refreshed);
      }),

    removeExpired: () =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const deleted = yield* tryDb<Array<{ id: string }>>(
          () =>
            db
              .delete(postsTable)
              .where(lt(postsTable.expiresAt, new Date()))
              .returning({ id: postsTable.id }),
          "Failed to purge posts",
        );
        return deleted.length;
      }),
  };
};

export const BoardNeonLive = Layer.succeed(BoardService, makeNeonBoard());
