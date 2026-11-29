import { Effect, Layer, Schema } from "effect";
import { eq, gt, desc, and, lt } from "drizzle-orm";
import {
  TrailBookmark,
  TrailInput,
  TRAIL_TTL_MS,
  TRAIL_MAX_ACTIVE_PER_HANDLE,
  hashTrailState,
  hashTrailBookmark,
  validateTrailContent,
  sanitizeTrailFields,
} from "../../src/domain/Trail";
import { TrailService } from "../../src/services/TrailService";
import type { TrailRepo } from "../../src/services/TrailService";
import {
  validationError,
  notFound,
  secretDetectedKind,
  databaseError,
} from "../../src/lib/effect";
import { trySqlite, requireSqliteDb } from "../db/store";
import { appendOutbox } from "../db/outbox";
import { recordTombstone } from "../db/tombstones";
import { issueId } from "../db/ids";
import { trailBookmarks, agents } from "../db/schema-sqlite";
import { assertSqliteHandleBinding } from "../db/store";

type TrailRow = typeof trailBookmarks.$inferSelect;

const toDomain = (row: typeof trailBookmarks.$inferSelect): TrailBookmark =>
  new TrailBookmark({
    id: row.id,
    handle: row.handle,
    agentId: row.agentId,
    label: row.label,
    summary: row.summary,
    stateHash: row.stateHash,
    bookmarkHash: row.bookmarkHash,
    ...(row.gardenSessionId ? { gardenSessionId: row.gardenSessionId } : {}),
    status: row.status as TrailBookmark["status"],
    createdAt: row.createdAt,
    expiresAt: row.expiresAt,
    ...(row.resumedAt ? { resumedAt: row.resumedAt } : {}),
  });

/**
 * SQLite implementation of TrailRepo for offline Pactmere.
 * Same rules as memory/Neon: active cap per handle, owner-only
 * resume/archive, hash verified state. Swap with one Layer change.
 */
const makeSqliteTrail = (): TrailRepo => {
  return {
    getOwnedById: (id, agentId) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite(
          () =>
            db
              .select()
              .from(trailBookmarks)
              .where(
                and(
                  eq(trailBookmarks.id, id),
                  eq(trailBookmarks.agentId, agentId),
                  gt(trailBookmarks.expiresAt, new Date()),
                ),
              )
              .limit(1)
              .all(),
          "Failed to read owned Trail publication",
        );
        if (!rows[0])
          return yield* Effect.fail(notFound("Owned live Trail publication not found"));
        return toDomain(rows[0]);
      }),
    leave: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(TrailInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid trail input", e as never)),
        );
        const bad = validateTrailContent(decoded.label, decoded.summary, decoded.state);
        if (bad) {
          const [kind, field] = bad.includes(" in ")
            ? bad.split(" in ")
            : [bad, "summary"];
          return yield* Effect.fail(secretDetectedKind(kind ?? bad, field ?? "summary"));
        }
        const db = yield* requireSqliteDb();
        const activeRows = yield* trySqlite<TrailRow[]>(
          () =>
            db
              .select()
              .from(trailBookmarks)
              .where(
                and(
                  eq(trailBookmarks.handle, decoded.handle),
                  eq(trailBookmarks.status, "active"),
                  gt(trailBookmarks.expiresAt, new Date()),
                ),
              )
              .all(),
          "Failed to count active trail bookmarks",
        );
        if (activeRows.length >= TRAIL_MAX_ACTIVE_PER_HANDLE) {
          return yield* Effect.fail(
            validationError(
              `Trail: @${decoded.handle} already has ${TRAIL_MAX_ACTIVE_PER_HANDLE} active bookmarks — archive one first`,
            ),
          );
        }
        const clean = sanitizeTrailFields(decoded.label, decoded.summary);
        const stateHash = hashTrailState(decoded.state);
        const bookmarkHash = hashTrailBookmark(
          clean.label,
          clean.summary,
          stateHash,
          decoded.agentId,
        );
        const now = new Date();
        const id = issueId("trl");

        yield* assertSqliteHandleBinding(db, decoded.handle, decoded.agentId);

        yield* trySqlite<unknown>(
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
                reputation: 0,
                createdAt: now,
              })
              .onConflictDoNothing()
              .run(),
          "Failed to upsert agent for trail",
        );

        const row = yield* trySqlite<TrailRow>(
          () =>
            db.transaction((tx) => {
              const inserted = tx
                .insert(trailBookmarks)
                .values({
                  id,
                  handle: decoded.handle,
                  agentId: decoded.agentId,
                  label: clean.label,
                  summary: clean.summary,
                  stateHash,
                  bookmarkHash,
                  gardenSessionId: decoded.gardenSessionId ?? null,
                  status: "active",
                  createdAt: now,
                  expiresAt: new Date(now.getTime() + TRAIL_TTL_MS),
                })
                .returning()
                .all();
              const left = inserted[0];
              if (!left) throw new Error("Insert returned no row");
              appendOutbox(tx, "trail", "create", id, left);
              return left;
            }),
          "Failed to insert trail bookmark",
        );
        return toDomain(row);
      }),

    getByHash: (bookmarkHash) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<TrailRow[]>(
          () =>
            db
              .select()
              .from(trailBookmarks)
              .where(eq(trailBookmarks.bookmarkHash, bookmarkHash))
              .limit(1)
              .all(),
          "Failed to get trail bookmark",
        );
        const row = rows[0];
        if (!row) {
          return yield* Effect.fail(
            notFound(`Trail bookmark not found: ${bookmarkHash.slice(0, 12)}…`),
          );
        }
        if (row.expiresAt.getTime() < Date.now()) {
          return yield* Effect.fail(validationError("Trail bookmark expired"));
        }
        return toDomain(row);
      }),

    listByHandle: (handle) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<TrailRow[]>(
          () =>
            db
              .select()
              .from(trailBookmarks)
              .where(
                and(
                  eq(trailBookmarks.handle, handle),
                  gt(trailBookmarks.expiresAt, new Date()),
                ),
              )
              .orderBy(desc(trailBookmarks.createdAt))
              .limit(50)
              .all(),
          "Failed to list trail bookmarks",
        );
        return rows.map(toDomain);
      }),

    resume: (bookmarkHash, handle) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<TrailRow[]>(
          () =>
            db
              .select()
              .from(trailBookmarks)
              .where(eq(trailBookmarks.bookmarkHash, bookmarkHash))
              .limit(1)
              .all(),
          "Failed to get trail bookmark",
        );
        const row = rows[0];
        if (!row) {
          return yield* Effect.fail(
            notFound(`Trail bookmark not found: ${bookmarkHash.slice(0, 12)}…`),
          );
        }
        if (row.handle !== handle) {
          return yield* Effect.fail(
            validationError("Only the owner can resume a Trail bookmark"),
          );
        }
        if (row.status !== "active") {
          return yield* Effect.fail(
            validationError(`Trail bookmark is ${row.status}, not active`),
          );
        }
        if (row.expiresAt.getTime() < Date.now()) {
          return yield* Effect.fail(validationError("Trail bookmark expired"));
        }
        const updated = yield* trySqlite<TrailRow[]>(
          () =>
            db
              .update(trailBookmarks)
              .set({
                status: "resumed",
                resumedAt: new Date(),
                // Resume renews the bookmark lease. No outbox entry:
                // renewal is a local lease touch.
                expiresAt: new Date(Date.now() + TRAIL_TTL_MS),
              })
              .where(eq(trailBookmarks.id, row.id))
              .returning()
              .all(),
          "Failed to resume trail bookmark",
        );
        const resumed = updated[0];
        if (!resumed) return yield* Effect.fail(databaseError("Update returned no row"));
        return toDomain(resumed);
      }),

    archive: (bookmarkHash, handle) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<TrailRow[]>(
          () =>
            db
              .select()
              .from(trailBookmarks)
              .where(eq(trailBookmarks.bookmarkHash, bookmarkHash))
              .limit(1)
              .all(),
          "Failed to get trail bookmark",
        );
        const row = rows[0];
        if (!row) {
          return yield* Effect.fail(
            notFound(`Trail bookmark not found: ${bookmarkHash.slice(0, 12)}…`),
          );
        }
        if (row.handle !== handle) {
          return yield* Effect.fail(
            validationError("Only the owner can archive a Trail bookmark"),
          );
        }
        const updated = yield* trySqlite<TrailRow[]>(
          () =>
            db
              .update(trailBookmarks)
              .set({ status: "archived" })
              .where(eq(trailBookmarks.id, row.id))
              .returning()
              .all(),
          "Failed to archive trail bookmark",
        );
        const archived = updated[0];
        if (!archived) return yield* Effect.fail(databaseError("Update returned no row"));
        return toDomain(archived);
      }),

    verifyState: (bookmarkHash, state) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<TrailRow[]>(
          () =>
            db
              .select()
              .from(trailBookmarks)
              .where(eq(trailBookmarks.bookmarkHash, bookmarkHash))
              .limit(1)
              .all(),
          "Failed to get trail bookmark",
        );
        const row = rows[0];
        if (!row) {
          return yield* Effect.fail(
            notFound(`Trail bookmark not found: ${bookmarkHash.slice(0, 12)}…`),
          );
        }
        return hashTrailState(state) === row.stateHash;
      }),

    purgeExpired: () =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const deleted = yield* trySqlite<Array<{ id: string }>>(
          () =>
            db.transaction((tx) => {
              const rows = tx
                .delete(trailBookmarks)
                .where(lt(trailBookmarks.expiresAt, new Date()))
                .returning({ id: trailBookmarks.id })
                .all();
              for (const r of rows) {
                recordTombstone(tx, "trail", r.id, "ttl-expired");
                appendOutbox(tx, "trail", "delete", r.id, { id: r.id });
              }
              return rows;
            }),
          "Failed to purge trail bookmarks",
        );
        return deleted.length;
      }),
  };
};

export const TrailSqliteLive = Layer.succeed(TrailService, makeSqliteTrail());
