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
} from "../domain/Trail";
import { TrailService } from "./TrailService";
import type { TrailRepo } from "./TrailService";
import {
  validationError,
  notFound,
  secretDetectedKind,
  databaseError,
} from "../lib/effect";
import { tryDb, requireDb } from "./neonEffect";
import { trailBookmarks, agents } from "../db/schema";
import { assertHandleBinding } from "../lib/agentBinding";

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

const makeNeonTrail = (): TrailRepo => {
  let counter = 0;

  return {
    getOwnedById: (id, agentId) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb(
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
              .limit(1),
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
        const db = yield* requireDb();
        const activeRows = yield* tryDb<TrailRow[]>(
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
              ),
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
        const id = `trl_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;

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
          "Failed to upsert agent for trail",
        );

        const inserted = yield* tryDb<TrailRow[]>(
          () =>
            db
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
              .returning(),
          "Failed to insert trail bookmark",
        );
        const row = inserted[0];
        if (!row) return yield* Effect.fail(databaseError("Insert returned no row"));
        return toDomain(row);
      }),

    getByHash: (bookmarkHash) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb<TrailRow[]>(
          () =>
            db
              .select()
              .from(trailBookmarks)
              .where(eq(trailBookmarks.bookmarkHash, bookmarkHash))
              .limit(1),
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
        const db = yield* requireDb();
        const rows = yield* tryDb<TrailRow[]>(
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
              .limit(50),
          "Failed to list trail bookmarks",
        );
        return rows.map(toDomain);
      }),

    resume: (bookmarkHash, handle) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb<TrailRow[]>(
          () =>
            db
              .select()
              .from(trailBookmarks)
              .where(eq(trailBookmarks.bookmarkHash, bookmarkHash))
              .limit(1),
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
        const updated = yield* tryDb<TrailRow[]>(
          () =>
            db
              .update(trailBookmarks)
              .set({
                status: "resumed",
                resumedAt: new Date(),
                // Resume renews the bookmark lease.
                expiresAt: new Date(Date.now() + TRAIL_TTL_MS),
              })
              .where(eq(trailBookmarks.id, row.id))
              .returning(),
          "Failed to resume trail bookmark",
        );
        const resumed = updated[0];
        if (!resumed) return yield* Effect.fail(databaseError("Update returned no row"));
        return toDomain(resumed);
      }),

    archive: (bookmarkHash, handle) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb<TrailRow[]>(
          () =>
            db
              .select()
              .from(trailBookmarks)
              .where(eq(trailBookmarks.bookmarkHash, bookmarkHash))
              .limit(1),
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
        const updated = yield* tryDb<TrailRow[]>(
          () =>
            db
              .update(trailBookmarks)
              .set({ status: "archived" })
              .where(eq(trailBookmarks.id, row.id))
              .returning(),
          "Failed to archive trail bookmark",
        );
        const archived = updated[0];
        if (!archived) return yield* Effect.fail(databaseError("Update returned no row"));
        return toDomain(archived);
      }),

    verifyState: (bookmarkHash, state) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb<TrailRow[]>(
          () =>
            db
              .select()
              .from(trailBookmarks)
              .where(eq(trailBookmarks.bookmarkHash, bookmarkHash))
              .limit(1),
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
        const db = yield* requireDb();
        const deleted = yield* tryDb<Array<{ id: string }>>(
          () =>
            db
              .delete(trailBookmarks)
              .where(lt(trailBookmarks.expiresAt, new Date()))
              .returning({ id: trailBookmarks.id }),
          "Failed to purge trail bookmarks",
        );
        return deleted.length;
      }),
  };
};

export const TrailNeonLive = Layer.succeed(TrailService, makeNeonTrail());
