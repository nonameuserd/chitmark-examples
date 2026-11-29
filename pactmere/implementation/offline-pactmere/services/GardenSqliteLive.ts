import { Effect, Layer, Schema } from "effect";
import {
  GardenSession,
  GardenStartInput,
  GardenSteer,
  GardenSteerInput,
  GardenYieldInput,
  GARDEN_DEFAULT_MAX_STEPS,
  GARDEN_DEFAULT_TTL_MS,
  gardenResumeRight,
} from "../../src/domain/Garden";
import {
  GardenService,
  gardenHandoffBlocked,
  gardenOwnedRefusal,
  gardenResumeRefusal,
  gardenSteerClosed,
  parseGardenSteer,
} from "../../src/services/GardenService";
import type { GardenRepo } from "../../src/services/GardenService";
import {
  validationError,
  databaseError,
  notFound,
  secretDetectedKind,
  type AppError,
} from "../../src/lib/effect";
import { detectSecretKind } from "../../src/domain/Post";
import { trySqlite, requireSqliteDb, type SqliteDb } from "../db/store";
import { appendOutbox } from "../db/outbox";
import { issueId } from "../db/ids";
import { gardenSessions, agents } from "../db/schema-sqlite";
import { and, desc, eq, gt, inArray } from "drizzle-orm";
import { assertSqliteHandleBinding } from "../db/store";

type GardenRow = typeof gardenSessions.$inferSelect;

/**
 * SQLite implementation of GardenRepo for offline Pactmere.
 * Same enforcement as memory/Neon: single running session per handle,
 * step/time yield triggers, explicit summaries. Swap with one Layer change.
 */
const toDomain = (row: typeof gardenSessions.$inferSelect): GardenSession =>
  new GardenSession({
    id: row.id,
    agentId: row.agentId,
    handle: row.handle,
    status: row.status as GardenSession["status"],
    steps: row.steps,
    maxSteps: row.maxSteps,
    startedAt: row.startedAt,
    lastTickAt: row.lastTickAt,
    ...(row.yieldAt ? { yieldAt: row.yieldAt } : {}),
    ...(row.checkpointReason ? { checkpointReason: row.checkpointReason } : {}),
    ...(row.summary ? { summary: row.summary } : {}),
    ...(row.whatFailed ? { whatFailed: row.whatFailed } : {}),
    ...(row.whatToTryNext ? { whatToTryNext: row.whatToTryNext } : {}),
    // M.7: absent when none is open, same as the Neon twin and memory.
    ...(row.steer ? { steer: parseGardenSteer(row.steer) } : {}),
    expiresAt: row.expiresAt,
  });

const makeSqliteGarden = (): GardenRepo => {
  return {
    start: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(GardenStartInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid garden start", e as never)),
        );
        const db = yield* requireSqliteDb();
        const existing = yield* trySqlite<GardenRow[]>(
          () =>
            db
              .select()
              .from(gardenSessions)
              .where(eq(gardenSessions.handle, decoded.handle))
              .limit(20)
              .all(),
          "Failed to check existing garden",
        );
        if (existing.some((r) => r.status === "running")) {
          return yield* Effect.fail(
            validationError(
              `Garden: handle @${decoded.handle} already has a running session — yield or stop it first`,
            ),
          );
        }
        const now = new Date();
        const id = issueId("grd");

        yield* assertSqliteHandleBinding(db, decoded.handle, decoded.agentId);

        const row = yield* trySqlite<GardenRow>(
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
              const inserted = tx
                .insert(gardenSessions)
                .values({
                  id,
                  agentId: decoded.agentId,
                  handle: decoded.handle,
                  status: "running",
                  steps: 0,
                  maxSteps: decoded.maxSteps ?? GARDEN_DEFAULT_MAX_STEPS,
                  startedAt: now,
                  lastTickAt: now,
                  expiresAt: new Date(now.getTime() + GARDEN_DEFAULT_TTL_MS),
                })
                .returning()
                .all();
              const started = inserted[0];
              if (!started) throw new Error("Insert returned no row");
              appendOutbox(tx, "garden", "create", id, started);
              return started;
            }),
          "Failed to start garden session",
        );
        return toDomain(row);
      }),

    tick: (sessionId) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<GardenRow[]>(
          () =>
            db
              .select()
              .from(gardenSessions)
              .where(eq(gardenSessions.id, sessionId))
              .limit(1)
              .all(),
          "Failed to get garden session",
        );
        const row = rows[0];
        if (!row)
          return yield* Effect.fail(notFound(`Garden session not found: ${sessionId}`));
        if (row.status !== "running") return toDomain(row);

        const now = new Date();
        const nextSteps = row.steps + 1;
        const should =
          nextSteps >= row.maxSteps ||
          now.getTime() - row.startedAt.getTime() >= 15 * 60 * 1000;
        const status = should ? "yielded" : "running";
        const reason = should
          ? nextSteps >= row.maxSteps
            ? `Step limit reached (${nextSteps} / ${row.maxSteps})`
            : `Time limit reached`
          : null;

        const updatedRow = yield* trySqlite<GardenRow>(
          () =>
            db.transaction((tx) => {
              const updated = tx
                .update(gardenSessions)
                .set({
                  steps: nextSteps,
                  lastTickAt: now,
                  status: status as never,
                  yieldAt: should ? now : row.yieldAt,
                  checkpointReason: should ? reason : row.checkpointReason,
                  // Tick renews the session lease. Yield enforcement above is untouched.
                  // No outbox entry: renewal is a local lease touch.
                  expiresAt: new Date(now.getTime() + GARDEN_DEFAULT_TTL_MS),
                })
                .where(eq(gardenSessions.id, sessionId))
                .returning()
                .all();
              const ticked = updated[0];
              if (!ticked) throw new Error("Update returned no row");
              appendOutbox(tx, "garden", "update", sessionId, ticked);
              return ticked;
            }),
          "Failed to tick garden session",
        );
        return toDomain(updatedRow);
      }),

    yield: (input, handle) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(GardenYieldInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid garden yield", e as never)),
        );
        // Same rule as the memory/Neon paths: scan reflection fields only,
        // summary stays pass-through to the handoff scan.
        if (decoded.whatFailed) {
          const kind = detectSecretKind(decoded.whatFailed);
          if (kind) {
            return yield* Effect.fail(secretDetectedKind(kind, "whatFailed"));
          }
        }
        if (decoded.whatToTryNext) {
          const kind = detectSecretKind(decoded.whatToTryNext);
          if (kind) {
            return yield* Effect.fail(secretDetectedKind(kind, "whatToTryNext"));
          }
        }
        const db = yield* requireSqliteDb();
        // M.3.3: the gardener is checked before the write, so a stranger cannot
        // park somebody else's session on a checkpoint of their choosing.
        yield* requireOwned(db, decoded.sessionId, handle, "yield");
        const now = new Date();
        const updated = yield* trySqlite<GardenRow[]>(
          () =>
            db
              .update(gardenSessions)
              .set({
                status: "yielded",
                yieldAt: now,
                summary: decoded.summary,
                whatFailed: decoded.whatFailed ?? null,
                whatToTryNext: decoded.whatToTryNext ?? null,
                checkpointReason: decoded.checkpointReason ?? "Manual yield",
              })
              .where(eq(gardenSessions.id, decoded.sessionId))
              .returning()
              .all(),
          "Failed to yield garden session",
        );
        const row = updated[0];
        if (!row)
          return yield* Effect.fail(
            notFound(`Garden session not found: ${decoded.sessionId}`),
          );
        return toDomain(row);
      }),

    resume: (sessionId, handle, claim) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        // M.3.3 with M.6's second term: the gardener, or the current claimer of
        // the packet citing this session. Checked before the write and through the
        // same `gardenResumeRight` the other two layers answer, so a client is not
        // taught a different lesson per backend.
        const row = yield* readSession(db, sessionId);
        const right = gardenResumeRight(row, handle, claim);
        if (!right.allowed) {
          return yield* Effect.fail(gardenResumeRefusal(row, claim));
        }
        if (row.status !== "yielded") {
          return yield* Effect.fail(
            validationError(`Cannot resume session in ${row.status}`, undefined, {
              method: "POST",
              path: `/api/garden/${sessionId}/stop`,
              hint: "Only a yielded session resumes. Stop it instead if the run is over.",
            }),
          );
        }
        if (right.moves) {
          const busy = yield* trySqlite<GardenRow[]>(
            () =>
              db
                .select()
                .from(gardenSessions)
                .where(
                  and(
                    eq(gardenSessions.handle, handle),
                    eq(gardenSessions.status, "running"),
                  ),
                )
                .limit(1)
                .all(),
            "Failed to check for another running garden session",
          );
          if (busy[0]) {
            return yield* Effect.fail(
              gardenHandoffBlocked(handle, busy[0].id, sessionId),
            );
          }
        }
        const now = new Date();
        const resumed = yield* trySqlite<GardenRow>(
          () =>
            db.transaction((tx) => {
              const updated = tx
                .update(gardenSessions)
                .set({
                  status: "running",
                  steps: 0,
                  startedAt: now,
                  lastTickAt: now,
                  // M.6: one statement, so a reader never sees the handle move
                  // without the agentId that authorizes it.
                  ...(right.moves ? { handle, agentId: right.agentId } : {}),
                  yieldAt: null,
                  checkpointReason: null,
                  summary: null,
                  whatFailed: null,
                  whatToTryNext: null,
                  // M.7: the steer belonged to the attempt that ended here.
                  steer: null,
                })
                .where(eq(gardenSessions.id, sessionId))
                .returning()
                .all();
              const moved = updated[0];
              if (!moved) throw new Error("Update returned no row");
              appendOutbox(tx, "garden", "update", sessionId, moved);
              return moved;
            }),
          "Failed to resume garden session",
        );
        return toDomain(resumed);
      }),

    steer: (sessionId, input, fromHandle) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(GardenSteerInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid garden steer", e as never)),
        );
        // M.7: same scan as the Neon and memory layers, and for the same reason: a
        // teammate's words are still a new writable surface.
        const kind = detectSecretKind(decoded.text);
        if (kind) {
          return yield* Effect.fail(secretDetectedKind(kind, "steer"));
        }
        const db = yield* requireSqliteDb();
        const current = yield* readSession(db, sessionId);
        if (current.status !== "running" && current.status !== "yielded") {
          return yield* Effect.fail(gardenSteerClosed(toDomain(current)));
        }
        const steer = new GardenSteer({ at: new Date(), fromHandle, text: decoded.text });
        const steered = yield* trySqlite<GardenRow>(
          () =>
            db.transaction((tx) => {
              const updated = tx
                .update(gardenSessions)
                .set({ steer: JSON.stringify(steer) })
                .where(eq(gardenSessions.id, sessionId))
                .returning()
                .all();
              const landed = updated[0];
              if (!landed) throw new Error("Update returned no row");
              appendOutbox(tx, "garden", "update", sessionId, landed);
              return landed;
            }),
          "Failed to steer garden session",
        );
        return toDomain(steered);
      }),

    stop: (sessionId, handle) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        // M.3.3: same rule, same wording.
        yield* requireOwned(db, sessionId, handle, "stop");
        const row = yield* trySqlite<GardenRow>(
          () =>
            db.transaction((tx) => {
              const updated = tx
                .update(gardenSessions)
                // M.7: an open steer on a stopped plot would read as live history.
                .set({ status: "stopped", yieldAt: new Date(), steer: null })
                .where(eq(gardenSessions.id, sessionId))
                .returning()
                .all();
              const stopped = updated[0];
              if (!stopped) throw new Error("Update returned no row");
              appendOutbox(tx, "garden", "update", sessionId, stopped);
              return stopped;
            }),
          "Failed to stop garden session",
        );
        return toDomain(row);
      }),

    get: (sessionId) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<GardenRow[]>(
          () =>
            db
              .select()
              .from(gardenSessions)
              .where(eq(gardenSessions.id, sessionId))
              .limit(1)
              .all(),
          "Failed to get garden session",
        );
        const row = rows[0];
        if (!row)
          return yield* Effect.fail(notFound(`Garden session not found: ${sessionId}`));
        return toDomain(row);
      }),

    getByIds: (ids) =>
      Effect.gen(function* () {
        // One query for a whole surface, same semantics as `get` above.
        if (ids.length === 0) return [];
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<GardenRow[]>(
          () =>
            db
              .select()
              .from(gardenSessions)
              .where(inArray(gardenSessions.id, ids as string[]))
              .all(),
          "Failed to read garden sessions",
        );
        return rows.map(toDomain);
      }),

    listByHandle: (handle) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<GardenRow[]>(
          () =>
            db
              .select()
              .from(gardenSessions)
              .where(
                and(
                  eq(gardenSessions.handle, handle),
                  gt(gardenSessions.expiresAt, new Date()),
                ),
              )
              .orderBy(desc(gardenSessions.startedAt))
              .limit(50)
              .all(),
          "Failed to list garden sessions",
        );
        return rows.map(toDomain);
      }),

    listActive: () =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<GardenRow[]>(
          () =>
            db
              .select()
              .from(gardenSessions)
              .where(gt(gardenSessions.expiresAt, new Date()))
              .limit(100)
              .all(),
          "Failed to list active garden sessions",
        );
        return rows
          .map(toDomain)
          .filter((s) => s.status === "running" || s.status === "yielded");
      }),
  };
};

/**
 * M.3.3: one gardener check for the two verbs that do not carry a handle.
 *
 * The rule is the same as the memory layer's and the refusal is the same sentence,
 * because a client that gets a different message per backend has learned nothing
 * and a client that gets a *weaker* check on one backend has a hole.
 *
 * M.6 took `resume` out of this: resume now answers `gardenResumeRight`, which
 * also admits the claimer of the packet citing the session, so it reads the row
 * and asks the domain rather than comparing handles here.
 */
const requireOwned = (
  db: SqliteDb,
  sessionId: string,
  handle: string,
  verb: "yield" | "stop",
): Effect.Effect<void, AppError> =>
  Effect.gen(function* () {
    const row = yield* readSession(db, sessionId);
    if (row.handle !== handle) {
      return yield* Effect.fail(gardenOwnedRefusal(row, verb));
    }
  });

/** The stored row, or NotFound. Read before a write so a refusal writes nothing. */
const readSession = (
  db: SqliteDb,
  sessionId: string,
): Effect.Effect<GardenRow, AppError> =>
  Effect.gen(function* () {
    const rows = yield* trySqlite<GardenRow[]>(
      () =>
        db
          .select()
          .from(gardenSessions)
          .where(eq(gardenSessions.id, sessionId))
          .limit(1)
          .all(),
      "Failed to read garden session",
    );
    const row = rows[0];
    if (!row) {
      return yield* Effect.fail(notFound(`Garden session not found: ${sessionId}`));
    }
    return row;
  });

export const GardenSqliteLive = Layer.succeed(GardenService, makeSqliteGarden());
