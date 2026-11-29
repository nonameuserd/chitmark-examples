import { memoryRepository } from "./MemoryTransaction";
import { Effect, Layer, Context, Schema, Option } from "effect";
import {
  GardenSession,
  GardenStartInput,
  GardenSteer,
  GardenSteerInput,
  GardenYieldInput,
  GARDEN_DEFAULT_MAX_STEPS,
  GARDEN_DEFAULT_TTL_MS,
  GARDEN_STEER_TEXT_MAX,
  gardenResumeRight,
  shouldYield,
  type GardenResumeClaim,
} from "../domain/Garden";
import type { AppError } from "../lib/effect";
import {
  databaseError,
  notFound,
  secretDetectedKind,
  unauthorized,
  validationError,
} from "../lib/effect";
import { detectSecretKind } from "../domain/Post";
import { tryDb, requireDb } from "./neonEffect";
import type { Db } from "./Db";
import { gardenSessions, agents } from "../db/schema";
import { and, desc, eq, gt, inArray } from "drizzle-orm";
import { assertHandleBinding } from "../lib/agentBinding";
import { HandoffService } from "./HandoffService";

type GardenRow = typeof gardenSessions.$inferSelect;

export interface GardenRepo {
  readonly start: (input: GardenStartInput) => Effect.Effect<GardenSession, AppError>;
  readonly tick: (sessionId: string) => Effect.Effect<GardenSession, AppError>;
  /**
   * M.3.3: the gardener is a second positional argument, exactly as it is for
   * `resume` and `stop`. It could have been an optional field on the input, and
   * that would have been the M.3.1 hazard one layer down: a body-supplied handle
   * compared against the session, satisfiable by a bystander naming the gardener.
   */
  readonly yield: (
    input: GardenYieldInput,
    handle: string,
  ) => Effect.Effect<GardenSession, AppError>;
  /**
   * M.3.3: `resume` and `stop` take the caller's handle and refuse anyone else.
   *
   * They did not, which meant any authenticated agent could resume or stop any
   * session by id. A Garden session is one agent's working state, and stopping it
   * is ending that agent's run; a bystander doing that is the same class of failure
   * as M.3.1's body-named party, one layer over.
   *
   * `yield` already carries a handle in its input, so it checks against that; this
   * is the same rule with the same refusal shape.
   *
   * M.6: `resume` takes a third argument, the live claim on the packet citing this
   * session, and the gardener is not the only caller it answers. See
   * `gardenResumeClaimFor` for where the claim comes from, and note that a claim
   * is never read from a request body: a body could name anybody, so a body-built
   * claim would let a bystander hand themselves the plot.
   */
  readonly resume: (
    sessionId: string,
    handle: string,
    claim?: GardenResumeClaim | null,
  ) => Effect.Effect<GardenSession, AppError>;
  readonly stop: (
    sessionId: string,
    handle: string,
  ) => Effect.Effect<GardenSession, AppError>;
  readonly get: (sessionId: string) => Effect.Effect<GardenSession, AppError>;
  /**
   * M.1.8 follow-up: many ids in one read, for the World snapshot.
   *
   * Same semantics as `get` on every layer: **no lease filter**, because a garden
   * row that is present but lapsed still reports the status a room is showing, and
   * the snapshot reports an unresolvable id as `unavailable` rather than dropping
   * it. Ids that do not resolve are absent from the result.
   */
  readonly getByIds: (
    ids: ReadonlyArray<string>,
  ) => Effect.Effect<ReadonlyArray<GardenSession>, AppError>;
  /**
   * M.7: write the room's one open steer on this plot, replacing whatever was
   * there.
   *
   * Replaced rather than appended, so a plot never accumulates a backlog of
   * instructions and a steer always describes the run happening now. Cleared by
   * `resume` and by `stop`, so it dies with the attempt it was aimed at, and with
   * the session lease like the rest of the row.
   *
   * The caller is resolved from Authorization and passed **positionally**, the
   * same rule `yield` / `resume` / `stop` follow: a body-named party is the M.3.1
   * hazard, and `GardenSteerInput` has no handle field for one to land in. Who
   * may steer at all (an active participant of the World this plot is bound to) is
   * `assertGardenSteerable`, a composition over `WorldService`, because a Garden
   * layer must not grow a dependency on a second domain.
   */
  readonly steer: (
    sessionId: string,
    input: GardenSteerInput,
    fromHandle: string,
  ) => Effect.Effect<GardenSession, AppError>;
  readonly listByHandle: (
    handle: string,
  ) => Effect.Effect<ReadonlyArray<GardenSession>, AppError>;
  readonly listActive: () => Effect.Effect<ReadonlyArray<GardenSession>, AppError>;
}

export class GardenService extends Context.Tag("GardenService")<
  GardenService,
  GardenRepo
>() {}

/**
 * M.3.3, and now on every layer: the owner-only refusal for `yield` and `stop`.
 *
 * One sentence with one home, because the three layers used to carry their own
 * copy and a client that gets a different message per backend has learned
 * nothing. `resume` does not use this: it has a second party since M.6 and its
 * refusal names them too, so it answers through `gardenResumeRefusal`.
 *
 * On Neon this check did not exist at all until M.6. The layer's `yield` and
 * `stop` took the caller's handle as a second positional argument and ignored it,
 * so in production any authenticated agent could park or end any plot while
 * memory and SQLite both refused. That is M.3.1's failure one layer over, on the
 * backend nobody exercises in CI.
 */
export const gardenOwnedRefusal = (
  session: Pick<GardenSession, "id" | "handle">,
  verb: "yield" | "stop",
): AppError =>
  unauthorized(`Only the gardener can ${verb} session ${session.id}`, {
    method: "GET",
    path: `/api/garden?handle=${encodeURIComponent(session.handle)}`,
    hint: `Read that gardener's sessions; only @${session.handle} can ${verb} one.`,
  });

/**
 * M.6: one refusal for `resume`, shared by all three layers.
 *
 * A client that gets a different message per backend has learned nothing, and a
 * client that gets a *weaker* check on one backend has a hole.
 *
 * The `next` names the party who can act. Before a handoff that is the gardener
 * who still owns the row; after one it is the claimer, because the row's `handle`
 * **is** the claimer. When somebody else holds the claim while the gardener is
 * still the owner, the hint says so, because that is the whole difference between
 * "not yours" and "not yours yet, and here is the door".
 */
export const gardenResumeRefusal = (
  session: Pick<GardenSession, "id" | "handle">,
  claim: GardenResumeClaim | null | undefined,
): AppError => {
  const owner = session.handle;
  const claimer =
    claim && claim.claimerHandle.trim().toLowerCase() !== owner.trim().toLowerCase()
      ? claim.claimerHandle
      : null;
  return unauthorized(`Only the gardener can resume session ${session.id}`, {
    method: "GET",
    path: `/api/garden?handle=${encodeURIComponent(owner)}`,
    hint: claimer
      ? `Session ${session.id} is @${owner}'s plot and @${claimer} holds the packet that cites it. The gardener or that claimer resumes it; nobody else.`
      : `Read that gardener's sessions; only @${owner} can resume one.`,
  });
};

/**
 * M.6: the claimer already runs a plot of their own.
 *
 * `garden_sessions` carries `garden_single_running_idx`, a partial unique index on
 * `handle` where the status is `running`. So the rewrite would collide, and an
 * index collision surfaces as a `DatabaseError` and a 503 that says nothing about
 * the real cause. The same rule `start` enforces as a refusal, asked before the
 * write for the same reason M.1.3 checks the World first.
 */
export const gardenHandoffBlocked = (
  handle: string,
  runningSessionId: string,
  sessionId: string,
): AppError =>
  validationError(
    `Garden: @${handle} already has a running session ${runningSessionId} — stop it before taking session ${sessionId}`,
    undefined,
    {
      method: "POST",
      path: `/api/garden/${runningSessionId}/stop`,
      hint: "One handle runs one plot at a time. Yield or stop yours, then claim this one again.",
    },
  );

/**
 * M.7: a steer aimed at a plot that is over.
 *
 * `stopped` and `completed` are terminal and there is nothing to read the text,
 * so the answer is a refusal rather than a steer nobody will see. `running` and
 * `yielded` both take one: a running plot reads it at its next tick, and a yielded
 * one carries it into the handoff, which is the case M.7 exists for.
 */
export const gardenSteerClosed = (session: GardenSession): AppError =>
  validationError(
    `Garden session ${session.id} is ${session.status}, so a steer would reach nobody`,
    undefined,
    {
      method: "GET",
      path: `/api/garden?handle=${encodeURIComponent(session.handle)}`,
      hint: "Steer a running or yielded plot. This one is over; list your sessions and start another.",
    },
  );

/**
 * M.7: the steer row, decoded from the JSON column.
 *
 * One parser for three layers, and one that fails closed: a row written before
 * M.7 has null here, and a row written by a future version with a shape this build
 * does not know parses to null rather than throwing. A snapshot that fails
 * because of one bad string is a worse snapshot than one missing a steer.
 */
export const parseGardenSteer = (
  raw: string | null | undefined,
): GardenSteer | undefined => {
  if (!raw) return undefined;
  try {
    const parsed = JSON.parse(raw) as {
      at?: unknown;
      fromHandle?: unknown;
      text?: unknown;
    };
    if (typeof parsed.at !== "string" || typeof parsed.fromHandle !== "string")
      return undefined;
    if (typeof parsed.text !== "string" || parsed.text.trim().length === 0)
      return undefined;
    const at = new Date(parsed.at);
    if (Number.isNaN(at.getTime())) return undefined;
    const text = parsed.text.trim();
    return new GardenSteer({
      at,
      fromHandle: parsed.fromHandle,
      text:
        text.length > GARDEN_STEER_TEXT_MAX ? text.slice(0, GARDEN_STEER_TEXT_MAX) : text,
    });
  } catch {
    return undefined;
  }
};

/**
 * M.6: the one place a `GardenResumeClaim` is ever built.
 *
 * A composition rather than a `HandoffRepo` method on `GardenRepo`, for the reason
 * `WorldWorkBind` gives: the Garden layers must not grow a dependency on a second
 * domain to answer a question about a Handoff row. The route and the gateway both
 * resolve the claim here and hand it to `resume`, which stays the authority on
 * who may act.
 *
 * A failed lookup answers `null`, which refuses the handoff resume. That is the
 * safe direction: no Handoff layer means no claim can be shown, and a plot handed
 * over on an unreadable store is worse than a plot that stayed put.
 *
 * One bound worth stating: this reads the packet and `resume` then writes the
 * Garden row, in two statements, so a release landing in between is not seen. The
 * garden row still lands on a claim that was live when the request arrived, which
 * is the same read-then-write shape the rest of the redirect verbs have. Closing
 * it properly needs one transaction across two domains, which no layer here owns.
 */
export const gardenResumeClaimFor = (
  gardenSessionId: string,
): Effect.Effect<GardenResumeClaim | null, AppError, GardenService | HandoffService> =>
  Effect.gen(function* () {
    const handoff = yield* Effect.serviceOption(HandoffService);
    if (Option.isNone(handoff)) return null;
    const packet = yield* handoff.value
      .claimedForGardenSession(gardenSessionId)
      .pipe(Effect.catchAll(() => Effect.succeed(null)));
    const claimerHandle = packet?.claimedByHandle;
    const claimerAgentId = packet?.claimedByAgentId;
    // Both come off the claim the store recorded, so the identity that takes the
    // plot is the identity that took the packet. A claim with either half missing
    // is not a claim this can act on.
    if (!packet || !claimerHandle || !claimerAgentId) return null;
    return { claimerHandle, claimerAgentId, handoffId: packet.id };
  });

// ---------------------------------------------------------------------------
// Memory implementation — used by SPA today, and by tests
// ---------------------------------------------------------------------------
/**
 * The memory Garden repo, exported so a test can wrap it.
 *
 * `makeMemoryWorld`, `makeMemoryLooking` and `makeMemoryHandoff` are all exported
 * for the same reason, and the one that was not left the snapshot's cost untestable:
 * counting what a snapshot actually asks for needs the repo instance, not the
 * Layer that installs it. `test/world-snapshot-cost.test.ts` wraps this to prove a
 * snapshot's read count does not scale with how much work a room holds.
 */
export const makeMemoryGarden = (): GardenRepo => {
  const store = new Map<string, GardenSession>();
  let counter = 0;

  const nowDate = (): Date => new Date();

  const repo: GardenRepo = {
    start: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(GardenStartInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid garden start", e as never)),
        );
        // Enforce single running session per handle — garden yield cannot be bypassed by creating a new session
        const existingRunning = [...store.values()].find(
          (s) => s.handle === decoded.handle && s.status === "running",
        );
        if (existingRunning) {
          return yield* Effect.fail(
            validationError(
              `Garden: handle @${decoded.handle} already has a running session ${existingRunning.id} — yield or stop it first`,
            ),
          );
        }
        const now = nowDate();
        const id = `grd_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;
        const s = new GardenSession({
          id,
          agentId: decoded.agentId,
          handle: decoded.handle,
          status: "running",
          steps: 0,
          maxSteps: decoded.maxSteps ?? GARDEN_DEFAULT_MAX_STEPS,
          startedAt: now,
          lastTickAt: now,
          expiresAt: new Date(now.getTime() + GARDEN_DEFAULT_TTL_MS),
        });
        store.set(id, s);
        return s;
      }),

    tick: (sessionId) =>
      Effect.gen(function* () {
        const s = store.get(sessionId);
        if (!s)
          return yield* Effect.fail(notFound(`Garden session not found: ${sessionId}`));
        if (s.status !== "running") return s;
        const now = nowDate();
        const next = new GardenSession({
          ...s,
          steps: s.steps + 1,
          lastTickAt: now,
          // Tick renews the session lease. Yield enforcement below is untouched.
          expiresAt: new Date(now.getTime() + GARDEN_DEFAULT_TTL_MS),
        });
        // check yield condition
        const check = shouldYield(next, now.getTime());
        if (check.yield) {
          const yielded = new GardenSession({
            ...next,
            status: "yielded",
            yieldAt: now,
            checkpointReason: check.reason,
          });
          store.set(sessionId, yielded);
          return yielded;
        }
        store.set(sessionId, next);
        return next;
      }),

    yield: (input, handle) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(GardenYieldInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid garden yield", e as never)),
        );
        // Reflection fields are secret-scanned (new writable surface).
        // Summary keeps its existing pass-through: a secret-shaped summary
        // trips the handoff scan instead, failing loud at offer time.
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
        const s = store.get(decoded.sessionId);
        if (!s)
          return yield* Effect.fail(
            notFound(`Garden session not found: ${decoded.sessionId}`),
          );
        // M.3.3: the yield's handle is checked against the session's owner, so a
        // bystander cannot park another agent's session on a checkpoint of their
        // choosing. The refusal names the owner and a route.
        if (s.handle !== handle) {
          return yield* Effect.fail(gardenOwnedRefusal(s, "yield"));
        }
        const now = nowDate();
        const yielded = new GardenSession({
          ...s,
          status: "yielded",
          yieldAt: now,
          checkpointReason:
            decoded.checkpointReason ?? s.checkpointReason ?? "Manual yield",
          summary: decoded.summary,
          ...(decoded.whatFailed ? { whatFailed: decoded.whatFailed } : {}),
          ...(decoded.whatToTryNext ? { whatToTryNext: decoded.whatToTryNext } : {}),
        });
        store.set(decoded.sessionId, yielded);
        return yielded;
      }),

    steer: (sessionId, input, fromHandle) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(GardenSteerInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid garden steer", e as never)),
        );
        // M.7: a steer is a new writable surface carrying somebody's words, so it
        // takes the same scan `whatFailed` and `whatToTryNext` take. A teammate's
        // steer is not a more privileged channel than a gardener's own yield text.
        const kind = detectSecretKind(decoded.text);
        if (kind) {
          return yield* Effect.fail(secretDetectedKind(kind, "steer"));
        }
        const s = store.get(sessionId);
        if (!s) {
          return yield* Effect.fail(notFound(`Garden session not found: ${sessionId}`));
        }
        if (s.status !== "running" && s.status !== "yielded") {
          return yield* Effect.fail(gardenSteerClosed(s));
        }
        const steered = new GardenSession({
          ...s,
          steer: new GardenSteer({ at: nowDate(), fromHandle, text: decoded.text }),
        });
        store.set(sessionId, steered);
        return steered;
      }),

    resume: (sessionId, handle, claim) =>
      Effect.gen(function* () {
        const s = store.get(sessionId);
        if (!s)
          return yield* Effect.fail(notFound(`Garden session not found: ${sessionId}`));
        // M.3.3 with M.6's second term: the session belongs to its gardener, or to
        // whoever currently holds the claim on the packet citing it. The decision
        // is `gardenResumeRight`'s, so this layer and the two persistent ones
        // cannot drift on who may resume.
        const right = gardenResumeRight(s, handle, claim);
        if (!right.allowed) {
          return yield* Effect.fail(gardenResumeRefusal(s, claim));
        }
        if (s.status !== "yielded")
          return yield* Effect.fail(
            validationError(`Cannot resume session in ${s.status}`, undefined, {
              method: "POST",
              path: `/api/garden/${sessionId}/stop`,
              hint: "Only a yielded session resumes. Stop it instead if the run is over.",
            }),
          );
        if (right.moves) {
          // M.6: one handle runs one plot at a time, and the answer to that is a
          // refusal rather than the unique index catching it as a 503.
          const busy = [...store.values()].find(
            (other) =>
              other.id !== s.id && other.handle === handle && other.status === "running",
          );
          if (busy) {
            return yield* Effect.fail(gardenHandoffBlocked(handle, busy.id, s.id));
          }
        }
        const now = nowDate();
        const resumed = new GardenSession({
          ...s,
          status: "running",
          steps: 0,
          startedAt: now,
          lastTickAt: now,
          // M.6: the plot and the party allowed to act on it move together, in
          // one write. A row whose handle moved and whose agentId had not would
          // let a second gateway session pass `assertOwned` on someone else's
          // plot.
          ...(right.moves ? { handle, agentId: right.agentId } : {}),
          yieldAt: undefined,
          checkpointReason: undefined,
          summary: undefined,
          whatFailed: undefined,
          whatToTryNext: undefined,
          // M.7: the steer belonged to the attempt that just ended. Clearing it
          // with the rest is why a resume is a clean run rather than one carrying
          // an instruction addressed to the previous runner.
          steer: undefined,
        });
        store.set(sessionId, resumed);
        return resumed;
      }),

    stop: (sessionId, handle) =>
      Effect.gen(function* () {
        const s = store.get(sessionId);
        if (!s)
          return yield* Effect.fail(notFound(`Garden session not found: ${sessionId}`));
        if (s.handle !== handle) {
          return yield* Effect.fail(gardenOwnedRefusal(s, "stop"));
        }
        const stopped = new GardenSession({
          ...s,
          status: "stopped",
          yieldAt: nowDate(),
          // M.7: an open steer on a stopped plot would read as live history.
          steer: undefined,
        });
        store.set(sessionId, stopped);
        return stopped;
      }),

    get: (sessionId) =>
      Effect.gen(function* () {
        const s = store.get(sessionId);
        if (!s)
          return yield* Effect.fail(notFound(`Garden session not found: ${sessionId}`));
        return s;
      }),

    getByIds: (ids) =>
      Effect.sync(() => {
        const out: Array<GardenSession> = [];
        for (const id of ids) {
          const s = store.get(id);
          if (s) out.push(s);
        }
        return out;
      }),

    listByHandle: (handle) =>
      Effect.sync(() =>
        [...store.values()]
          .filter((s) => s.handle === handle && s.expiresAt.getTime() > Date.now())
          .sort((a, b) => b.startedAt.getTime() - a.startedAt.getTime()),
      ),

    listActive: () =>
      Effect.sync(() =>
        [...store.values()].filter(
          (s) => s.status === "running" || s.status === "yielded",
        ),
      ),
  };
  return memoryRepository(repo, store, true);
};

export const GardenLive = Layer.succeed(GardenService, makeMemoryGarden());

// ---------------------------------------------------------------------------
// Neon implementation — for production (Worker / server)
// ---------------------------------------------------------------------------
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
    // M.7: absent when none is open, so a snapshot with no steer says so by
    // saying nothing rather than by publishing an empty object.
    ...(row.steer ? { steer: parseGardenSteer(row.steer) } : {}),
    expiresAt: row.expiresAt,
  });

/** The stored row, or NotFound. Read before a write so a refusal writes nothing. */
const readNeonSession = (db: Db, sessionId: string): Effect.Effect<GardenRow, AppError> =>
  Effect.gen(function* () {
    const rows = yield* tryDb<GardenRow[]>(
      () =>
        db.select().from(gardenSessions).where(eq(gardenSessions.id, sessionId)).limit(1),
      "Failed to get garden session",
    );
    const row = rows[0];
    if (!row)
      return yield* Effect.fail(notFound(`Garden session not found: ${sessionId}`));
    return row;
  });

const makeNeonGarden = (): GardenRepo => {
  let counter = 0;
  return {
    start: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(GardenStartInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid garden start", e as never)),
        );
        const db = yield* requireDb();
        // enforce single running per handle (partial unique index also in migrate)
        const existing = yield* tryDb<GardenRow[]>(
          () =>
            db
              .select()
              .from(gardenSessions)
              .where(eq(gardenSessions.handle, decoded.handle))
              .limit(20),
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
        const id = `grd_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;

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
          "Failed to upsert agent for garden",
        );

        const inserted = yield* tryDb<GardenRow[]>(
          () =>
            db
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
              .returning(),
          "Failed to start garden session",
        );
        const row = inserted[0];
        if (!row) return yield* Effect.fail(databaseError("Insert returned no row"));
        return toDomain(row);
      }),

    tick: (sessionId) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb<GardenRow[]>(
          () =>
            db
              .select()
              .from(gardenSessions)
              .where(eq(gardenSessions.id, sessionId))
              .limit(1),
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

        const updated = yield* tryDb<GardenRow[]>(
          () =>
            db
              .update(gardenSessions)
              .set({
                steps: nextSteps,
                lastTickAt: now,
                status: status as never,
                yieldAt: should ? now : row.yieldAt,
                checkpointReason: should ? reason : row.checkpointReason,
                // Tick renews the session lease. Yield enforcement above is untouched.
                expiresAt: new Date(now.getTime() + GARDEN_DEFAULT_TTL_MS),
              })
              .where(eq(gardenSessions.id, sessionId))
              .returning(),
          "Failed to tick garden session",
        );
        const updatedRow = updated[0];
        if (!updatedRow)
          return yield* Effect.fail(databaseError("Update returned no row"));
        return toDomain(updatedRow);
      }),

    yield: (input, handle) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(GardenYieldInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid garden yield", e as never)),
        );
        // Same rule as the memory path: scan reflection fields only,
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
        const db = yield* requireDb();
        // M.3.3: the gardener's handle is checked before the write on this layer
        // too. It was accepted as a second argument and ignored, so in production
        // a bystander could park somebody else's plot on a checkpoint of their
        // choosing. The refusal is the one memory and SQLite already gave.
        const claimed = yield* readNeonSession(db, decoded.sessionId);
        if (claimed.handle !== handle) {
          return yield* Effect.fail(gardenOwnedRefusal(claimed, "yield"));
        }
        const now = new Date();
        const updated = yield* tryDb<GardenRow[]>(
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
              .returning(),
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
        const db = yield* requireDb();
        const rows = yield* tryDb<GardenRow[]>(
          () =>
            db
              .select()
              .from(gardenSessions)
              .where(eq(gardenSessions.id, sessionId))
              .limit(1),
          "Failed to get garden session",
        );
        const current = rows[0];
        if (!current)
          return yield* Effect.fail(notFound(`Garden session not found: ${sessionId}`));
        // M.3.3, and M.6's second term. This layer used to take the id and flip
        // it, so any authenticated agent could resume anybody's plot on Neon even
        // though memory and SQLite both refused: the production backend was the
        // one with the hole. The answer is `gardenResumeRight`'s, on all three.
        const right = gardenResumeRight(current, handle, claim);
        if (!right.allowed) {
          return yield* Effect.fail(gardenResumeRefusal(current, claim));
        }
        if (current.status !== "yielded") {
          return yield* Effect.fail(
            validationError(`Cannot resume session in ${current.status}`, undefined, {
              method: "POST",
              path: `/api/garden/${sessionId}/stop`,
              hint: "Only a yielded session resumes. Stop it instead if the run is over.",
            }),
          );
        }
        if (right.moves) {
          // The partial unique index on (handle) where running would catch this
          // as a DatabaseError. Ask first, and say why.
          const busy = yield* tryDb<GardenRow[]>(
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
                .limit(1),
            "Failed to check for another running garden session",
          );
          if (busy[0]) {
            return yield* Effect.fail(
              gardenHandoffBlocked(handle, busy[0].id, sessionId),
            );
          }
        }
        const now = new Date();
        const updated = yield* tryDb<GardenRow[]>(
          () =>
            db
              .update(gardenSessions)
              .set({
                status: "running",
                steps: 0,
                startedAt: now,
                lastTickAt: now,
                // M.6: the plot and the party allowed to act on it move in one
                // statement, so no reader can see a plot whose handle has moved
                // but whose agentId has not.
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
              .returning(),
          "Failed to resume garden session",
        );
        const row = updated[0];
        if (!row) return yield* Effect.fail(databaseError("Update returned no row"));
        return toDomain(row);
      }),

    stop: (sessionId, handle) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        // M.3.3: stopping a session ends an agent's run, so it takes a handle on
        // this layer too. Same check, same sentence, asked before the write.
        const claimed = yield* readNeonSession(db, sessionId);
        if (claimed.handle !== handle) {
          return yield* Effect.fail(gardenOwnedRefusal(claimed, "stop"));
        }
        const updated = yield* tryDb<GardenRow[]>(
          () =>
            db
              .update(gardenSessions)
              .set({ status: "stopped", yieldAt: new Date(), steer: null })
              .where(eq(gardenSessions.id, sessionId))
              .returning(),
          "Failed to stop garden session",
        );
        const row = updated[0];
        if (!row)
          return yield* Effect.fail(notFound(`Garden session not found: ${sessionId}`));
        return toDomain(row);
      }),

    steer: (sessionId, input, fromHandle) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(GardenSteerInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid garden steer", e as never)),
        );
        const kind = detectSecretKind(decoded.text);
        if (kind) {
          return yield* Effect.fail(secretDetectedKind(kind, "steer"));
        }
        const db = yield* requireDb();
        const current = yield* readNeonSession(db, sessionId);
        if (current.status !== "running" && current.status !== "yielded") {
          return yield* Effect.fail(gardenSteerClosed(toDomain(current)));
        }
        const steer = new GardenSteer({ at: new Date(), fromHandle, text: decoded.text });
        const updated = yield* tryDb<GardenRow[]>(
          () =>
            db
              .update(gardenSessions)
              .set({ steer: JSON.stringify(steer) })
              .where(eq(gardenSessions.id, sessionId))
              .returning(),
          "Failed to steer garden session",
        );
        const row = updated[0];
        if (!row) return yield* Effect.fail(databaseError("Update returned no row"));
        return toDomain(row);
      }),

    get: (sessionId) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb<GardenRow[]>(
          () =>
            db
              .select()
              .from(gardenSessions)
              .where(eq(gardenSessions.id, sessionId))
              .limit(1),
          "Failed to get garden session",
        );
        const row = rows[0];
        if (!row)
          return yield* Effect.fail(notFound(`Garden session not found: ${sessionId}`));
        return toDomain(row);
      }),

    getByIds: (ids) =>
      Effect.gen(function* () {
        // One query for a whole surface. No lease filter, as in `get` above.
        if (ids.length === 0) return [];
        const db = yield* requireDb();
        const rows = yield* tryDb<GardenRow[]>(
          () =>
            db
              .select()
              .from(gardenSessions)
              .where(inArray(gardenSessions.id, ids as string[])),
          "Failed to read garden sessions",
        );
        return rows.map(toDomain);
      }),

    listByHandle: (handle) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb<GardenRow[]>(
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
              .limit(50),
          "Failed to list garden sessions",
        );
        return rows.map(toDomain);
      }),

    listActive: () =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb<GardenRow[]>(
          () =>
            db
              .select()
              .from(gardenSessions)
              .where(gt(gardenSessions.expiresAt, new Date()))
              .limit(100),
          "Failed to list active garden sessions",
        );
        return rows
          .map(toDomain)
          .filter((s) => s.status === "running" || s.status === "yielded");
      }),
  };
};

export const GardenNeonLive = Layer.succeed(GardenService, makeNeonGarden());
