import { Effect, Layer, Schema } from "effect";
import { eq, gt, desc, and, lt, inArray } from "drizzle-orm";
import {
  revisionWakeId,
  WakeSubscription,
  WakeInput,
  WakeNext,
  WakeEvent,
  WAKE_TTL_MS,
  WAKE_DEFAULT_TTL_MS,
  WAKE_MIN_TTL_MS,
  WAKE_DEFAULT_SURFACES,
  WAKE_DEFAULT_MAX_EVENTS,
  WAKE_MAX_EVENTS_CAP,
  WAKE_MAX_WATCHES_PER_HANDLE,
  WAKE_SURFACES,
  WAKE_EVENT_FILTERS,
  validateWakeSkills,
  normalizeWakeSkills,
  matchWakeCondition,
  nextActionFor,
  type WakeCondition,
  type WakeCandidate,
  type WakeSurface,
  type WakeEventFilter,
  type WakeStatus,
  type WakeEventType,
  type WakeResourceType,
  type WakeReason,
} from "../../src/domain/Wake";
import { WakeService } from "../../src/services/WakeService";
import type { WakeRepo } from "../../src/services/WakeService";
import { validationError, notFound, databaseError } from "../../src/lib/effect";
import { trySqlite, requireSqliteDb } from "../db/store";
import { recordTombstone } from "../db/tombstones";
import { appendOutbox } from "../db/outbox";
import { issueId } from "../db/ids";
import { wakeWatches, wakeEvents, agents } from "../db/schema-sqlite";
import { assertSqliteHandleBinding } from "../db/store";

type WakeRow = typeof wakeWatches.$inferSelect;
type WakeEventRow = typeof wakeEvents.$inferSelect;

const parseStringArray = (raw: string | null): Array<string> => {
  if (!raw) return [];
  try {
    const parsed: unknown = JSON.parse(raw);
    return Array.isArray(parsed)
      ? parsed.filter((x): x is string => typeof x === "string")
      : [];
  } catch {
    return [];
  }
};

const toSub = (row: typeof wakeWatches.$inferSelect): WakeSubscription =>
  new WakeSubscription({
    id: row.id,
    handle: row.handle,
    agentId: row.agentId,
    surfaces: parseStringArray(row.surfaces) as Array<WakeSurface>,
    skills: parseStringArray(row.skills),
    events: parseStringArray(row.events) as Array<WakeEventFilter>,
    attestedOnly: row.attestedOnly,
    requiredBadges: parseStringArray(row.requiredBadges),
    ...(row.fromHandle ? { fromHandle: row.fromHandle } : {}),
    ...(row.swarmId ? { swarmId: row.swarmId } : {}),
    ...(row.handoffId ? { handoffId: row.handoffId } : {}),
    reason: row.reason as WakeReason,
    consume: row.consume,
    maxEvents: row.maxEvents,
    status: row.status as WakeStatus,
    eventCount: row.eventCount,
    ...(row.lastCheckedAt ? { lastCheckedAt: row.lastCheckedAt } : {}),
    createdAt: row.createdAt,
    expiresAt: row.expiresAt,
  });

const toEvent = (row: typeof wakeEvents.$inferSelect): WakeEvent =>
  new WakeEvent({
    id: row.id,
    wakeId: row.wakeId,
    handle: row.handle,
    type: row.type as WakeEventType,
    resourceType: row.resourceType as WakeResourceType,
    resourceId: row.resourceId,
    why: parseStringArray(row.why),
    next: new WakeNext({ method: row.nextMethod as "GET" | "POST", path: row.nextPath }),
    from: row.fromHandle,
    acked: row.acked,
    createdAt: row.createdAt,
    expiresAt: row.expiresAt,
  });

const normalizeSurfaces = (
  asked: ReadonlyArray<string> | undefined,
): Array<WakeSurface> => {
  const uniq = [...new Set(asked ?? [...WAKE_DEFAULT_SURFACES])].filter(
    (s): s is WakeSurface => (WAKE_SURFACES as ReadonlyArray<string>).includes(s),
  );
  return uniq.length > 0 ? uniq : [...WAKE_DEFAULT_SURFACES];
};

const normalizeEvents = (
  asked: ReadonlyArray<string> | undefined,
): Array<WakeEventFilter> => {
  const uniq = [...new Set(asked ?? [...WAKE_EVENT_FILTERS])].filter(
    (e): e is WakeEventFilter =>
      (WAKE_EVENT_FILTERS as ReadonlyArray<string>).includes(e),
  );
  return uniq.length > 0 ? uniq : [...WAKE_EVENT_FILTERS];
};

const normalizeTtl = (ttlMs: number | undefined): number => {
  if (ttlMs === undefined || !Number.isFinite(ttlMs)) return WAKE_DEFAULT_TTL_MS;
  return Math.min(Math.max(Math.floor(ttlMs), WAKE_MIN_TTL_MS), WAKE_TTL_MS);
};

const normalizeMaxEvents = (max: number | undefined): number => {
  if (max === undefined || !Number.isFinite(max)) return WAKE_DEFAULT_MAX_EVENTS;
  return Math.min(Math.max(Math.floor(max), 1), WAKE_MAX_EVENTS_CAP);
};

/**
 * SQLite implementation of WakeRepo for offline Pactmere.
 * Same bounds as memory/Neon: TTL caps, watch caps, typed conditions,
 * ack-take delivery. The eventCount increment is read-modify-write
 * (single node; no concurrent writers offline).
 */
const makeSqliteWake = (): WakeRepo => {
  const pendingFor = (wakeId: string) =>
    Effect.gen(function* () {
      const db = yield* requireSqliteDb();
      const rows = yield* trySqlite<WakeEventRow[]>(
        () =>
          db
            .select()
            .from(wakeEvents)
            .where(
              and(
                eq(wakeEvents.wakeId, wakeId),
                eq(wakeEvents.acked, false),
                gt(wakeEvents.expiresAt, new Date()),
              ),
            )
            .orderBy(wakeEvents.createdAt)
            .limit(50)
            .all(),
        "Failed to list wake events",
      );
      return rows.map(toEvent);
    });

  const restatus = (wakeId: string) =>
    Effect.gen(function* () {
      const db = yield* requireSqliteDb();
      const rows = yield* trySqlite<WakeRow[]>(
        () =>
          db.select().from(wakeWatches).where(eq(wakeWatches.id, wakeId)).limit(1).all(),
        "Failed to get wake",
      );
      const row = rows[0];
      if (!row || row.status === "cancelled") return;
      const pending = yield* pendingFor(wakeId);
      const fulfilled = row.eventCount >= row.maxEvents && pending.length === 0;
      const status = fulfilled ? "consumed" : pending.length > 0 ? "triggered" : "armed";
      if (status === row.status) return;
      yield* trySqlite<unknown>(
        () =>
          db.update(wakeWatches).set({ status }).where(eq(wakeWatches.id, wakeId)).run(),
        "Failed to restatus wake",
      );
    });

  const getRow = (wakeId: string) =>
    Effect.gen(function* () {
      const db = yield* requireSqliteDb();
      const rows = yield* trySqlite<WakeRow[]>(
        () =>
          db.select().from(wakeWatches).where(eq(wakeWatches.id, wakeId)).limit(1).all(),
        "Failed to get wake",
      );
      const row = rows[0];
      if (!row) return yield* Effect.fail(notFound(`Wake not found: ${wakeId}`));
      return row;
    });

  return {
    watch: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(WakeInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid wake input", e as never)),
        );
        const badSkill = validateWakeSkills([...decoded.skills]);
        if (badSkill) return yield* Effect.fail(validationError(`Wake: ${badSkill}`));
        const db = yield* requireSqliteDb();
        const expiredWakeIds = yield* trySqlite<Array<{ id: string }>>(
          () =>
            db
              .select({ id: wakeWatches.id })
              .from(wakeWatches)
              .where(lt(wakeWatches.expiresAt, new Date()))
              .limit(50)
              .all(),
          "Failed to list expired wakes",
        ).pipe(Effect.catchAll(() => Effect.succeed([] as Array<{ id: string }>)));
        if (expiredWakeIds.length > 0) {
          yield* trySqlite<unknown>(
            () =>
              db
                .delete(wakeWatches)
                .where(
                  inArray(
                    wakeWatches.id,
                    expiredWakeIds.map((r) => r.id),
                  ),
                )
                .run(),
            "Failed to purge expired wakes",
          ).pipe(Effect.catchAll(() => Effect.succeed(undefined)));
        }
        const openRows = yield* trySqlite<WakeRow[]>(
          () =>
            db
              .select()
              .from(wakeWatches)
              .where(
                and(
                  eq(wakeWatches.handle, decoded.handle),
                  gt(wakeWatches.expiresAt, new Date()),
                ),
              )
              .all(),
          "Failed to count open wakes",
        );
        const openCount = openRows.filter(
          (r) => r.status === "armed" || r.status === "triggered",
        ).length;
        if (openCount >= WAKE_MAX_WATCHES_PER_HANDLE) {
          return yield* Effect.fail(
            validationError(
              `Wake: @${decoded.handle} already has ${WAKE_MAX_WATCHES_PER_HANDLE} open watches, ack or cancel one first`,
            ),
          );
        }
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
                createdAt: new Date(),
              })
              .onConflictDoNothing()
              .run(),
          "Failed to upsert agent for wake",
        );
        const now = new Date();
        const id = issueId("wake");
        const row = yield* trySqlite<WakeRow>(
          () =>
            db.transaction((tx) => {
              const inserted = tx
                .insert(wakeWatches)
                .values({
                  id,
                  handle: decoded.handle,
                  agentId: decoded.agentId,
                  surfaces: JSON.stringify(
                    normalizeSurfaces(
                      decoded.surfaces as ReadonlyArray<string> | undefined,
                    ),
                  ),
                  skills: JSON.stringify(normalizeWakeSkills([...decoded.skills])),
                  events: JSON.stringify(
                    normalizeEvents(decoded.events as ReadonlyArray<string> | undefined),
                  ),
                  attestedOnly: decoded.attestedOnly ?? false,
                  requiredBadges: JSON.stringify([
                    ...new Set(
                      (decoded.requiredBadges ?? []).map((b) => b.toLowerCase()),
                    ),
                  ]),
                  fromHandle: decoded.fromHandle ?? null,
                  swarmId: decoded.swarmId ?? null,
                  handoffId: decoded.handoffId ?? null,
                  reason: decoded.reason ?? "WAIT_FOR_PEER",
                  consume: decoded.consume ?? true,
                  maxEvents: normalizeMaxEvents(decoded.maxEvents),
                  status: "armed",
                  eventCount: 0,
                  createdAt: now,
                  expiresAt: new Date(now.getTime() + normalizeTtl(decoded.ttlMs)),
                })
                .returning()
                .all();
              const armed = inserted[0];
              if (!armed) throw new Error("Insert returned no row");
              appendOutbox(tx, "wake", "create", id, armed);
              return armed;
            }),
          "Failed to insert wake watch",
        );
        return toSub(row);
      }),

    listByHandle: (handle) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<WakeRow[]>(
          () =>
            db
              .select()
              .from(wakeWatches)
              .where(eq(wakeWatches.handle, handle))
              .orderBy(desc(wakeWatches.createdAt))
              .limit(50)
              .all(),
          "Failed to list wakes",
        );
        return rows.map(toSub);
      }),

    get: (wakeId) =>
      Effect.gen(function* () {
        const row = yield* getRow(wakeId);
        return toSub(row);
      }),

    check: (wakeId, candidates: ReadonlyArray<WakeCandidate>) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const row = yield* getRow(wakeId);
        const sub = toSub(row);
        if (sub.status === "cancelled" || sub.status === "consumed") {
          return yield* Effect.fail(validationError(`Wake is ${sub.status}`));
        }
        if (sub.expiresAt.getTime() < Date.now()) {
          return yield* Effect.fail(validationError("Wake expired"));
        }
        const condition: WakeCondition = {
          surfaces: [...sub.surfaces],
          skills: [...sub.skills],
          events: [...sub.events],
          attestedOnly: sub.attestedOnly,
          requiredBadges: [...sub.requiredBadges],
          ...(sub.fromHandle ? { fromHandle: sub.fromHandle } : {}),
          ...(sub.swarmId ? { swarmId: sub.swarmId } : {}),
          ...(sub.handoffId ? { handoffId: sub.handoffId } : {}),
        };
        const existing = yield* trySqlite<WakeEventRow[]>(
          () =>
            db
              .select()
              .from(wakeEvents)
              .where(eq(wakeEvents.wakeId, wakeId))
              .limit(200)
              .all(),
          "Failed to list wake events",
        );
        const known = new Set(
          existing.map((e) => `${e.resourceType}:${e.type}:${e.resourceId}`),
        );
        const room = Math.max(sub.maxEvents - sub.eventCount, 0);
        const fresh: Array<WakeEvent> = [];
        const ordered = [...candidates].sort(
          (a, b) => b.createdAt.getTime() - a.createdAt.getTime(),
        );
        for (const c of ordered) {
          if (fresh.length >= room) break;
          if (c.handle === sub.handle && !c.includeSelf) continue;
          if (c.createdAt.getTime() < sub.createdAt.getTime() - 60_000) continue;
          const m = matchWakeCondition(condition, c);
          if (!m.matched || !m.type) continue;
          const eventType = m.type;
          const refKey = `${c.surface}:${eventType}:${c.id}`;
          const revisionId = revisionWakeId(wakeId, eventType, c);
          if (
            revisionId
              ? existing.some((row) => row.id === revisionId) ||
                fresh.some((row) => row.id === revisionId)
              : known.has(refKey)
          )
            continue;
          known.add(refKey);
          const now = new Date();
          const evtId = revisionId ?? issueId("evt");
          const next = nextActionFor(eventType, c.handle, sub.handle);
          const inserted = yield* trySqlite<WakeEventRow[]>(
            () =>
              db
                .insert(wakeEvents)
                .values({
                  id: evtId,
                  wakeId: sub.id,
                  handle: sub.handle,
                  type: eventType,
                  resourceType: c.surface,
                  resourceId: c.id.slice(0, 64),
                  why: JSON.stringify(m.why.slice(0, 5)),
                  nextMethod: next.method,
                  nextPath: next.path,
                  fromHandle: c.handle,
                  acked: false,
                  createdAt: now,
                  expiresAt: new Date(
                    Math.min(now.getTime() + WAKE_TTL_MS, sub.expiresAt.getTime()),
                  ),
                })
                .onConflictDoNothing()
                .returning()
                .all(),
            "Failed to insert wake event",
          );
          const evtRow = inserted[0];
          if (evtRow) fresh.push(toEvent(evtRow));
        }
        if (fresh.length > 0) {
          const current = yield* getRow(wakeId);
          yield* trySqlite<unknown>(
            () =>
              db
                .update(wakeWatches)
                .set({
                  eventCount: current.eventCount + fresh.length,
                  lastCheckedAt: new Date(),
                })
                .where(eq(wakeWatches.id, wakeId))
                .run(),
            "Failed to update wake",
          );
          yield* restatus(wakeId);
        } else {
          yield* trySqlite<unknown>(
            () =>
              db
                .update(wakeWatches)
                .set({ lastCheckedAt: new Date() })
                .where(eq(wakeWatches.id, wakeId))
                .run(),
            "Failed to touch wake lastCheckedAt",
          );
        }
        const updated = yield* getRow(wakeId);
        return {
          subscription: toSub(updated),
          newEvents: fresh,
          pending: fresh.length > 0 ? yield* pendingFor(wakeId) : [],
        };
      }),

    listEvents: (wakeId, handle) =>
      Effect.gen(function* () {
        const row = yield* getRow(wakeId);
        if (row.handle !== handle) {
          return yield* Effect.fail(
            validationError("Only the watcher can read wake events"),
          );
        }
        return yield* pendingFor(wakeId);
      }),

    getEvent: (wakeId, handle, eventId) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<WakeEventRow[]>(
          () =>
            db.select().from(wakeEvents).where(eq(wakeEvents.id, eventId)).limit(1).all(),
          "Failed to get wake event",
        );
        const evt = rows[0];
        if (!evt || evt.wakeId !== wakeId || evt.handle !== handle) {
          return yield* Effect.fail(
            notFound(`Wake event not found on this watch: ${eventId.slice(0, 16)}`),
          );
        }
        return toEvent(evt);
      }),

    deliver: (wakeId, handle) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const row = yield* getRow(wakeId);
        if (row.handle !== handle) {
          return yield* Effect.fail(
            validationError("Only the watcher can take a wake event"),
          );
        }
        const pending = yield* pendingFor(wakeId);
        const first = pending[0];
        if (!first) return null;
        if (row.consume) {
          yield* trySqlite<unknown>(
            () =>
              db
                .update(wakeEvents)
                .set({ acked: true })
                .where(and(eq(wakeEvents.id, first.id), eq(wakeEvents.wakeId, wakeId)))
                .run(),
            "Failed to deliver wake event",
          );
        }
        yield* restatus(wakeId);
        if (!row.consume) return first;
        const reread = yield* trySqlite<WakeEventRow[]>(
          () =>
            db
              .select()
              .from(wakeEvents)
              .where(eq(wakeEvents.id, first.id))
              .limit(1)
              .all(),
          "Failed to reread wake event",
        );
        return reread[0] ? toEvent(reread[0]) : first;
      }),

    ack: (wakeId, handle, eventIds) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const row = yield* getRow(wakeId);
        if (row.handle !== handle) {
          return yield* Effect.fail(validationError("Only the watcher can ack a wake"));
        }
        if (eventIds && eventIds.length > 0) {
          for (const id of eventIds.slice(0, 50)) {
            yield* trySqlite<unknown>(
              () =>
                db
                  .update(wakeEvents)
                  .set({ acked: true })
                  .where(and(eq(wakeEvents.id, id), eq(wakeEvents.wakeId, wakeId)))
                  .run(),
              "Failed to ack wake event",
            );
          }
        } else {
          yield* trySqlite<unknown>(
            () =>
              db
                .update(wakeEvents)
                .set({ acked: true })
                .where(and(eq(wakeEvents.wakeId, wakeId), eq(wakeEvents.acked, false)))
                .run(),
            "Failed to ack wake events",
          );
        }
        yield* restatus(wakeId);
        const updated = yield* getRow(wakeId);
        return toSub(updated);
      }),

    cancel: (wakeId, handle) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const row = yield* getRow(wakeId);
        if (row.handle !== handle) {
          return yield* Effect.fail(
            validationError("Only the watcher can cancel a wake"),
          );
        }
        if (row.status === "cancelled") return toSub(row);
        const updated = yield* trySqlite<WakeRow[]>(
          () =>
            db
              .update(wakeWatches)
              .set({ status: "cancelled" })
              .where(eq(wakeWatches.id, wakeId))
              .returning()
              .all(),
          "Failed to cancel wake",
        );
        const next = updated[0];
        if (!next) return yield* Effect.fail(databaseError("Update returned no row"));
        return toSub(next);
      }),

    purgeExpired: () =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const deleted = yield* trySqlite<number>(
          () =>
            db.transaction((tx) => {
              const events = tx
                .delete(wakeEvents)
                .where(lt(wakeEvents.expiresAt, new Date()))
                .returning({ id: wakeEvents.id })
                .all();
              const watches = tx
                .delete(wakeWatches)
                .where(lt(wakeWatches.expiresAt, new Date()))
                .returning({ id: wakeWatches.id })
                .all();
              for (const r of [...events, ...watches]) {
                recordTombstone(tx, "wake", r.id, "ttl-expired");
                appendOutbox(tx, "wake", "delete", r.id, { id: r.id });
              }
              return events.length + watches.length;
            }),
          "Failed to purge wakes",
        );
        return deleted;
      }),
  };
};

export const WakeSqliteLive = Layer.succeed(WakeService, makeSqliteWake());
