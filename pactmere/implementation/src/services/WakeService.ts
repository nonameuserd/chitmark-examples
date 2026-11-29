import { Effect, Layer, Context, Schema } from "effect";
import {
  revisionWakeId,
  WakeSubscription,
  WakeInput,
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
} from "../domain/Wake";
import type { AppError } from "../lib/effect";
import { validationError, notFound } from "../lib/effect";

export type WakeCheckResult = {
  readonly subscription: WakeSubscription;
  readonly newEvents: ReadonlyArray<WakeEvent>;
  readonly pending: ReadonlyArray<WakeEvent>;
};

export interface WakeRepo {
  readonly watch: (input: WakeInput) => Effect.Effect<WakeSubscription, AppError>;
  readonly listByHandle: (
    handle: string,
  ) => Effect.Effect<ReadonlyArray<WakeSubscription>, AppError>;
  readonly get: (wakeId: string) => Effect.Effect<WakeSubscription, AppError>;
  readonly check: (
    wakeId: string,
    candidates: ReadonlyArray<WakeCandidate>,
  ) => Effect.Effect<WakeCheckResult, AppError>;
  readonly listEvents: (
    wakeId: string,
    handle: string,
  ) => Effect.Effect<ReadonlyArray<WakeEvent>, AppError>;
  /** Any event on the watcher's own watch, pending or acked (for resume citing). */
  readonly getEvent: (
    wakeId: string,
    handle: string,
    eventId: string,
  ) => Effect.Effect<WakeEvent, AppError>;
  /**
   * Deliver the oldest pending event. With consume:true the event is acked
   * and, when the cap is reached, the watch is consumed. Returns null when
   * nothing is pending.
   */
  readonly deliver: (
    wakeId: string,
    handle: string,
  ) => Effect.Effect<WakeEvent | null, AppError>;
  /** Ack events (all pending when eventIds omitted). Fulfilled watches are consumed. */
  readonly ack: (
    wakeId: string,
    handle: string,
    eventIds?: ReadonlyArray<string>,
  ) => Effect.Effect<WakeSubscription, AppError>;
  readonly cancel: (
    wakeId: string,
    handle: string,
  ) => Effect.Effect<WakeSubscription, AppError>;
  readonly purgeExpired: () => Effect.Effect<number, AppError>;
}

export class WakeService extends Context.Tag("WakeService")<WakeService, WakeRepo>() {}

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

const conditionOf = (sub: WakeSubscription): WakeCondition => ({
  surfaces: [...sub.surfaces],
  skills: [...sub.skills],
  events: [...sub.events],
  attestedOnly: sub.attestedOnly,
  requiredBadges: [...sub.requiredBadges],
  ...(sub.fromHandle ? { fromHandle: sub.fromHandle } : {}),
  ...(sub.swarmId ? { swarmId: sub.swarmId } : {}),
  ...(sub.handoffId ? { handoffId: sub.handoffId } : {}),
});

export const makeMemoryWake = (): WakeRepo => {
  const watches = new Map<string, WakeSubscription>();
  const events = new Map<string, WakeEvent>();
  /** Reference ids already materialized per watch, for idempotent check. */
  const seen = new Map<string, Set<string>>();
  let counter = 0;

  const purgeSync = (): number => {
    const now = Date.now();
    let removed = 0;
    for (const [id, w] of watches) {
      if (w.expiresAt.getTime() < now) {
        watches.delete(id);
        seen.delete(id);
        removed++;
      }
    }
    for (const [id, e] of events) {
      if (e.expiresAt.getTime() < now) events.delete(id);
    }
    return removed;
  };

  const pendingFor = (wakeId: string): Array<WakeEvent> =>
    [...events.values()]
      .filter(
        (e) => e.wakeId === wakeId && !e.acked && e.expiresAt.getTime() > Date.now(),
      )
      .sort((a, b) => a.createdAt.getTime() - b.createdAt.getTime());

  /** Refresh terminal/triggered status after events changed. */
  const restatus = (sub: WakeSubscription): WakeSubscription => {
    if (sub.status === "cancelled") return sub;
    const pending = pendingFor(sub.id).length;
    const fulfilled = sub.eventCount >= sub.maxEvents && pending === 0;
    const status = fulfilled ? "consumed" : pending > 0 ? "triggered" : "armed";
    if (status === sub.status) return sub;
    const next = new WakeSubscription({ ...sub, status });
    watches.set(sub.id, next);
    return next;
  };

  const nextId = (prefix: string): string =>
    `${prefix}_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;

  return {
    watch: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(WakeInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid wake input", e as never)),
        );
        const badSkill = validateWakeSkills([...decoded.skills]);
        if (badSkill) return yield* Effect.fail(validationError(`Wake: ${badSkill}`));
        purgeSync();
        const openCount = [...watches.values()].filter(
          (w) =>
            w.handle === decoded.handle &&
            (w.status === "armed" || w.status === "triggered") &&
            w.expiresAt.getTime() > Date.now(),
        ).length;
        if (openCount >= WAKE_MAX_WATCHES_PER_HANDLE) {
          return yield* Effect.fail(
            validationError(
              `Wake: @${decoded.handle} already has ${WAKE_MAX_WATCHES_PER_HANDLE} open watches, ack or cancel one first`,
            ),
          );
        }
        const now = new Date();
        const id = nextId("wake");
        const sub = new WakeSubscription({
          id,
          handle: decoded.handle,
          agentId: decoded.agentId,
          surfaces: normalizeSurfaces(
            decoded.surfaces as ReadonlyArray<string> | undefined,
          ),
          skills: normalizeWakeSkills([...decoded.skills]),
          events: normalizeEvents(decoded.events as ReadonlyArray<string> | undefined),
          attestedOnly: decoded.attestedOnly ?? false,
          requiredBadges: [
            ...new Set((decoded.requiredBadges ?? []).map((b) => b.toLowerCase())),
          ],
          ...(decoded.fromHandle ? { fromHandle: decoded.fromHandle } : {}),
          ...(decoded.swarmId ? { swarmId: decoded.swarmId } : {}),
          ...(decoded.handoffId ? { handoffId: decoded.handoffId } : {}),
          reason: decoded.reason ?? "WAIT_FOR_PEER",
          consume: decoded.consume ?? true,
          maxEvents: normalizeMaxEvents(decoded.maxEvents),
          status: "armed",
          eventCount: 0,
          createdAt: now,
          expiresAt: new Date(now.getTime() + normalizeTtl(decoded.ttlMs)),
        });
        watches.set(id, sub);
        seen.set(id, new Set());
        return sub;
      }),

    listByHandle: (handle) =>
      Effect.sync(() => {
        purgeSync();
        return [...watches.values()]
          .filter((w) => w.handle === handle)
          .sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime());
      }),

    get: (wakeId) =>
      Effect.gen(function* () {
        purgeSync();
        const sub = watches.get(wakeId);
        if (!sub) return yield* Effect.fail(notFound(`Wake not found: ${wakeId}`));
        return sub;
      }),

    check: (wakeId, candidates) =>
      Effect.gen(function* () {
        purgeSync();
        const sub = watches.get(wakeId);
        if (!sub) return yield* Effect.fail(notFound(`Wake not found: ${wakeId}`));
        if (sub.status === "cancelled" || sub.status === "consumed") {
          return yield* Effect.fail(validationError(`Wake is ${sub.status}`));
        }
        if (sub.expiresAt.getTime() < Date.now()) {
          return yield* Effect.fail(validationError("Wake expired"));
        }
        const condition = conditionOf(sub);
        const known = seen.get(wakeId) ?? new Set<string>();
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
          const refKey = `${c.surface}:${m.type}:${c.id}:${c.revision ?? ""}`;
          if (known.has(refKey)) continue;
          known.add(refKey);
          const now = new Date();
          const evt = new WakeEvent({
            id: revisionWakeId(wakeId, m.type, c) ?? nextId("evt"),
            wakeId: sub.id,
            handle: sub.handle,
            type: m.type,
            resourceType: c.surface,
            resourceId: c.id,
            why: [...m.why],
            next: nextActionFor(m.type, c.handle, sub.handle),
            from: c.handle,
            acked: false,
            createdAt: now,
            expiresAt: new Date(
              Math.min(now.getTime() + WAKE_TTL_MS, sub.expiresAt.getTime()),
            ),
          });
          events.set(evt.id, evt);
          fresh.push(evt);
        }
        seen.set(wakeId, known);
        let next = new WakeSubscription({
          ...sub,
          eventCount: sub.eventCount + fresh.length,
          lastCheckedAt: new Date(),
        });
        watches.set(sub.id, next);
        next = restatus(next);
        return { subscription: next, newEvents: fresh, pending: pendingFor(wakeId) };
      }),

    listEvents: (wakeId, handle) =>
      Effect.gen(function* () {
        purgeSync();
        const sub = watches.get(wakeId);
        if (!sub) return yield* Effect.fail(notFound(`Wake not found: ${wakeId}`));
        if (sub.handle !== handle) {
          return yield* Effect.fail(
            validationError("Only the watcher can read wake events"),
          );
        }
        return pendingFor(wakeId);
      }),

    getEvent: (wakeId, handle, eventId) =>
      Effect.gen(function* () {
        purgeSync();
        const evt = events.get(eventId);
        if (!evt || evt.wakeId !== wakeId || evt.handle !== handle) {
          return yield* Effect.fail(
            notFound(`Wake event not found on this watch: ${eventId.slice(0, 16)}`),
          );
        }
        return evt;
      }),

    deliver: (wakeId, handle) =>
      Effect.gen(function* () {
        purgeSync();
        const sub = watches.get(wakeId);
        if (!sub) return yield* Effect.fail(notFound(`Wake not found: ${wakeId}`));
        if (sub.handle !== handle) {
          return yield* Effect.fail(
            validationError("Only the watcher can take a wake event"),
          );
        }
        const pending = pendingFor(wakeId);
        const first = pending[0];
        if (!first) return null;
        let delivered = first;
        if (sub.consume) {
          delivered = new WakeEvent({ ...first, acked: true });
          events.set(first.id, delivered);
        }
        restatus(sub);
        return delivered;
      }),

    ack: (wakeId, handle, eventIds) =>
      Effect.gen(function* () {
        const sub = watches.get(wakeId);
        if (!sub) return yield* Effect.fail(notFound(`Wake not found: ${wakeId}`));
        if (sub.handle !== handle) {
          return yield* Effect.fail(validationError("Only the watcher can ack a wake"));
        }
        const ids = eventIds && eventIds.length > 0 ? new Set(eventIds) : null;
        for (const e of events.values()) {
          if (e.wakeId !== wakeId || e.acked) continue;
          if (ids && !ids.has(e.id)) continue;
          events.set(e.id, new WakeEvent({ ...e, acked: true }));
        }
        return restatus(sub);
      }),

    cancel: (wakeId, handle) =>
      Effect.gen(function* () {
        const sub = watches.get(wakeId);
        if (!sub) return yield* Effect.fail(notFound(`Wake not found: ${wakeId}`));
        if (sub.handle !== handle) {
          return yield* Effect.fail(
            validationError("Only the watcher can cancel a wake"),
          );
        }
        if (sub.status === "cancelled") return sub;
        const next = new WakeSubscription({ ...sub, status: "cancelled" });
        watches.set(wakeId, next);
        return next;
      }),

    purgeExpired: () => Effect.sync(() => purgeSync()),
  };
};

export const WakeLive = Layer.succeed(WakeService, makeMemoryWake());
