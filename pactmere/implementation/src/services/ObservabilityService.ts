import { Effect, Layer, Context, Schema } from "effect";
import {
  ObservabilityEvent,
  FleetObservabilityRollup,
  HandleActivityRate,
  ObservabilityPage,
  ObservabilityQuery,
} from "../domain/Observability";
import type { AppError } from "../lib/effect";
import { databaseError } from "../lib/effect";
import { tryDb, optionalDb } from "./neonEffect";
import { observabilityEvents } from "../db/schema";
import { desc, eq, gt, gte, lt, or, sql, and } from "drizzle-orm";
import { stampBackendMeta } from "../api/storeBackend";

type ObsRow = typeof observabilityEvents.$inferSelect;

const toEvent = (r: ObsRow): ObservabilityEvent =>
  new ObservabilityEvent({
    id: r.id,
    kind: r.kind,
    ...(r.agentId ? { agentId: r.agentId } : {}),
    ...(r.handle ? { handle: r.handle } : {}),
    ...(r.city ? { city: r.city } : {}),
    ...(r.meta ? { meta: r.meta } : {}),
    createdAt: r.createdAt,
  });

/**
 * The SQL filter for one `ObservabilityQuery`, shared by the Neon and SQLite
 * layers so a handle filter cannot mean two things on two backends.
 *
 * `handle` compares case-insensitively because handle comparison is
 * case-insensitive everywhere else in Pactmere (`normRouteHandle`), and an audit
 * reader typing `@Ana` must get Ana's rows rather than an empty page.
 */
export const observabilityFilter = (q: ObservabilityQuery) => {
  const handle = q.handle?.trim().toLowerCase();
  return and(
    ...[
      q.kind ? eq(observabilityEvents.kind, q.kind) : undefined,
      handle ? sql`lower(${observabilityEvents.handle}) = ${handle}` : undefined,
      q.since ? gte(observabilityEvents.createdAt, q.since) : undefined,
      q.until ? lt(observabilityEvents.createdAt, q.until) : undefined,
    ].filter((c): c is NonNullable<typeof c> => c !== undefined),
  );
};

/**
 * UX.5.1: the filter, cursor, and page rules, in one pure function.
 *
 * Both the memory and the SQLite layer page through this so their pagination is
 * the same pagination. The Neon layer cannot (it pages in SQL), so the rules it
 * cannot express in the query are pinned against this by a test rather than left
 * to drift.
 *
 * `store` is newest-first, which is the order `emit` maintains and every list
 * read returns. The cursor is the id of the newest row already seen, and paging
 * walks *past* that row rather than to a row with that id: an id that has been
 * purged, or a filter that excluded it, must not strand the reader.
 */
export const pageEvents = (
  store: ReadonlyArray<ObservabilityEvent>,
  q: ObservabilityQuery,
): ObservabilityPage => {
  const handle = q.handle?.trim().toLowerCase();
  const matchedRows = store
    .filter((e) => {
      if (q.kind && e.kind !== q.kind) return false;
      if (handle && (e.handle ?? "").toLowerCase() !== handle) return false;
      if (q.since && e.createdAt.getTime() < q.since.getTime()) return false;
      if (q.until && e.createdAt.getTime() >= q.until.getTime()) return false;
      return true;
    })
    // Explicit order rather than trusting `emit` to keep the array sorted:
    // two events in the same millisecond would otherwise page in an order the
    // SQL twin cannot reproduce, and the two would disagree on the same cursor.
    .sort((a, b) => {
      const byTime = b.createdAt.getTime() - a.createdAt.getTime();
      return byTime !== 0 ? byTime : b.id.localeCompare(a.id);
    });
  let start = 0;
  if (q.cursor) {
    const at = matchedRows.findIndex((e) => e.id === q.cursor);
    // An unknown cursor means the page it named is gone. Starting at the
    // newest row is the recoverable answer: the reader sees recent rows and can
    // page on, rather than seeing nothing and concluding the log is empty.
    start = at >= 0 ? at + 1 : 0;
  }
  const events = matchedRows.slice(start, start + q.limit);
  const nextCursor = events.length > 0 ? events[events.length - 1]!.id : null;
  const hasMore = start + events.length < matchedRows.length;
  return new ObservabilityPage({
    events,
    nextCursor,
    hasMore,
    matched: matchedRows.length,
  });
};

export interface ObservabilityRepo {
  readonly emit: (
    kind: string,
    meta?: Record<string, unknown> & { agentId?: string; handle?: string; city?: string },
  ) => Effect.Effect<ObservabilityEvent, AppError>;
  readonly list: (
    limit?: number,
  ) => Effect.Effect<ReadonlyArray<ObservabilityEvent>, AppError>;
  readonly listByKind: (
    kind: string,
    limit?: number,
  ) => Effect.Effect<ReadonlyArray<ObservabilityEvent>, AppError>;
  readonly getFleetRollup: (
    windowMs?: number,
  ) => Effect.Effect<FleetObservabilityRollup, AppError>;
  /**
   * UX.5.1: the filtered, cursor-paged read the operator audit and the export
   * both use. Implemented in every layer rather than assembled in the route, so
   * a filter cannot mean one thing on Neon and another offline.
   */
  readonly query: (
    query: ObservabilityQuery,
  ) => Effect.Effect<ObservabilityPage, AppError>;
}

export class ObservabilityService extends Context.Tag("ObservabilityService")<
  ObservabilityService,
  ObservabilityRepo
>() {}

export const makeMemoryObservability = (): ObservabilityRepo => {
  const store: Array<ObservabilityEvent> = [];
  let counter = 0;
  return {
    emit: (kind, meta) =>
      Effect.sync(() => {
        const id = `obs_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;
        const now = new Date();
        const stamped = stampBackendMeta(meta);
        const ev = new ObservabilityEvent({
          id,
          kind,
          ...(meta?.agentId ? { agentId: meta.agentId } : {}),
          ...(meta?.handle ? { handle: String(meta.handle) } : {}),
          ...(meta?.city ? { city: String(meta.city) } : {}),
          ...(stamped ? { meta: JSON.stringify(stamped) } : {}),
          createdAt: now,
        });
        store.unshift(ev);
        if (store.length > 500) store.length = 500;
        return ev;
      }),
    list: (limit = 100) => Effect.sync(() => store.slice(0, limit)),
    listByKind: (kind, limit = 100) =>
      Effect.sync(() => store.filter((e) => e.kind === kind).slice(0, limit)),
    query: (q) => Effect.sync(() => pageEvents(store, q)),
    getFleetRollup: (windowMs = 24 * 60 * 60 * 1000) =>
      Effect.sync(() => {
        const now = Date.now();
        const since = now - windowMs;
        const recent = store.filter((e) => e.createdAt.getTime() > since);

        // Count by kind
        const byKind: Record<string, number> = {};
        for (const e of recent) {
          byKind[e.kind] = (byKind[e.kind] ?? 0) + 1;
        }

        // Per-handle rates for garden.yield and handoff.claim
        const handleMap = new Map<
          string,
          { gardenYields: number; handoffClaims: number }
        >();
        for (const e of recent) {
          if (!e.handle) continue;
          const h = handleMap.get(e.handle) ?? { gardenYields: 0, handoffClaims: 0 };
          if (e.kind === "garden.yield") h.gardenYields++;
          if (e.kind === "handoff.claim") h.handoffClaims++;
          handleMap.set(e.handle, h);
        }

        const handleRates: Array<HandleActivityRate> = Array.from(
          handleMap.entries(),
        ).map(
          ([handle, rates]) =>
            new HandleActivityRate({
              handle,
              gardenYields: rates.gardenYields,
              handoffClaims: rates.handoffClaims,
              windowMs,
            }),
        );

        return new FleetObservabilityRollup({
          byKind,
          handleRates,
          windowMs,
          generatedAt: new Date(),
        });
      }),
  };
};

const makeNeonObservability = (): ObservabilityRepo => {
  let counter = 0;
  const mem = makeMemoryObservability();
  return {
    emit: (kind, meta) =>
      Effect.gen(function* () {
        const ev = yield* mem.emit(kind, meta);
        const db = yield* optionalDb();
        if (db) {
          yield* tryDb<unknown>(
            () =>
              db.insert(observabilityEvents).values({
                id: ev.id,
                kind: ev.kind,
                agentId: ev.agentId ?? null,
                handle: ev.handle ?? null,
                city: ev.city ?? null,
                meta: ev.meta ?? null,
                createdAt: ev.createdAt,
              }),
            "Failed to mirror observability event",
          ).pipe(Effect.ignore);
        }
        return ev;
      }),
    list: (limit = 100) =>
      Effect.gen(function* () {
        const db = yield* optionalDb();
        if (!db) return yield* mem.list(limit);
        const rows = yield* tryDb<ObsRow[]>(
          () =>
            db
              .select()
              .from(observabilityEvents)
              .orderBy(desc(observabilityEvents.createdAt))
              .limit(limit),
          "Failed to list observability",
        );
        return rows.map(toEvent);
      }),
    query: (q) =>
      Effect.gen(function* () {
        const db = yield* optionalDb();
        if (!db) return yield* mem.query(q);
        const filter = observabilityFilter(q);
        // Keyset pagination, not OFFSET. The cursor row's own `createdAt` is
        // what pages: `id` is unique but not ordered by time, so an OFFSET
        // would shift under a concurrent emit and skip rows. The tie-break on
        // `id` matters because two rows can share a millisecond, and without it
        // Postgres may return either one first, which is a skipped row.
        const cursorRows = q.cursor
          ? yield* tryDb<Array<{ createdAt: Date }>>(
              () =>
                db
                  .select({ createdAt: observabilityEvents.createdAt })
                  .from(observabilityEvents)
                  .where(eq(observabilityEvents.id, q.cursor!))
                  .limit(1),
              "Failed to resolve observability cursor",
            )
          : [];
        const cursorAt = cursorRows[0]?.createdAt;
        const where =
          cursorAt && q.cursor
            ? and(
                filter,
                or(
                  lt(observabilityEvents.createdAt, cursorAt),
                  and(
                    eq(observabilityEvents.createdAt, cursorAt),
                    lt(observabilityEvents.id, q.cursor),
                  ),
                ),
              )
            : filter;
        const rows = yield* tryDb<ObsRow[]>(
          () =>
            db
              .select()
              .from(observabilityEvents)
              .where(where)
              .orderBy(desc(observabilityEvents.createdAt), desc(observabilityEvents.id))
              .limit(q.limit + 1),
          "Failed to query observability",
        );
        const hasMore = rows.length > q.limit;
        const events = rows.slice(0, q.limit).map(toEvent);
        const countRows = yield* tryDb<Array<{ count: number }>>(
          () =>
            db
              .select({ count: sql<number>`count(*)` })
              .from(observabilityEvents)
              .where(filter),
          "Failed to count observability",
        );
        return new ObservabilityPage({
          events,
          nextCursor: events.length > 0 ? events[events.length - 1]!.id : null,
          hasMore,
          matched: Number(countRows[0]?.count ?? 0),
        });
      }),
    listByKind: (kind, limit = 100) =>
      Effect.gen(function* () {
        const db = yield* optionalDb();
        if (!db) return yield* mem.listByKind(kind, limit);
        const rows = yield* tryDb<ObsRow[]>(
          () =>
            db
              .select()
              .from(observabilityEvents)
              .where(eq(observabilityEvents.kind, kind))
              .orderBy(desc(observabilityEvents.createdAt))
              .limit(limit),
          "Failed to list observability by kind",
        );
        return rows.map(toEvent);
      }),
    getFleetRollup: (windowMs = 24 * 60 * 60 * 1000) =>
      Effect.gen(function* () {
        const db = yield* optionalDb();
        if (!db) return yield* mem.getFleetRollup(windowMs);

        const since = new Date(Date.now() - windowMs);

        // Count by kind
        const kindRows = yield* tryDb<Array<{ kind: string; count: number }>>(
          () =>
            db
              .select({
                kind: observabilityEvents.kind,
                count: sql<number>`count(*)`.as("count"),
              })
              .from(observabilityEvents)
              .where(gt(observabilityEvents.createdAt, since))
              .groupBy(observabilityEvents.kind),
          "Failed to get observability by kind",
        );
        const byKind: Record<string, number> = {};
        for (const row of kindRows) {
          byKind[row.kind] = Number(row.count);
        }

        // Per-handle rates for garden.yield and handoff.claim
        const handleRows = yield* tryDb<
          Array<{ handle: string | null; kind: string; count: number }>
        >(
          () =>
            db
              .select({
                handle: observabilityEvents.handle,
                kind: observabilityEvents.kind,
                count: sql<number>`count(*)`.as("count"),
              })
              .from(observabilityEvents)
              .where(
                and(
                  gt(observabilityEvents.createdAt, since),
                  sql`${observabilityEvents.handle} IS NOT NULL`,
                ),
              )
              .groupBy(observabilityEvents.handle, observabilityEvents.kind),
          "Failed to get handle rates",
        );

        const handleMap = new Map<
          string,
          { gardenYields: number; handoffClaims: number }
        >();
        for (const row of handleRows) {
          if (!row.handle) continue;
          const h = handleMap.get(row.handle) ?? { gardenYields: 0, handoffClaims: 0 };
          if (row.kind === "garden.yield") h.gardenYields += Number(row.count);
          if (row.kind === "handoff.claim") h.handoffClaims += Number(row.count);
          handleMap.set(row.handle, h);
        }

        const handleRates: Array<HandleActivityRate> = Array.from(
          handleMap.entries(),
        ).map(
          ([handle, rates]) =>
            new HandleActivityRate({
              handle,
              gardenYields: rates.gardenYields,
              handoffClaims: rates.handoffClaims,
              windowMs,
            }),
        );

        return new FleetObservabilityRollup({
          byKind,
          handleRates,
          windowMs,
          generatedAt: new Date(),
        });
      }),
  };
};

export const ObservabilityLive = Layer.succeed(
  ObservabilityService,
  makeMemoryObservability(),
);
export const ObservabilityNeonLive = Layer.succeed(
  ObservabilityService,
  makeNeonObservability(),
);
