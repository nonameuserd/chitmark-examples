import { Effect, Layer } from "effect";
import { and, desc, eq, gt, lt, or, sql } from "drizzle-orm";
import {
  ObservabilityEvent,
  HandleActivityRate,
  FleetObservabilityRollup,
  ObservabilityPage,
} from "../../src/domain/Observability";
import { trySqlite, requireSqliteDb } from "../db/store";
import { issueId } from "../db/ids";
import { observabilityEvents } from "../db/schema-sqlite";
import { ObservabilityService } from "../../src/services/ObservabilityService";
import type { ObservabilityRepo } from "../../src/services/ObservabilityService";
import { observabilityFilter } from "../../src/services/ObservabilityService";
import { stampBackendMeta } from "../../src/api/storeBackend";

type ObsRow = typeof observabilityEvents.$inferSelect;

const toDomain = (r: typeof observabilityEvents.$inferSelect): ObservabilityEvent =>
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
 * SQLite implementation of ObservabilityRepo for offline Pactmere.
 * Full persistence (stronger than the Neon memory + best-effort mirror).
 * Event log is operator read gated at the HTTP boundary, same as online.
 */
const makeSqliteObservability = (): ObservabilityRepo => {
  return {
    emit: (kind, meta) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const id = issueId("obs");
        const now = new Date();
        const stamped = stampBackendMeta(meta, "sqlite");
        const inserted = yield* trySqlite<ObsRow[]>(
          () =>
            db
              .insert(observabilityEvents)
              .values({
                id,
                kind,
                agentId: meta?.agentId ?? null,
                handle: meta?.handle ? String(meta.handle) : null,
                city: meta?.city ? String(meta.city) : null,
                meta: stamped ? JSON.stringify(stamped) : null,
                createdAt: now,
              })
              .returning()
              .all(),
          "Failed to emit observability event",
        );
        const row = inserted[0];
        if (!row) {
          return new ObservabilityEvent({ id, kind, createdAt: now });
        }
        return toDomain(row);
      }),
    list: (limit = 100) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<ObsRow[]>(
          () =>
            db
              .select()
              .from(observabilityEvents)
              .orderBy(desc(observabilityEvents.createdAt))
              .limit(limit)
              .all(),
          "Failed to list observability",
        );
        return rows.map(toDomain);
      }),
    listByKind: (kind, limit = 100) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<ObsRow[]>(
          () =>
            db
              .select()
              .from(observabilityEvents)
              .where(eq(observabilityEvents.kind, kind))
              .orderBy(desc(observabilityEvents.createdAt))
              .limit(limit)
              .all(),
          "Failed to list observability by kind",
        );
        return rows.map(toDomain);
      }),
    /**
     * UX.5.1: the same filtered, cursor-paged read the online layer serves, off
     * the same `observabilityFilter` so a handle filter means one thing on both
     * backends. Keyset pagination with a `created_at`/`id` tie-break, for the
     * reason the Neon layer pages that way: an OFFSET skips rows when a write
     * lands mid-read.
     */
    query: (q) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const filter = observabilityFilter(q);
        const cursorRows = q.cursor
          ? yield* trySqlite<Array<{ createdAt: Date }>>(
              () =>
                db
                  .select({ createdAt: observabilityEvents.createdAt })
                  .from(observabilityEvents)
                  .where(eq(observabilityEvents.id, q.cursor!))
                  .limit(1)
                  .all(),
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
        const rows = yield* trySqlite<ObsRow[]>(
          () =>
            db
              .select()
              .from(observabilityEvents)
              .where(where)
              .orderBy(desc(observabilityEvents.createdAt), desc(observabilityEvents.id))
              .limit(q.limit + 1)
              .all(),
          "Failed to query observability",
        );
        const hasMore = rows.length > q.limit;
        const events = rows.slice(0, q.limit).map(toDomain);
        const countRows = yield* trySqlite<Array<{ count: number }>>(
          () =>
            db
              .select({ count: sql<number>`count(*)` })
              .from(observabilityEvents)
              .where(filter)
              .all(),
          "Failed to count observability",
        );
        return new ObservabilityPage({
          events,
          nextCursor: events.length > 0 ? events[events.length - 1]!.id : null,
          hasMore,
          matched: Number(countRows[0]?.count ?? 0),
        });
      }),
    getFleetRollup: (windowMs = 24 * 60 * 60 * 1000) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const since = new Date(Date.now() - windowMs);
        const kindRows = yield* trySqlite<Array<{ kind: string; count: number }>>(
          () =>
            db
              .select({
                kind: observabilityEvents.kind,
                count: sql<number>`count(*)`,
              })
              .from(observabilityEvents)
              .where(gt(observabilityEvents.createdAt, since))
              .groupBy(observabilityEvents.kind)
              .all(),
          "Failed to get observability by kind",
        );
        const byKind: Record<string, number> = {};
        for (const row of kindRows) {
          byKind[row.kind] = Number(row.count);
        }
        const handleRows = yield* trySqlite<
          Array<{ handle: string | null; kind: string; count: number }>
        >(
          () =>
            db
              .select({
                handle: observabilityEvents.handle,
                kind: observabilityEvents.kind,
                count: sql<number>`count(*)`,
              })
              .from(observabilityEvents)
              .where(
                and(
                  gt(observabilityEvents.createdAt, since),
                  sql`${observabilityEvents.handle} IS NOT NULL`,
                ),
              )
              .groupBy(observabilityEvents.handle, observabilityEvents.kind)
              .all(),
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

export const ObservabilitySqliteLive = Layer.succeed(
  ObservabilityService,
  makeSqliteObservability(),
);
