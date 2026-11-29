import { Effect, Layer, Context, Schema } from "effect";
import { tryDb, optionalDb } from "./neonEffect";
import { rateLimitEvents } from "../db/schema";
import { gt, lt, lte, and, eq, or, sql } from "drizzle-orm";
import type { AppError } from "../lib/effect";
import { databaseError } from "../lib/effect";
import { randomHex } from "../lib/hash";

/**
 * Atomic sliding-window rate limiter.
 * Memory impl for tests/local; Neon impl uses `rate_limit_events` table and counts within window.
 * This is the shared primitive that Presence and Board Neon layers should use.
 */

export interface RateLimitRepo {
  readonly check: (
    handle: string,
    key: string,
    limit: number,
    windowMs: number,
  ) => Effect.Effect<void, AppError>;
  readonly reset: (handle: string, key: string) => Effect.Effect<void, AppError>;
}

export class RateLimitService extends Context.Tag("RateLimitService")<
  RateLimitService,
  RateLimitRepo
>() {}

const makeMemoryRateLimit = (): RateLimitRepo => {
  const store = new Map<string, Array<number>>(); // handle:key -> timestamps
  return {
    check: (handle, key, limit, windowMs) =>
      Effect.gen(function* () {
        const k = `${handle}:${key}`;
        const now = Date.now();
        const arr = (store.get(k) ?? []).filter((t) => now - t < windowMs);
        if (arr.length >= limit) {
          const retryAfter = windowMs - (now - (arr[0] ?? now));
          return yield* Effect.fail({
            _tag: "RateLimited" as const,
            message: `Rate limited for ${key}`,
            retryAfterMs: retryAfter,
          });
        }
        arr.push(now);
        store.set(k, arr);
      }),
    reset: (handle, key) =>
      Effect.sync(() => {
        store.delete(`${handle}:${key}`);
      }),
  };
};

/**
 * Atomic sliding window: insert first, then ask what rank this row has.
 *
 * The old shape counted and then inserted, so two callers arriving together
 * both counted N-1, both passed, and both inserted: the effective limit was
 * `limit x N`. The comment above that insert admitted as much and named the
 * fix it did not apply.
 *
 * Ranking instead of counting needs no advisory lock and no serializable
 * transaction, which matters because this sits on the hot path of every
 * heartbeat and Board post. Each caller inserts its own row, counts how many
 * rows in the window sort at or before it, and if that rank exceeds the limit
 * it removes its own row and refuses. Concurrent callers therefore get
 * distinct ranks and exactly `limit` of them win, which is the semantics the
 * documented limits promise.
 *
 * Ordering is `(created_at, id)`: timestamps have millisecond resolution, so
 * ties are normal and the id breaks them deterministically. Without the
 * tiebreaker two callers inside the same millisecond could both claim the
 * last slot.
 */
const makeNeonRateLimit = (): RateLimitRepo => {
  const memFallback = makeMemoryRateLimit();
  let counter = 0;
  const newId = (): string =>
    `rl_${Date.now().toString(36)}_${String(counter++).padStart(4, "0")}_${randomHex(6)}`;

  return {
    check: (handle, key, limit, windowMs) =>
      Effect.gen(function* () {
        const useDb = yield* optionalDb();
        if (!useDb) return yield* memFallback.check(handle, key, limit, windowMs);

        const db = useDb;
        const now = new Date();
        const windowStart = new Date(now.getTime() - windowMs);
        const id = newId();

        // Claim the slot first. A refused claim removes its own row below, so
        // the window only ever holds rows that were actually allowed.
        yield* tryDb<unknown>(
          () => db.insert(rateLimitEvents).values({ id, handle, key, createdAt: now }),
          "RateLimit insert failed",
        );

        const rank = yield* tryDb<Array<{ count: number }>>(
          () =>
            db
              .select({ count: sql<number>`cast(count(*) as integer)` })
              .from(rateLimitEvents)
              .where(
                and(
                  eq(rateLimitEvents.handle, handle),
                  eq(rateLimitEvents.key, key),
                  gt(rateLimitEvents.createdAt, windowStart),
                  // Rank by (created_at, id): rows at or before this one.
                  or(
                    lt(rateLimitEvents.createdAt, now),
                    and(eq(rateLimitEvents.createdAt, now), lte(rateLimitEvents.id, id)),
                  ),
                ),
              ),
          "RateLimit rank failed",
        );

        const position = rank[0]?.count ?? Number.MAX_SAFE_INTEGER;
        if (position > limit) {
          yield* tryDb<unknown>(
            () => db.delete(rateLimitEvents).where(eq(rateLimitEvents.id, id)),
            "RateLimit rollback failed",
          );
          const oldest = yield* tryDb<Array<{ createdAt: Date }>>(
            () =>
              db
                .select({ createdAt: rateLimitEvents.createdAt })
                .from(rateLimitEvents)
                .where(
                  and(
                    eq(rateLimitEvents.handle, handle),
                    eq(rateLimitEvents.key, key),
                    gt(rateLimitEvents.createdAt, windowStart),
                  ),
                )
                .orderBy(rateLimitEvents.createdAt)
                .limit(1),
            "RateLimit oldest failed",
          ).pipe(Effect.catchAll(() => Effect.succeed([] as Array<{ createdAt: Date }>)));
          const retryAfter = oldest[0]
            ? windowMs - (Date.now() - oldest[0].createdAt.getTime())
            : windowMs;
          return yield* Effect.fail({
            _tag: "RateLimited" as const,
            message: `Rate limited for ${key}`,
            retryAfterMs: Math.max(0, retryAfter),
          });
        }
      }),
    reset: (handle, key) =>
      Effect.gen(function* () {
        const db = yield* optionalDb();
        if (!db) return yield* memFallback.reset(handle, key);
        yield* tryDb<unknown>(
          () =>
            db
              .delete(rateLimitEvents)
              .where(
                and(eq(rateLimitEvents.handle, handle), eq(rateLimitEvents.key, key)),
              ),
          "RateLimit reset failed",
        );
      }),
  };
};

export const RateLimitLive = Layer.succeed(RateLimitService, makeMemoryRateLimit());
export const RateLimitNeonLive = Layer.succeed(RateLimitService, makeNeonRateLimit());
