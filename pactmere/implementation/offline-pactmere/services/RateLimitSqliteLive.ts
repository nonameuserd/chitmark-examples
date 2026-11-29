import { Effect, Layer } from "effect";
import { and, eq, gt, lt, lte, or, sql } from "drizzle-orm";
import { randomHex } from "../../src/lib/hash";
import { RateLimitService } from "../../src/services/RateLimitService";
import type { RateLimitRepo } from "../../src/services/RateLimitService";
import { trySqlite, requireSqliteDb } from "../db/store";
import { rateLimitEvents } from "../db/schema-sqlite";

/**
 * SQLite sliding-window rate limiter for offline Pactmere.
 *
 * Same claim-then-rank shape as the Neon layer, inside one transaction. The
 * old count-then-insert let two callers both pass, so the effective limit was
 * limit x N; a sync worker writing on this node's behalf makes that a real
 * interleaving rather than a theoretical one.
 */
const makeSqliteRateLimit = (): RateLimitRepo => {
  let counter = 0;
  const newId = (): string =>
    `rl_${Date.now().toString(36)}_${String(counter++).padStart(4, "0")}_${randomHex(6)}`;
  return {
    check: (handle, key, limit, windowMs) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const now = new Date();
        const windowStart = new Date(now.getTime() - windowMs);
        const id = newId();

        // Insert first and rank afterwards, for the same reason as the Neon
        // layer: count-then-insert lets two callers both pass and both insert,
        // so the effective limit is limit x N. Inside one transaction the
        // claim, the rank, and the rollback are one atomic step on a file that
        // a sync worker may also be writing.
        const outcome = yield* trySqlite<{ allowed: boolean; oldestMs: number | null }>(
          () =>
            db.transaction((tx) => {
              tx.insert(rateLimitEvents)
                .values({ id, handle, key, createdAt: now })
                .run();
              const rank = tx
                .select({ count: sql<number>`cast(count(*) as integer)` })
                .from(rateLimitEvents)
                .where(
                  and(
                    eq(rateLimitEvents.handle, handle),
                    eq(rateLimitEvents.key, key),
                    gt(rateLimitEvents.createdAt, windowStart),
                    or(
                      lt(rateLimitEvents.createdAt, now),
                      and(eq(rateLimitEvents.createdAt, now), lte(rateLimitEvents.id, id)),
                    ),
                  ),
                )
                .get() as { count: number } | undefined;
              const position = rank?.count ?? Number.MAX_SAFE_INTEGER;
              if (position > limit) {
                // A refused claim leaves no row behind, so the window only
                // holds requests that were actually allowed.
                tx.delete(rateLimitEvents).where(eq(rateLimitEvents.id, id)).run();
                const oldest = tx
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
                  .limit(1)
                  .get() as { createdAt: Date } | undefined;
                return { allowed: false, oldestMs: oldest?.createdAt.getTime() ?? null };
              }
              return { allowed: true, oldestMs: null };
            }),
          "RateLimit check failed",
        );

        if (!outcome.allowed) {
          const retryAfter =
            outcome.oldestMs !== null
              ? windowMs - (Date.now() - outcome.oldestMs)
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
        const db = yield* requireSqliteDb();
        yield* trySqlite<unknown>(
          () =>
            db
              .delete(rateLimitEvents)
              .where(
                and(eq(rateLimitEvents.handle, handle), eq(rateLimitEvents.key, key)),
              )
              .run(),
          "RateLimit reset failed",
        );
      }),
  };
};

export const RateLimitSqliteLive = Layer.succeed(RateLimitService, makeSqliteRateLimit());
