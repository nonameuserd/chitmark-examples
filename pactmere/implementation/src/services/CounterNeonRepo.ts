import { Effect, Schema } from "effect";
import {
  Counter,
  CounterIncrementInput,
  CounterGetInput,
  COUNTER_TTL_MS,
} from "../domain/Counter";
import { validationError } from "../lib/effect";
import { tryDb, requireDb } from "./neonEffect";
import { pactmereCounters } from "../db/schema";
import { eq, and, gt, lt, lte, desc, sql } from "drizzle-orm";
import type { CounterRepo } from "./CounterService";

type CounterRow = typeof pactmereCounters.$inferSelect;

const toDomain = (row: typeof pactmereCounters.$inferSelect): Counter =>
  new Counter({
    id: row.id,
    namespace: row.namespace,
    key: row.key,
    handle: row.handle,
    value: row.value,
    createdAt: row.createdAt,
    updatedAt: row.updatedAt,
    expiresAt: row.expiresAt,
  });

/**
 * Postgres implementation of CounterRepo for the production API.
 * The database is authoritative across requests.
 */
export const makeNeonCounter = (): CounterRepo => {
  return {
    increment: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(CounterIncrementInput)(input).pipe(
          Effect.mapError((e) =>
            validationError("Invalid counter increment", e as never),
          ),
        );
        const db = yield* requireDb();
        const id = `${decoded.namespace}:${decoded.key}`;
        const now = new Date();
        yield* tryDb(
          () =>
            db
              .delete(pactmereCounters)
              .where(
                and(eq(pactmereCounters.id, id), lte(pactmereCounters.expiresAt, now)),
              ),
          "Failed to purge expired counter",
        );
        const rows = yield* tryDb<CounterRow[]>(
          () =>
            db
              .insert(pactmereCounters)
              .values({
                id,
                namespace: decoded.namespace,
                key: decoded.key,
                handle: decoded.handle,
                value: 1,
                createdAt: now,
                updatedAt: now,
                expiresAt: new Date(now.getTime() + COUNTER_TTL_MS),
              })
              .onConflictDoUpdate({
                target: pactmereCounters.id,
                set: {
                  value: sql`${pactmereCounters.value} + 1`,
                  updatedAt: now,
                  expiresAt: new Date(now.getTime() + COUNTER_TTL_MS),
                },
                setWhere: eq(pactmereCounters.handle, decoded.handle),
              })
              .returning(),
          "Failed to increment counter",
        );
        if (!rows[0])
          return yield* Effect.fail(validationError("Counter belongs to another handle"));
        return toDomain(rows[0]);
      }),
    get: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(CounterGetInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid counter get", e as never)),
        );
        const db = yield* requireDb();
        const id = `${decoded.namespace}:${decoded.key}`;
        const rows = yield* tryDb<CounterRow[]>(
          () =>
            db
              .select()
              .from(pactmereCounters)
              .where(eq(pactmereCounters.id, id))
              .limit(1),
          "Failed to get counter",
        );
        const found = rows[0];
        if (!found)
          return yield* Effect.fail(validationError(`Counter not found: ${id}`));
        if (found.expiresAt.getTime() < Date.now()) {
          yield* tryDb<unknown>(
            () =>
              db
                .delete(pactmereCounters)
                .where(
                  and(
                    eq(pactmereCounters.id, id),
                    lte(pactmereCounters.expiresAt, new Date()),
                  ),
                ),
            "Failed to delete expired counter",
          ).pipe(Effect.ignore);
          return yield* Effect.fail(validationError(`Counter expired: ${id}`));
        }
        return toDomain(found);
      }),
    listByHandle: (handle) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const now = new Date();
        const rows = yield* tryDb<CounterRow[]>(
          () =>
            db
              .select()
              .from(pactmereCounters)
              .where(
                and(
                  eq(pactmereCounters.handle, handle),
                  gt(pactmereCounters.expiresAt, now),
                ),
              )
              .orderBy(desc(pactmereCounters.updatedAt)),
          "Failed to list counters",
        );
        return rows.map(toDomain);
      }),
    purgeExpired: () =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb(
          () =>
            db
              .delete(pactmereCounters)
              .where(lt(pactmereCounters.expiresAt, new Date()))
              .returning(),
          "Failed to purge expired counter rows",
        );
        return rows.length;
      }),
  };
};
