import { Effect, Layer, Schema } from "effect";
import {
  Counter,
  CounterIncrementInput,
  CounterGetInput,
  COUNTER_TTL_MS,
} from "../../src/domain/Counter";
import { validationError } from "../../src/lib/effect";
import { trySqlite, requireSqliteDb } from "../db/store";
import { recordTombstone } from "../db/tombstones";
import { appendOutbox } from "../db/outbox";
import { pactmereCounters } from "../db/schema-sqlite";
import { eq, and, gt, lt, lte, desc, sql } from "drizzle-orm";
import { CounterService } from "../../src/services/CounterService";
import type { CounterRepo } from "../../src/services/CounterService";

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
 * SQLite implementation of CounterRepo for offline Pactmere.
 * Fully DB-backed (stronger than the Neon memory + best-effort mirror).
 */
const makeSqliteCounter = (): CounterRepo => {
  return {
    increment: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(CounterIncrementInput)(input).pipe(
          Effect.mapError((e) =>
            validationError("Invalid counter increment", e as never),
          ),
        );
        const db = yield* requireSqliteDb();
        const id = `${decoded.namespace}:${decoded.key}`;
        const now = new Date();
        yield* trySqlite(
          () =>
            db
              .delete(pactmereCounters)
              .where(and(eq(pactmereCounters.id, id), lte(pactmereCounters.expiresAt, now)))
              .run(),
          "Failed to purge expired counter",
        );
        const rows = yield* trySqlite<CounterRow[]>(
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
              .returning()
              .all(),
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
        const db = yield* requireSqliteDb();
        const id = `${decoded.namespace}:${decoded.key}`;
        const rows = yield* trySqlite<CounterRow[]>(
          () =>
            db
              .select()
              .from(pactmereCounters)
              .where(eq(pactmereCounters.id, id))
              .limit(1)
              .all(),
          "Failed to get counter",
        );
        const found = rows[0];
        if (!found)
          return yield* Effect.fail(validationError(`Counter not found: ${id}`));
        if (found.expiresAt.getTime() < Date.now()) {
          yield* trySqlite<unknown>(
            () =>
              db
                .delete(pactmereCounters)
                .where(
                  and(eq(pactmereCounters.id, id), lte(pactmereCounters.expiresAt, new Date())),
                )
                .run(),
            "Failed to delete expired counter",
          ).pipe(Effect.ignore);
          return yield* Effect.fail(validationError(`Counter expired: ${id}`));
        }
        return toDomain(found);
      }),
    listByHandle: (handle) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const now = new Date();
        const rows = yield* trySqlite<CounterRow[]>(
          () =>
            db
              .select()
              .from(pactmereCounters)
              .where(
                and(eq(pactmereCounters.handle, handle), gt(pactmereCounters.expiresAt, now)),
              )
              .orderBy(desc(pactmereCounters.updatedAt))
              .all(),
          "Failed to list counters",
        );
        return rows.map(toDomain);
      }),
    purgeExpired: () =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const deleted = yield* trySqlite<Array<{ id: string }>>(
          () =>
            db.transaction((tx) => {
              const rows = tx
                .delete(pactmereCounters)
                .where(lt(pactmereCounters.expiresAt, new Date()))
                .returning({ id: pactmereCounters.id })
                .all();
              for (const r of rows) {
                recordTombstone(tx, "counter", r.id, "ttl-expired");
                appendOutbox(tx, "counter", "delete", r.id, { id: r.id });
              }
              return rows;
            }),
          "Failed to purge counters",
        );
        return deleted.length;
      }),
  };
};

export const CounterSqliteLive = Layer.succeed(CounterService, makeSqliteCounter());
