import Database from "better-sqlite3";
import { drizzle } from "drizzle-orm/better-sqlite3";
import { Effect, Exit, Option } from "effect";
import type { AppError } from "../../src/lib/effect";
import { transactionError } from "../../src/services/StoreTransaction";
import { getSqliteDb, SqliteTransaction, type SqliteDb } from "./store";
import * as schema from "./schema-sqlite";

/** Dedicated connection: another request must never execute inside this request's transaction. */
export const withSqliteTransaction = <A, R>(
  effect: Effect.Effect<A, AppError, R>,
): Effect.Effect<A, AppError, R> =>
  Effect.gen(function* () {
    if (Option.isSome(yield* Effect.serviceOption(SqliteTransaction)))
      return yield* effect;
    const base = yield* Effect.try({ try: getSqliteDb, catch: transactionError });
    return yield* Effect.acquireUseRelease(
      Effect.try({
        try: () => {
          const connection = new Database(base.$client.name, { timeout: 0 });
          connection.pragma("foreign_keys = ON");
          try {
            connection.exec("BEGIN IMMEDIATE");
          } catch (e) {
            connection.close();
            throw e;
          }
          return drizzle(connection, { schema }) as SqliteDb;
        },
        catch: transactionError,
      }),
      (db) =>
        Effect.gen(function* () {
          const result = yield* Effect.exit(
            effect.pipe(Effect.provideService(SqliteTransaction, db)),
          );
          if (Exit.isFailure(result)) return yield* Effect.failCause(result.cause);
          yield* Effect.try({
            try: () => db.$client.exec("COMMIT"),
            catch: transactionError,
          });
          return result.value;
        }),
      (db) =>
        Effect.sync(() => {
          if (db.$client.inTransaction) db.$client.exec("ROLLBACK");
          db.$client.close();
        }),
    );
  });
