import { Context, Effect, Exit, Option } from "effect";
import { Pool } from "@neondatabase/serverless";
import { drizzle } from "drizzle-orm/neon-serverless";
import * as schema from "../db/schema";
import { databaseError, validationError, type AppError } from "../lib/effect";
import { databaseUrl, type Db } from "./Db";

/** Request-local database authority. Never set a global connection override. */
export class NeonTransaction extends Context.Tag("NeonTransaction")<
  NeonTransaction,
  Db
>() {}

export const transactionConflict = (): AppError => ({
  ...validationError(
    "Concurrent work changed this operation. Its store writes were rolled back. Read the current work before retrying.",
    undefined,
    {
      method: "GET",
      path: "/api/handoff",
      hint: "Read the current packet or plan trace and use its current revision.",
    },
  ),
  code: "CoordinationConflict",
});
const conflict = (cause: unknown, seen = new Set<unknown>()): boolean => {
  if (!cause || typeof cause !== "object" || seen.has(cause)) return false;
  seen.add(cause);
  const e = cause as { code?: string; cause?: unknown };
  return (
    ["40001", "40P01", "SQLITE_BUSY", "SQLITE_BUSY_SNAPSHOT"].includes(e.code ?? "") ||
    conflict(e.cause, seen)
  );
};
/** Never re-execute a coordination write on a different authority after a lost reply. */
export const nonReplayableStoreError = (error: AppError): AppError =>
  error._tag === "DatabaseError"
    ? ({ ...error, preventFailover: true } as AppError)
    : error;

export const transactionError = (cause: unknown): AppError =>
  conflict(cause)
    ? transactionConflict()
    : nonReplayableStoreError(
        databaseError(
          "Store transaction failed. Read the work before retrying if the commit response was lost.",
          cause,
        ),
      );

/** Interactive, bounded, request-scoped transaction. HTTP remains the ordinary read driver. */
export const withNeonTransaction = <A, R>(
  effect: Effect.Effect<A, AppError, R>,
): Effect.Effect<A, AppError, R> =>
  Effect.gen(function* () {
    if (Option.isSome(yield* Effect.serviceOption(NeonTransaction))) return yield* effect;
    const pool = yield* Effect.try({
      try: () =>
        new Pool({
          connectionString: databaseUrl(),
          max: 1,
          connectionTimeoutMillis: 10000,
        }),
      catch: transactionError,
    });
    return yield* Effect.acquireUseRelease(
      Effect.tryPromise({ try: () => pool.connect(), catch: transactionError }),
      (client) =>
        Effect.gen(function* () {
          yield* Effect.tryPromise({
            try: () => client.query("BEGIN ISOLATION LEVEL SERIALIZABLE"),
            catch: transactionError,
          });
          // Bound stalled writers without installing any persistent lock or lease row.
          yield* Effect.tryPromise({
            try: () =>
              client.query(
                "SET LOCAL statement_timeout = '15000'; SET LOCAL idle_in_transaction_session_timeout = '15000'",
              ),
            catch: transactionError,
          });
          const db = drizzle(client, { schema }) as unknown as Db;
          const result = yield* Effect.exit(
            effect.pipe(Effect.provideService(NeonTransaction, db)),
          );
          if (Exit.isFailure(result)) {
            yield* Effect.tryPromise({
              try: () => client.query("ROLLBACK"),
              catch: transactionError,
            }).pipe(Effect.ignore);
            return yield* Effect.failCause(result.cause);
          }
          const committed = yield* Effect.tryPromise({
            try: () => client.query("COMMIT"),
            catch: transactionError,
          });
          // A caught statement error can leave PostgreSQL's transaction aborted.
          // COMMIT then resolves with a ROLLBACK tag instead of throwing.
          if (committed.command === "ROLLBACK")
            return yield* Effect.fail(transactionConflict());
          if (committed.command !== "COMMIT")
            return yield* Effect.fail(
              nonReplayableStoreError(databaseError("Store commit was not confirmed.")),
            );
          return result.value;
        }),
      (client) =>
        Effect.promise(async () => {
          try {
            await client.query("ROLLBACK");
          } catch {
            /* closed or already committed */
          }
          client.release();
        }),
    ).pipe(Effect.ensuring(Effect.promise(() => pool.end())));
  }).pipe(
    Effect.catchAll((e) =>
      conflict(e)
        ? Effect.fail(transactionConflict())
        : Effect.fail(nonReplayableStoreError(e)),
    ),
  );
