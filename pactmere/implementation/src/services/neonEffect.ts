import { NeonTransaction } from "./StoreTransaction";
import { Effect, Option } from "effect";
import type { AppError } from "../lib/effect";
import { databaseError } from "../lib/effect";
import { getDb, type Db } from "./Db";

/**
 * Typed DB promise wrapper so Effect.tryPromise does not collapse success to
 * `unknown` (common when Drizzle query types are deep / IDE-resolved poorly).
 * Prefer an explicit type argument at the call site: `tryDb<Row[]>(...)`.
 */
export const tryDb = <A>(
  run: () => PromiseLike<A>,
  message: string,
): Effect.Effect<A, AppError> =>
  Effect.tryPromise({
    try: run,
    catch: (cause) => databaseError(message, cause),
  });

/** Fail closed when DATABASE_URL / Neon is unavailable. */
export const requireDb = (): Effect.Effect<Db, AppError> =>
  Effect.gen(function* () {
    const transaction = yield* Effect.serviceOption(NeonTransaction);
    if (Option.isSome(transaction)) return transaction.value;
    return yield* Effect.try({
      try: (): Db => getDb(),
      catch: (cause) => databaseError("Failed to get DB", cause),
    });
  });

/**
 * Soft getDb for memory-fallback / best-effort mirror paths.
 * Returns null when Neon is unavailable (never fails the Effect).
 */
export const optionalDb = (): Effect.Effect<Db | null, never> =>
  requireDb().pipe(Effect.catchAll(() => Effect.succeed(null)));
