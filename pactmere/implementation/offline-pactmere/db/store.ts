import Database from "better-sqlite3";
import { chmodSync } from "node:fs";
import { drizzle } from "drizzle-orm/better-sqlite3";
import { Effect, Context, Option } from "effect";
import { eq } from "drizzle-orm";
import type { AppError } from "../../src/lib/effect";
import { databaseError, nextJoin, validationError } from "../../src/lib/effect";
import { handleBindingConflict } from "../../src/domain/Agent";
import { agents } from "./schema-sqlite";
import * as schema from "./schema-sqlite";
import { ensureOfflineSchema } from "./bootstrap";

export type SqliteDb = ReturnType<typeof drizzle<typeof schema>>;
export class SqliteTransaction extends Context.Tag("SqliteTransaction")<
  SqliteTransaction,
  SqliteDb
>() {}

/** Transaction handle for multi-statement atomic batches (purge + tombstones). */
export type SqliteTx = Parameters<Parameters<SqliteDb["transaction"]>[0]>[0];

let configuredPath: string | undefined;
let cached: SqliteDb | undefined;

/** Explicit path override (tests, serve script). Clears the cached handle. */
export const configureOfflineStore = (path: string): void => {
  configuredPath = path;
  cached = undefined;
};

const resolvePath = (): string => {
  if (configuredPath) return configuredPath;
  try {
    return process.env?.PACTMERE_SQLITE_PATH?.trim() || "./pactmere.db";
  } catch {
    return "./pactmere.db";
  }
};

/** Open (creating + bootstrapping on first use) the SQLite file. */
export const getSqliteDb = (): SqliteDb => {
  if (!cached) {
    const path = resolvePath();
    const raw = new Database(path);
    raw.pragma("foreign_keys = ON");
    // Owner read/write only: the file holds bearer-equivalent secrets
    // (attestation/session signatures) plus token hashes. Best effort on
    // platforms without POSIX modes.
    try {
      chmodSync(path, 0o600);
    } catch {
      // ignore (Windows, read-only media)
    }
    const db = drizzle(raw, { schema });
    ensureOfflineSchema(db);
    cached = db;
  }
  return cached;
};

export type StoreKind = "neon" | "sqlite" | "auto";

/**
 * Explicit backend selection. Unset means neon (current behavior,
 * unchanged). Garbage fails closed. `auto` serves Neon while reachable
 * and SQLite during outages (failover.ts).
 */
export const resolveStoreKind = (): StoreKind => {
  let raw: string | undefined;
  try {
    raw = process.env?.PACTMERE_STORE?.trim().toLowerCase();
  } catch {
    raw = undefined;
  }
  if (!raw || raw === "neon") return "neon";
  if (raw === "sqlite") return "sqlite";
  if (raw === "auto") return "auto";
  throw new Error(`Unknown PACTMERE_STORE: ${raw} (expected neon, sqlite, or auto)`);
};

/** Effect wrapper for sync better-sqlite3 calls (mirrors tryDb). */
export const trySqlite = <A>(run: () => A, message: string): Effect.Effect<A, AppError> =>
  Effect.try({
    try: run,
    catch: (cause) => databaseError(message, cause),
  });

/** Fail closed when the SQLite store is unavailable. */
export const requireSqliteDb = (): Effect.Effect<SqliteDb, AppError> =>
  Effect.gen(function* () {
    const transaction = yield* Effect.serviceOption(SqliteTransaction);
    if (Option.isSome(transaction)) return transaction.value;
    return yield* Effect.try({
      try: (): SqliteDb => getSqliteDb(),
      catch: (cause) => databaseError("Failed to open SQLite store", cause),
    });
  });

/**
 * A handle binds to exactly one agentId (`agents.handle` is UNIQUE).
 * See `src/lib/agentBinding.ts` for the full note: refusing the binding
 * conflict here is what keeps a swallowed agents insert from turning
 * into a foreign-key 503, and keeps another handle off the row.
 */
export const assertSqliteHandleBinding = (
  db: SqliteDb,
  handle: string,
  agentId: string,
): Effect.Effect<void, AppError> =>
  Effect.gen(function* () {
    const bound = yield* trySqlite<Array<{ id: string }>>(
      () =>
        db
          .select({ id: agents.id })
          .from(agents)
          .where(eq(agents.handle, handle))
          .limit(1)
          .all(),
      "Failed to look up handle binding",
    );
    const conflict = handleBindingConflict(handle, agentId, bound[0]?.id);
    if (conflict) {
      return yield* Effect.fail(validationError(conflict, undefined, nextJoin));
    }
  });
