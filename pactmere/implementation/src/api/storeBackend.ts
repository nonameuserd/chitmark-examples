import { Context, type Effect } from "effect";
import type { AppError } from "../lib/effect";
/**
 * Store backend hooks for the Pactmere HTTP API.
 *
 * The Cloudflare Pages Functions bundle (Workers) must never statically
 * import the offline SQLite stack: better-sqlite3 is a native Node module
 * and fails the Functions build (`Could not resolve "fs"` / `"path"`).
 * This module therefore has zero offline imports. The default backend is
 * Neon-only and safe to bundle for Pages (which never sets PACTMERE_STORE
 * to sqlite or auto; those modes stay fail-closed 503 there).
 *
 * Node runtimes (vite dev plugin, `pnpm offline`, offline tests) install
 * the SQLite-capable backend via setStoreBackend() from
 * offline-pactmere/storeBackend.ts. That file is imported only by Node
 * entry points, never by functions/api.
 */

import type { SyncTarget } from "../../offline-pactmere/sync/apply";

export type StoreKind = "neon" | "sqlite" | "auto";

export type StoreBackend = {
  readonly sqliteTransaction?: <A, R>(
    effect: Effect.Effect<A, AppError, R>,
  ) => Effect.Effect<A, AppError, R>;
  /** Read the configured store. Never throws (garbage behaves as neon). */
  readonly storeKind: () => StoreKind;
  /** Last known backend for auto mode (neon when unknown). */
  readonly currentBackend: () => "neon" | "sqlite";
  /** Re-probe Neon reachability in auto mode (no-op otherwise). */
  readonly ensureProbed: () => Promise<void>;
  /** Flip to SQLite after a neon DatabaseError (auto mode). */
  readonly recordOutage: () => void;
  /**
   * Effect layer serving SQLite traffic. Throws when SQLite is
   * unavailable on this runtime (Workers).
   */
  readonly sqliteLayer: () => unknown;
  /** Throws when the SQLite file cannot be opened. */
  readonly assertSqliteAvailable: () => void;
  /** SQLite branch of handle resolution (null when absent). */
  readonly resolveSqliteHandle: (agentId: string) => Promise<string | null>;
  /** SQLite db handle for the sync push route (throws when unavailable). */
  readonly sqliteDb: () => unknown;
  /** Sync target over the SQLite handle (throws when unavailable). */
  readonly sqliteSyncTarget: () => SyncTarget;
  /** True when the SQLite file opens. */
  readonly sqliteHealthy: () => boolean;
};

/** The selected repository layer and transaction authority must travel together per request. */
export class ApiStoreAuthority extends Context.Tag("ApiStoreAuthority")<
  ApiStoreAuthority,
  {
    kind: "neon" | "sqlite";
    atomic?: <A, R>(
      effect: Effect.Effect<A, AppError, R>,
    ) => Effect.Effect<A, AppError, R>;
  }
>() {}

const readStoreKindEnv = (): StoreKind => {
  try {
    const env = typeof process !== "undefined" ? process.env?.PACTMERE_STORE : undefined;
    const raw = (env ?? "").trim().toLowerCase();
    if (!raw || raw === "neon") return "neon";
    if (raw === "sqlite") return "sqlite";
    if (raw === "auto") return "auto";
    return "neon";
  } catch {
    return "neon";
  }
};

const unavailable = (): never => {
  throw new Error("SQLite store is unavailable on this runtime");
};

/** Neon-only backend: the Pages Functions default. */
export const neonStoreBackend: StoreBackend = {
  storeKind: readStoreKindEnv,
  currentBackend: () => "neon",
  ensureProbed: () => Promise.resolve(),
  recordOutage: () => {},
  sqliteLayer: unavailable,
  assertSqliteAvailable: unavailable,
  resolveSqliteHandle: () => Promise.resolve(null),
  sqliteDb: unavailable,
  sqliteSyncTarget: unavailable,
  sqliteHealthy: () => false,
};

let active: StoreBackend = neonStoreBackend;

/** Install the Node SQLite-capable backend (Node entry points only). */
export const setStoreBackend = (backend: StoreBackend): void => {
  active = backend;
};

/** Restore the Neon-only default (tests). */
export const resetStoreBackend = (): void => {
  active = neonStoreBackend;
};

/** Active backend for this process. */
export const storeBackend = (): StoreBackend => active;

/**
 * Stamp observability emissions with the active backend so waves and
 * dashboards can tell which store answered. Never throws. Lives here
 * (not in offline-pactmere/failover.ts) so the Neon ObservabilityService
 * stays bundlable for Pages Functions.
 */
export const stampBackendMeta = (
  meta?: Record<string, unknown>,
  actualBackend?: "neon" | "sqlite",
): Record<string, unknown> | null => {
  if (!meta) return null;
  const backend = storeBackend();
  const store = backend.storeKind();
  const activeBackend = store === "auto" ? backend.currentBackend() : store;
  return { ...meta, storeBackend: actualBackend ?? activeBackend, store };
};
