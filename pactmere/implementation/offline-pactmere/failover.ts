import { sql } from "drizzle-orm";
import { getDb } from "../src/services/Db";
import { resolveStoreKind } from "./db/store";
import { drainOutboxToNeon } from "./sync/drain";

/**
 * Auto failover (Phase 4): PACTMERE_STORE=auto serves Neon while reachable,
 * SQLite during outages, and drains the outbox on recovery.
 *
 * Two cooperating mechanisms:
 * - Lazy probing: every request path calls ensureProbed(), which
 *   re-probes at most once per PACTMERE_AUTO_PROBE_MS (default 30s).
 * - Background watch: startFailoverWatch() flips on a timer even with
 *   no traffic (node runtimes only).
 * Request failures flip immediately via recordOutage() with one sqlite
 * retry in the API layer. Drains run through the setFailoverDrain hook
 * (default: real drainOutboxToNeon) and are observable via
 * awaitLastDrain(). Observability emissions stamp the active backend via
 * stampBackendMeta() in src/api/storeBackend.ts.
 */

export type Backend = "neon" | "sqlite";

type Probe = () => Promise<boolean>;
type DrainHook = () => Promise<unknown>;

let probeOverride: Probe | null = null;
let drainHook: DrainHook = () => drainOutboxToNeon();
let cached: { backend: Backend; at: number } | null = null;
let lastDrain: Promise<unknown> | null = null;
let watchTimer: ReturnType<typeof setInterval> | null = null;

/** Tests inject a probe; null restores the default chain. */
export const setFailoverProbe = (fn: Probe | null): void => {
  probeOverride = fn;
};

/** Override the recovery drain (tests); null restores the real drain. */
export const setFailoverDrain = (fn: DrainHook | null): void => {
  drainHook = fn ?? (() => drainOutboxToNeon());
};

/** Pin the backend without probing (tests, operator override). */
export const forceBackend = (backend: Backend): void => {
  cached = { backend, at: Date.now() };
};

/** Reset cache, probe, drain hook, and watch (tests). */
export const resetFailover = (): void => {
  cached = null;
  probeOverride = null;
  drainHook = () => drainOutboxToNeon();
  if (watchTimer) {
    clearInterval(watchTimer);
    watchTimer = null;
  }
};

const probeIntervalMs = (): number => {
  try {
    const raw = Number(process.env?.PACTMERE_AUTO_PROBE_MS);
    if (Number.isFinite(raw) && raw >= 50) return raw;
  } catch {
    // fall through to default
  }
  return 30_000;
};

/** Last known backend (neon when unknown). Sync; safe on hot paths. */
export const currentBackend = (): Backend => cached?.backend ?? "neon";

const probeNeon = async (): Promise<boolean> => {
  if (probeOverride) return probeOverride();
  try {
    const healthUrl = process.env?.PACTMERE_NEON_HEALTH_URL?.trim();
    if (healthUrl) {
      const res = await fetch(healthUrl);
      return res.ok;
    }
    const db = getDb();
    const raced = Promise.race([
      db.execute(sql`SELECT 1`),
      new Promise<never>((_, reject) => {
        setTimeout(() => reject(new Error("probe timeout")), 5000);
      }),
    ]);
    await raced;
    return true;
  } catch {
    return false;
  }
};

const triggerDrain = (): void => {
  const run = (async () => {
    await drainHook();
  })();
  lastDrain = run;
  run.catch((e: unknown) => {
    console.warn("[failover] drain failed:", (e as Error)?.message ?? e);
  });
};

/** Await the in-flight recovery drain, if any. */
export const awaitLastDrain = async (): Promise<void> => {
  await lastDrain;
};

/**
 * Probe now, update the cache, drain on recovery. Returns the backend.
 * Recovery (sqlite → neon) triggers the drain hook exactly once per flip.
 */
export const probeNow = async (): Promise<Backend> => {
  const prev = cached?.backend;
  const ok = await probeNeon();
  cached = { backend: ok ? "neon" : "sqlite", at: Date.now() };
  if (ok && prev === "sqlite") triggerDrain();
  return cached.backend;
};

/**
 * Re-probe at most once per interval (auto mode only). No-op otherwise.
 */
export const ensureProbed = async (): Promise<void> => {
  let kind: string;
  try {
    kind = resolveStoreKind();
  } catch {
    return;
  }
  if (kind !== "auto") return;
  const now = Date.now();
  if (cached && now - cached.at < probeIntervalMs()) return;
  await probeNow();
};

/** Background flip loop for trafficless nodes (node runtimes only). */
export const startFailoverWatch = (): void => {
  if (watchTimer) return;
  const timer = setInterval(() => {
    void probeNow();
  }, probeIntervalMs());
  const maybeUnref = timer as unknown as { unref?: () => void };
  if (typeof maybeUnref.unref === "function") maybeUnref.unref();
  watchTimer = timer;
};

/** A request hit a DatabaseError on neon: flip now, caller retries once. */
export const recordOutage = (): void => {
  cached = { backend: "sqlite", at: Date.now() };
};
