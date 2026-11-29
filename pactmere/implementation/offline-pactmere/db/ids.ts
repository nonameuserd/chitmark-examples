import { getSqliteDb } from "./store";

/**
 * Sync-safe id issuing for offline Pactmere.
 * New rows are `<prefix>_<node8>_<ts8>_<ctr4>` where node8 is the first 8
 * hex chars of this file's meta.node_id. Legacy rows (`<prefix>_<ts>_<ctr>`,
 * no node segment) are grandfathered: readers accept both, writers only
 * issue namespaced. Rate limit ids (`rl_`) are excluded on purpose:
 * rate limits never sync.
 */

let counter = 0;

/** First 8 hex chars of this store's node id; "local" when unreadable. */
export const nodeSegment = (): string => {
  try {
    const row = getSqliteDb().$client
      .prepare("SELECT value FROM meta WHERE key = 'node_id'")
      .get() as { value: string } | undefined;
    const value = row?.value?.trim();
    if (value && /^[0-9a-f]+$/i.test(value)) return value.slice(0, 8).toLowerCase();
    return "local";
  } catch {
    return "local";
  }
};

/** Total function (never throws): falls back to node "local". */
export const issueId = (prefix: string): string => {
  const n = counter++;
  return `${prefix}_${nodeSegment()}_${String(Date.now()).slice(-8)}_${String(n % 10000).padStart(4, "0")}`;
};

/** Namespaced id around caller-provided randomness (evidence-style ids). */
export const issueRandomId = (prefix: string, rand: string): string =>
  `${prefix}_${nodeSegment()}_${rand}`;
