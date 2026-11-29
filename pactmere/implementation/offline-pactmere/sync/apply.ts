import { decideRow, decideTombstone, isSyncSurface, type SyncSurface } from "./decision";

/**
 * Sync applier (Phase 3). Applies pushed entries against any SyncTarget
 * (SQLite node, Neon server) in order: tombstone deletes first, then row
 * upserts. Pure orchestration; targets own the dialect.
 */

export class NodeAuthoritativeSyncError extends Error {}

export type SyncTarget = {
  hasTombstone: (id: string) => Promise<boolean>;
  upsert: (surface: SyncSurface, row: Record<string, unknown>) => Promise<void>;
  deleteById: (surface: SyncSurface, id: string) => Promise<void>;
};

export type PushEntry = {
  readonly surface: string;
  readonly op: "create" | "update" | "delete";
  readonly rowId: string;
  readonly payload: unknown;
};

export type PushOutcome =
  | { readonly rowId: string; readonly status: "applied" | "skipped" }
  | { readonly rowId: string; readonly status: "quarantined"; readonly reason: string };

/** Apply one entry. Throws only on target failure (caller decides retry). */
export const applyEntry = async (
  target: SyncTarget,
  entry: PushEntry,
): Promise<PushOutcome> => {
  if (!isSyncSurface(entry.surface)) {
    return { rowId: entry.rowId, status: "quarantined", reason: "unknown-surface" };
  }
  const surface = entry.surface;
  if (entry.op === "delete") {
    decideTombstone(entry.rowId);
    try {
      await target.deleteById(surface, entry.rowId);
    } catch (cause) {
      if (cause instanceof NodeAuthoritativeSyncError)
        return {
          rowId: entry.rowId,
          status: "quarantined",
          reason: "fenced-work-is-node-authoritative",
        };
      throw cause;
    }
    return { rowId: entry.rowId, status: "applied" };
  }
  const decision = decideRow(
    surface,
    entry.rowId,
    entry.payload,
    await target.hasTombstone(entry.rowId),
  );
  if (decision.action === "skip") {
    return { rowId: entry.rowId, status: "skipped" };
  }
  if (decision.action === "quarantine") {
    return { rowId: entry.rowId, status: "quarantined", reason: decision.reason };
  }
  try {
    await target.upsert(surface, entry.payload as Record<string, unknown>);
  } catch {
    return { rowId: entry.rowId, status: "quarantined", reason: "upsert-failed" };
  }
  return { rowId: entry.rowId, status: "applied" };
};

/** Apply a batch in order; results align 1:1 with entries. */
export const applyBatch = async (
  target: SyncTarget,
  entries: ReadonlyArray<PushEntry>,
): Promise<Array<PushOutcome>> => {
  const outcomes: Array<PushOutcome> = [];
  for (const entry of entries) {
    outcomes.push(await applyEntry(target, entry));
  }
  return outcomes;
};
