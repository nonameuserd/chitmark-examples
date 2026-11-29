import { eq, lt } from "drizzle-orm";
import type { SqliteDb, SqliteTx } from "./store";
import { tombstones } from "./schema-sqlite";

type SqliteSession = SqliteDb | SqliteTx;

/**
 * Sync tombstone journal (Phase 2). Every destructive transition records
 * (surface, id, at, reason) so future merges apply deletes before rows.
 * Plain sync functions (no Effect): callers invoke them inside the same
 * better-sqlite3 transaction as the mutation.
 */

export const recordTombstone = (
  db: SqliteSession,
  surface: string,
  id: string,
  reason: string,
): void => {
  db.insert(tombstones)
    .values({ id, surface, at: new Date(), reason })
    .onConflictDoNothing()
    .run();
};

export const isTombstoned = (db: SqliteSession, id: string): boolean => {
  const rows = db
    .select({ id: tombstones.id })
    .from(tombstones)
    .where(eq(tombstones.id, id))
    .limit(1)
    .all();
  return rows.length > 0;
};

/** Drop tombstones older than `before` (2x surface TTL policy). */
export const pruneTombstones = (db: SqliteSession, before: Date): number => {
  const deleted = db
    .delete(tombstones)
    .where(lt(tombstones.at, before))
    .returning({ id: tombstones.id })
    .all();
  return deleted.length;
};
