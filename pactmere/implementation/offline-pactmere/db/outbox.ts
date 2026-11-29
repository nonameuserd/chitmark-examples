import { and, asc, eq, lt } from "drizzle-orm";
import type { SqliteDb, SqliteTx } from "./store";
import { outbox } from "./schema-sqlite";

export type OutboxOp = "create" | "update" | "delete";

/** Terminal outcome of a push attempt. Stays visible; never silently dropped. */
export type OutboxOutcome = "applied" | "quarantined" | "skipped";

export type OutboxEntry = {
  readonly seq: number;
  readonly surface: string;
  readonly op: OutboxOp;
  readonly rowId: string;
  readonly payload: string;
  readonly at: Date;
  readonly acked: boolean;
  readonly outcome: OutboxOutcome | null;
};

/**
 * Sync outbox (Phase 2). Mutations append entries in the same
 * better-sqlite3 transaction as the row write; the future sync worker
 * pushes in seq order and marks acked. Plain sync functions (no Effect):
 * layers call them inside `db.transaction()` closures.
 */

type SqliteSession = SqliteDb | SqliteTx;

const toEntry = (row: typeof outbox.$inferSelect): OutboxEntry => ({
  seq: row.seq,
  surface: row.surface,
  op: row.op as OutboxOp,
  rowId: row.rowId,
  payload: row.payload,
  at: row.at,
  acked: row.acked,
  outcome: (row.outcome as OutboxOutcome | null) ?? null,
});

export const appendOutbox = (
  db: SqliteSession,
  surface: string,
  op: OutboxOp,
  rowId: string,
  payload: unknown,
): void => {
  db.insert(outbox)
    .values({
      surface,
      op,
      rowId,
      payload: JSON.stringify(payload),
      at: new Date(),
      acked: false,
    })
    .run();
};

export const listUnacked = (db: SqliteSession, limit = 200): Array<OutboxEntry> => {
  const rows = db
    .select()
    .from(outbox)
    .where(eq(outbox.acked, false))
    .orderBy(outbox.seq)
    .limit(limit)
    .all();
  return rows.map(toEntry);
};

/** Acknowledge with a terminal outcome (rejected work stays visible). */
export const markAcked = (
  db: SqliteSession,
  seqs: ReadonlyArray<number>,
  outcome: OutboxOutcome = "applied",
): void => {
  for (const seq of seqs) {
    db.update(outbox).set({ acked: true, outcome }).where(eq(outbox.seq, seq)).run();
  }
};

/** Unacked backlog depth: the offline divergence gauge. */
export const outboxDepth = (db: SqliteSession): number => {
  const rows = db
    .select({ seq: outbox.seq })
    .from(outbox)
    .where(eq(outbox.acked, false))
    .all();
  return rows.length;
};

/**
 * Prune acknowledged entries older than the cutoff (default 30 days).
 * Field devices stay offline for weeks; never prune unacked work.
 */
export const pruneOutbox = (
  db: SqliteSession,
  olderThanMs = 30 * 24 * 60 * 60 * 1000,
): number => {
  const deleted = db
    .delete(outbox)
    .where(and(eq(outbox.acked, true), lt(outbox.at, new Date(Date.now() - olderThanMs))))
    .returning({ seq: outbox.seq })
    .all();
  return deleted.length;
};
