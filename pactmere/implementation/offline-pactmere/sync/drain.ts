import { getSqliteDb } from "../db/store";
import { listUnacked, markAcked } from "../db/outbox";
import { applyBatch, type PushEntry, type SyncTarget } from "./apply";
import { makeNeonTarget } from "./target-neon";

/**
 * Drain the local outbox into Neon (failover recovery path).
 * Capped batches per trigger so a huge backlog never blocks one caller;
 * the next probe tick continues while unacked entries remain.
 * Tests may inject a SyncTarget factory (second SQLite acting as online).
 */

const BATCH = 200;
const MAX_BATCHES_PER_TRIGGER = 10;

let targetFactory: () => SyncTarget = makeNeonTarget;

/** Override the drain destination (tests). Null restores Neon. */
export const setDrainTargetFactory = (fn: (() => SyncTarget) | null): void => {
  targetFactory = fn ?? makeNeonTarget;
};

export const drainOutboxToNeon = async (): Promise<{
  pushed: number;
  acked: number;
  quarantined: number;
}> => {
  const db = getSqliteDb();
  const target = targetFactory();
  let pushed = 0;
  let acked = 0;
  let quarantined = 0;
  for (let batch = 0; batch < MAX_BATCHES_PER_TRIGGER; batch++) {
    const pending = listUnacked(db, BATCH);
    if (pending.length === 0) break;
    const entries: Array<PushEntry> = pending.map((e) => ({
      surface: e.surface,
      op: e.op,
      rowId: e.rowId,
      payload: JSON.parse(e.payload) as unknown,
    }));
    const outcomes = await applyBatch(target, entries);
    const ackSeqs: Array<number> = [];
    for (let i = 0; i < outcomes.length; i++) {
      const outcome = outcomes[i]!;
      pushed += 1;
      if (outcome.status === "quarantined") {
        quarantined += 1;
        continue;
      }
      ackSeqs.push(pending[i]!.seq);
    }
    markAcked(db, ackSeqs);
    acked += ackSeqs.length;
    if (pending.length < BATCH) break;
  }
  return { pushed, acked, quarantined };
};
