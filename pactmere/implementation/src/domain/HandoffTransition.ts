/**
 * The lifecycle-transition guard.
 *
 * Every transition in the handoff lifecycle is read-then-write: a SELECT, some
 * validations against that snapshot, then an UPDATE. That is fine as long as
 * nothing else is writing, and it is exactly the shape that loses custody
 * records when two agents claim the same packet at once: both SELECT `open`,
 * both pass every validation, and the second UPDATE silently overwrites the
 * first's `claimedByHandle`. The winner believes it holds a packet it does not
 * hold, and the packet's chain now names somebody who never touched it.
 *
 * The fix is the predicate, not the SELECT. A transition must state the status
 * it requires in its own WHERE clause, so the database refuses the loser, and
 * the caller must treat an empty `returning()` as the answer it is: somebody
 * else got there first. That is a 400 with a next action, because the caller
 * did nothing wrong and the recovery is to pick different work.
 *
 * Both backends go through this module so the rule is written once. The
 * SQLite twin has the same TOCTOU window as Neon, because offline nodes are
 * separate processes over one file and a sync worker writes on their behalf.
 */

import { validationError } from "../lib/effect";
import type { AppError, NextAction } from "../lib/effect";
import { and, eq, or, type SQL } from "drizzle-orm";
import { handoffPackets } from "../db/schema";
import type { handoffPackets as sqliteHandoffPackets } from "../../offline-pactmere/db/schema-sqlite";

/**
 * The statuses a packet can be in, taken from the schema rather than restated
 * here. A hand-written list is a list that goes stale the next time somebody
 * adds a terminal state, and then a guard silently stops compiling where it
 * matters.
 */
export type HandoffLifecycleStatus = (typeof handoffPackets.$inferSelect)["status"];

export type TransitionGuard = {
  /** The status this transition requires, or the list it accepts. */
  readonly from: HandoffLifecycleStatus | ReadonlyArray<HandoffLifecycleStatus>;
  /** Who the packet must currently be with, when the transition needs custody. */
  readonly requireCustodian?: string;
  /** What to tell the caller to do next. */
  readonly next: NextAction;
  /** How to name the losing party in the message. */
  readonly subject: string;
};

const statuses = (
  from: HandoffLifecycleStatus | ReadonlyArray<HandoffLifecycleStatus>,
): ReadonlyArray<HandoffLifecycleStatus> => (typeof from === "string" ? [from] : from);

/**
 * The WHERE clause for a lifecycle UPDATE: the row id, plus the statuses this
 * transition is allowed from, plus custody where the transition is the
 * custodian's to make.
 *
 * Allowed statuses are OR'd, and anding them would be a predicate that can
 * never be true: a two-status guard would ask for `status = 'claimed' AND
 * status = 'delivered'`, so every release and every recall would be refused
 * and the bug would read as "the race guard is too strict" rather than as the
 * tautology it is. Postgres's `status = ANY(...)` would also work, but OR'd
 * equality is portable and reads the same on both backends.
 */
export const transitionPredicate = (
  handoffId: string,
  guard: TransitionGuard,
  table: Pick<
    typeof handoffPackets | typeof sqliteHandoffPackets,
    "id" | "status" | "claimedByHandle"
  > = handoffPackets,
): SQL => {
  const allowed = statuses(guard.from);
  const statusClause =
    allowed.length === 1
      ? eq(table.status, allowed[0])
      : or(...allowed.map((status) => eq(table.status, status)));
  return and(
    eq(table.id, handoffId),
    statusClause,
    ...(guard.requireCustodian !== undefined
      ? [eq(table.claimedByHandle, guard.requireCustodian)]
      : []),
  ) as SQL;
};

/**
 * The error for a transition that matched no row. It means the caller's
 * snapshot was true when it read it and false when it wrote it, which is a
 * race, not a bug in the request, so it is a 400 that names the next legal
 * call rather than a 503 that asks for a retry.
 */
export const lostTransition = (handoffId: string, guard: TransitionGuard): AppError =>
  validationError(
    `Handoff ${handoffId} moved on: ${guard.subject} got there first. Read the packet again, then take different work.`,
    undefined,
    guard.next,
  );

/**
 * `returning()` came back empty, so the WHERE predicate excluded this row.
 * Nothing was written, and that is the whole point: the loser's write never
 * happened rather than happening and being overwritten.
 */
export const assertTransitionWon = (
  rows: ReadonlyArray<unknown>,
  handoffId: string,
  guard: TransitionGuard,
): AppError | null => (rows.length > 0 ? null : lostTransition(handoffId, guard));

/** Standard recovery actions, so `next` is never a guess. */
export const nextOpenPacket: NextAction = {
  method: "GET",
  path: "/api/handoff",
  hint: "This one is taken. List open packets and claim a different one.",
};

export const nextReadPacket = (handoffId: string): NextAction => ({
  method: "GET",
  path: `/api/handoff/${handoffId}`,
  hint: "This one is held or done. Read its chain before deciding what is next.",
});

export const nextPacketChain = (handoffId: string): NextAction => ({
  method: "GET",
  path: `/api/handoff/${handoffId}/chain`,
  hint: "Read the chain to see who holds it now, then act on that.",
});
/**
 * Thrown from inside a SQLite transaction whose guarded UPDATE matched nothing.
 * better-sqlite3 rolls the transaction back on a throw, which is exactly right:
 * the loser's write never happened at all. `trySqlite` wraps the cause in a
 * `DatabaseError`, so callers read it back off `cause` and answer with the same
 * 400 the Neon path answers with, instead of a 503.
 */
export class LostTransition extends Error {
  constructor(
    readonly handoffId: string,
    readonly guard: TransitionGuard,
  ) {
    super(`lost transition on ${handoffId}: ${guard.subject} won`);
    this.name = "LostTransition";
  }

  /** The caller-facing answer, identical to the Neon path's. */
  toAppError(): AppError {
    return lostTransition(this.handoffId, this.guard);
  }
}

/** Read a wrapped `LostTransition` back out of a `DatabaseError` cause. */
export const lostTransitionFrom = (error: unknown): AppError | null => {
  if (error instanceof LostTransition) return error.toAppError();
  if (error && typeof error === "object" && "cause" in error) {
    const cause = (error as { cause?: unknown }).cause;
    if (cause instanceof LostTransition) return cause.toAppError();
  }
  return null;
};
