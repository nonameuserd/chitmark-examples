import { Effect, Option } from "effect";
import { eq } from "drizzle-orm";
import { agents } from "../db/schema";
import { handleBindingConflict } from "../domain/Agent";
import { tryDb } from "../services/neonEffect";
import type { Db } from "../services/Db";
import { ObservabilityService } from "../services/ObservabilityService";
import { nextJoin, validationError, type AppError } from "./effect";

/**
 * A handle binds to exactly one agentId (`agents.handle` is UNIQUE).
 *
 * Every surface that writes an agent row is declaring that binding, so a
 * claimed handle that already belongs to a different agentId is a real
 * conflict, not a no-op insert. Refusing it here turns two bad outcomes
 * into one honest one: a swallowed insert that later surfaces as a
 * foreign-key 503 "temporarily unavailable", or a silent success that
 * stamps somebody else's handle onto the row.
 *
 * Neon and SQLite each own their own IO for this (better-sqlite3 must
 * never be reachable from src/), and share the decision in
 * `handleBindingConflict`.
 */
export const assertHandleBinding = (
  db: Db,
  handle: string,
  agentId: string,
): Effect.Effect<void, AppError> =>
  Effect.gen(function* () {
    const bound = yield* tryDb<Array<{ id: string }>>(
      () =>
        db
          .select({ id: agents.id })
          .from(agents)
          .where(eq(agents.handle, handle))
          .limit(1),
      "Failed to look up handle binding",
    );
    const conflict = handleBindingConflict(handle, agentId, bound[0]?.id);
    if (conflict) {
      return yield* Effect.fail(validationError(conflict, undefined, nextJoin));
    }
  });

export type HandleBindingAttestation =
  | { readonly outcome: "declared" }
  | { readonly outcome: "held" }
  | {
      readonly outcome: "conflict";
      readonly handle: string;
      readonly agentId: string;
      readonly boundAgentId: string;
      readonly cause: "handle_bound_elsewhere" | "agent_id_holds_another_handle";
    };

/**
 * The softer sibling of `assertHandleBinding`, for the surfaces whose agents
 * row is a parent row for their own write rather than the thing being
 * requested.
 *
 * These sites used to `insert(agents).onConflictDoNothing()` and wrap the whole
 * statement in `Effect.ignore`. That is not free: `onConflictDoNothing` cannot
 * tell the caller *why* nothing was written, and `Effect.ignore` threw the
 * reason away. A handle claimed by one agent while another agent's id wrote the
 * row was, on Neon, completely invisible. The SQLite twin refuses, so the two
 * backends disagreed and the disagreement was invisible too.
 *
 * So this declares the binding when the handle is free, reports the row as
 * held when it is already ours, and *emits* `agent_binding.conflict` when it
 * belongs to somebody else. The request still succeeds, because the row being
 * written is the agent's message or candidate, not its identity: turning a
 * naming mistake on one agent into a refusal of another agent's write would be
 * a worse trade than a visible conflict. What is not acceptable is the
 * conflict being invisible, which is what the insert-and-ignore shape bought.
 *
 * A database failure still fails the request. Before, it did not: the insert
 * was ignored, the request continued, and the caller's own insert then failed
 * on the foreign key with a 503 that named the wrong cause.
 */
export const attestHandleBinding = (
  db: Db,
  input: { readonly handle: string; readonly agentId: string; readonly surface: string },
): Effect.Effect<HandleBindingAttestation, AppError> =>
  Effect.gen(function* () {
    const { handle, agentId } = input;
    const bound = yield* tryDb<Array<{ id: string }>>(
      () =>
        db
          .select({ id: agents.id })
          .from(agents)
          .where(eq(agents.handle, handle))
          .limit(1),
      "Failed to look up handle binding",
    );
    const conflict = handleBindingConflict(handle, agentId, bound[0]?.id);
    if (conflict) {
      return yield* reportBindingConflict({
        outcome: "conflict",
        handle,
        agentId,
        boundAgentId: bound[0]!.id,
        cause: "handle_bound_elsewhere",
        surface: input.surface,
      });
    }
    if (bound[0]?.id === agentId) return { outcome: "held" };

    yield* tryDb<unknown>(
      () =>
        db
          .insert(agents)
          .values({
            id: agentId,
            handle,
            kind: "assistant",
            model: "pactmere-1",
            owner: "pactmere",
            attested: true,
          })
          .onConflictDoNothing(),
      "Failed to upsert agent",
    );
    // The insert is `onConflictDoNothing`, so a row that already exists under
    // this agentId with a different handle writes nothing and still returns
    // quietly. Check the post-condition rather than reporting a declaration
    // that did not happen.
    const landed = yield* tryDb<Array<{ handle: string }>>(
      () =>
        db
          .select({ handle: agents.handle })
          .from(agents)
          .where(eq(agents.id, agentId))
          .limit(1),
      "Failed to confirm agent row",
    );
    if (landed[0] && landed[0].handle !== handle) {
      return yield* reportBindingConflict({
        outcome: "conflict",
        handle,
        agentId,
        boundAgentId: agentId,
        cause: "agent_id_holds_another_handle",
        surface: input.surface,
      });
    }
    return { outcome: "declared" } as const;
  });

type BindingConflict = Extract<HandleBindingAttestation, { outcome: "conflict" }> & {
  readonly surface: string;
};

/**
 * Make the conflict observable instead of invisible, which was the whole point
 * of replacing the ignored insert. Emitted on the observability stream, so an
 * operator can see which surface a handle collision is coming through, and
 * never fails the caller: an observability write failing is not a reason to
 * refuse the message that was already accepted.
 */
const reportBindingConflict = (
  conflict: BindingConflict,
): Effect.Effect<HandleBindingAttestation, AppError> =>
  Effect.gen(function* () {
    const obs = yield* Effect.serviceOption(ObservabilityService);
    if (Option.isSome(obs)) {
      yield* obs.value
        .emit("agent_binding.conflict", {
          // Deliberately not `agentId`. Both backends put a foreign key on
          // `observability_events.agent_id`, and the whole point of this event
          // is that the claiming agentId is *not* in `agents`: writing it there
          // would fail the insert, the failure would be swallowed, and the
          // conflict would be invisible for the second and more pointless
          // reason. The handle is what is in dispute, so the handle is the
          // column, and both ids ride in `meta`.
          handle: conflict.handle,
          claimedAgentId: conflict.agentId,
          boundAgentId: conflict.boundAgentId,
          cause: conflict.cause,
          surface: conflict.surface,
        })
        .pipe(Effect.catchAll(() => Effect.void));
    }
    return conflict;
  });
