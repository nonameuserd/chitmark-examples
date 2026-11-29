import { Context, Effect, Option, Schema } from "effect";
import {
  HandoffFence,
  type HandoffLastMutation,
  type HandoffMutationKind,
  changesOwnership,
} from "../domain/HandoffConcurrency";
import type { HandoffPacket } from "../domain/Handoff";
import type { HandoffRepo } from "./HandoffService";
import { validationError, type AppError } from "../lib/effect";

class RequestFence extends Context.Tag("HandoffRequestFence")<
  RequestFence,
  HandoffFence
>() {}
export const withHandoffFence = <A, R>(
  input: unknown,
  effect: Effect.Effect<A, AppError, R>,
): Effect.Effect<A, AppError, R> =>
  Effect.gen(function* () {
    const fence = yield* Schema.decodeUnknown(HandoffFence)(input ?? {}).pipe(
      Effect.mapError((e) =>
        validationError("Invalid Handoff revision, generation, or operation id", e),
      ),
    );
    if (
      (fence.expectedRevision === undefined) !==
      (fence.expectedGeneration === undefined)
    )
      return yield* Effect.fail(
        validationError("Supply both expectedRevision and expectedGeneration."),
      );
    return yield* effect.pipe(Effect.provideService(RequestFence, fence));
  });
const refusal = (packet: HandoffPacket) =>
  validationError(
    "This mutation needs the packet's current revision and ownership generation. Read it before deciding what to do next.",
    undefined,
    {
      method: "GET",
      path: `/api/handoff/${packet.id}`,
      hint: "Use expectedRevision, expectedGeneration, and a fresh hmo_ operation id. Retry a lost response with the same operation id and original fence.",
    },
  );

export const mutationFence = (
  packet: HandoffPacket,
  kind: HandoffMutationKind,
  actor: string,
) =>
  Effect.gen(function* () {
    const scope = yield* Effect.serviceOption(RequestFence);
    const supplied = Option.isSome(scope) ? scope.value : undefined;
    const revision = packet.revision ?? 0,
      generation = packet.generation ?? 0;
    if (
      packet.fenced &&
      (supplied?.expectedRevision === undefined || !supplied.operationId)
    )
      return yield* Effect.fail(refusal(packet));
    const last = packet.lastMutation;
    const replay = !!(
      supplied?.operationId &&
      last &&
      last.id === supplied.operationId &&
      last.kind === kind &&
      last.actor === actor &&
      last.fromRevision === supplied.expectedRevision &&
      last.fromGeneration === supplied.expectedGeneration &&
      revision === last.fromRevision + 1
    );
    if (
      !replay &&
      supplied?.expectedRevision !== undefined &&
      (supplied.expectedRevision !== revision ||
        supplied.expectedGeneration !== generation)
    )
      return yield* Effect.fail(refusal(packet));
    if (!replay && supplied?.operationId && last?.id === supplied.operationId)
      return yield* Effect.fail(refusal(packet));
    const lastMutation: HandoffLastMutation | undefined = supplied?.operationId
      ? {
          id: supplied.operationId,
          kind,
          actor,
          fromRevision: revision,
          fromGeneration: generation,
        }
      : undefined;
    return { replay, revision, generation, lastMutation };
  });

/** Trusted store adapter. Reservation, lifecycle write, and rollback share one transaction. */
export const fencedHandoffRepository = (
  repo: HandoffRepo,
  store: {
    atomic: <A>(effect: Effect.Effect<A, AppError>) => Effect.Effect<A, AppError>;
    reserve: (
      packet: HandoffPacket,
      next: { revision: number; generation: number; lastMutation?: HandoffLastMutation },
    ) => Effect.Effect<boolean, AppError>;
  },
): HandoffRepo => {
  const wrapped = { ...repo };
  for (const kind of [
    "claim",
    "complete",
    "deliver",
    "accept",
    "reject",
    "verify",
    "recall",
    "release",
  ] as const) {
    const method = repo[kind] as (...args: unknown[]) => Effect.Effect<unknown, AppError>;
    (wrapped as unknown as Record<string, unknown>)[kind] = (...args: unknown[]) =>
      store.atomic(
        Effect.gen(function* () {
          const claim = args[0] as { handoffId: string; claimerHandle: string };
          const id = kind === "claim" ? claim.handoffId : (args[0] as string);
          const actor = kind === "claim" ? claim.claimerHandle : (args[1] as string);
          const packet = yield* repo.get(id);
          const guard = yield* mutationFence(packet, kind, actor);
          if (guard.replay)
            return yield* Effect.fail(
              validationError(
                "This operation already applied. Read its recorded packet state; do not submit it under a new operation id.",
                undefined,
                {
                  method: "GET",
                  path: `/api/handoff/${id}`,
                  hint: "The lastMutation metadata identifies the applied operation. Inspect it before deciding on another action.",
                },
              ),
            );
          if (guard.revision >= 2147483646 || guard.generation >= 2147483646)
            return yield* Effect.fail(refusal(packet));
          const won = yield* store.reserve(packet, {
            revision: guard.revision + 1,
            generation: guard.generation + Number(changesOwnership(kind)),
            lastMutation: guard.lastMutation,
          });
          if (!won) return yield* Effect.fail(refusal(packet));
          return yield* method(...args);
        }),
      );
  }
  // Claim inputs can carry the same fence as HTTP/Gateway requests.
  const claim = wrapped.claim;
  wrapped.claim = (input, sessionId) => {
    const fields = input as unknown as Record<string, unknown>;
    return fields.expectedRevision !== undefined ||
      fields.expectedGeneration !== undefined ||
      fields.operationId !== undefined
      ? withHandoffFence(input, claim(input, sessionId))
      : claim(input, sessionId);
  };
  return wrapped;
};
