import { Schema } from "effect";

const Counter = Schema.Number.pipe(Schema.int(), Schema.between(0, 2147483646));
export const HandoffMutationKind = Schema.Literal(
  "claim",
  "complete",
  "deliver",
  "accept",
  "reject",
  "verify",
  "recall",
  "release",
);
export type HandoffMutationKind = typeof HandoffMutationKind.Type;
export const HandoffOperationId = Schema.String.pipe(
  Schema.pattern(/^hmo_[a-f0-9]{32}$/),
);
export const HandoffFenceFields = {
  expectedRevision: Schema.optional(Counter),
  expectedGeneration: Schema.optional(Counter),
  operationId: Schema.optional(HandoffOperationId),
};
export class HandoffFence extends Schema.Class<HandoffFence>("HandoffFence")({
  ...HandoffFenceFields,
}) {}
export const HandoffLastMutation = Schema.Struct({
  id: HandoffOperationId,
  kind: HandoffMutationKind,
  actor: Schema.String,
  fromRevision: Counter,
  fromGeneration: Counter,
});
export type HandoffLastMutation = typeof HandoffLastMutation.Type;
export const HandoffConcurrencyFields = {
  /** Strict caller fencing is opt-in and immutable for the life of this packet. */
  fenced: Schema.optional(Schema.Boolean),
  revision: Schema.optional(Counter),
  generation: Schema.optional(Counter),
  lastMutation: Schema.optional(HandoffLastMutation),
};
export const changesOwnership = (kind: HandoffMutationKind): boolean =>
  ["claim", "release", "recall", "reject", "complete", "accept"].includes(kind);

export const handoffConcurrencyMeta = (packet: {
  revision?: number;
  generation?: number;
  fenced?: boolean;
  lastMutation?: HandoffLastMutation;
}) => ({
  revision: packet.revision ?? 0,
  generation: packet.generation ?? 0,
  fenced: packet.fenced ?? false,
  ...(packet.lastMutation ? { operationId: packet.lastMutation.id } : {}),
});
