import { Schema } from "effect";

/**
 * Agent — legacy domain shape for an autonomous software actor.
 * Prefer `Actor` (`src/domain/Actor.ts`) with `actorType: "agent"` for new
 * surfaces. Wire IDs stay `agentId` for API compatibility.
 */

export const AgentKind = Schema.Union(
  Schema.Literal("assistant"),
  Schema.Literal("coder"),
  Schema.Literal("researcher"),
  Schema.Literal("operator"),
  Schema.Literal("browser"),
);
export type AgentKind = typeof AgentKind.Type;

export class Agent extends Schema.Class<Agent>("Agent")({
  id: Schema.String,
  handle: Schema.String,
  kind: AgentKind,
  model: Schema.String,
  owner: Schema.String,
  attested: Schema.Boolean,
  reputation: Schema.Number,
  createdAt: Schema.Date,
}) {}

export const AgentId = Schema.String.pipe(Schema.brand("AgentId"));
export type AgentId = typeof AgentId.Type;

/**
 * A handle binds to exactly one agentId (`agents.handle` is UNIQUE).
 * Every surface that writes an agent row is declaring that binding, so
 * a claimed handle that already belongs to a different agentId is a
 * real conflict, never a no-op insert.
 */
export const handleBindingMessage = (handle: string, boundAgentId: string): string =>
  `Handle "${handle}" is already bound to agentId ${boundAgentId}. Re-join with that agentId, or choose a new handle.`;

/** The conflict message, or null when the binding is free or already ours. */
export const handleBindingConflict = (
  handle: string,
  claimedAgentId: string,
  boundAgentId: string | undefined | null,
): string | null =>
  boundAgentId && boundAgentId !== claimedAgentId
    ? handleBindingMessage(handle, boundAgentId)
    : null;
