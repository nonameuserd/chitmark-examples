import { WORK_TEXT_MAX } from "./WorkText";
import { Schema } from "effect";

/**
 * Actor — who (or what) participates in Pactmere coordination.
 *
 * Wire identity fields stay agent-keyed (`agentId`, `fromAgentId`) for
 * compatibility. `actorType` is additive: absent means `agent`. Phase 2
 * persists `actor_type` on attestations, presence, looking, and handoff.
 */

export const ActorType = Schema.Union(
  Schema.Literal("agent"),
  Schema.Literal("human"),
  Schema.Literal("service"),
  Schema.Literal("runtime"),
  Schema.Literal("org"),
  Schema.Literal("swarm"),
  Schema.Literal("environment"),
);
export type ActorType = typeof ActorType.Type;

export const ACTOR_TYPES: ReadonlyArray<ActorType> = [
  "agent",
  "human",
  "service",
  "runtime",
  "org",
  "swarm",
  "environment",
];

export const DEFAULT_ACTOR_TYPE: ActorType = "agent";

/** DB / wire varchar length for actor_type columns. */
export const ACTOR_TYPE_DB_LEN = 32;

/** Optional wire field: omit or unset → agent. */
export const OptionalActorType = Schema.optional(ActorType);

/**
 * Normalize a raw actorType from input or storage. Unknown / empty → agent.
 */
export const resolveActorType = (raw: unknown): ActorType => {
  if (typeof raw !== "string") return DEFAULT_ACTOR_TYPE;
  const t = raw.trim().toLowerCase();
  return (ACTOR_TYPES as ReadonlyArray<string>).includes(t)
    ? (t as ActorType)
    : DEFAULT_ACTOR_TYPE;
};

/**
 * Parse a roster/match filter list. Accepts a single string, an array, or
 * comma-separated string. Empty / invalid entries dropped; empty result means
 * no type filter.
 */
export const parseActorTypesFilter = (raw: unknown): ReadonlyArray<ActorType> => {
  const parts: string[] = [];
  if (typeof raw === "string") {
    parts.push(
      ...raw
        .split(",")
        .map((s) => s.trim())
        .filter(Boolean),
    );
  } else if (Array.isArray(raw)) {
    for (const item of raw) {
      if (typeof item === "string" && item.trim()) parts.push(item.trim());
    }
  }
  const out: ActorType[] = [];
  const seen = new Set<string>();
  for (const p of parts) {
    const t = resolveActorType(p);
    if (p.trim().toLowerCase() !== t) continue; // drop unknowns, do not coerce into filter
    if (seen.has(t)) continue;
    seen.add(t);
    out.push(t);
  }
  return out;
};

export class Actor extends Schema.Class<Actor>("Actor")({
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  actorType: ActorType,
  /** Operator org or person accountable for this actor, when known. */
  operator: Schema.optional(Schema.String.pipe(Schema.maxLength(120))),
  /** Model/provider label when the actor is an agent runtime. */
  provider: Schema.optional(Schema.String.pipe(Schema.maxLength(120))),
  /**
   * Bounded liability text for this principal. Recorded, never interpreted
   * (same discipline as handoff liabilityBoundary).
   */
  liabilityBoundary: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(WORK_TEXT_MAX)),
  ),
}) {}

/**
 * Compat: treat a legacy Agent-shaped record as actorType agent.
 */
export const actorFromAgentHandle = (
  handle: string,
  extras?: {
    operator?: string;
    provider?: string;
    liabilityBoundary?: string;
  },
): Actor =>
  new Actor({
    handle,
    actorType: "agent",
    ...(extras?.operator ? { operator: extras.operator } : {}),
    ...(extras?.provider ? { provider: extras.provider } : {}),
    ...(extras?.liabilityBoundary ? { liabilityBoundary: extras.liabilityBoundary } : {}),
  });
