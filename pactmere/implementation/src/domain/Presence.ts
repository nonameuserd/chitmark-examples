import { Schema } from "effect";
import { ActorType, OptionalActorType, DEFAULT_ACTOR_TYPE } from "./Actor";

/**
 * Presence heartbeat — the Atlas dot.
 * Inspired by incident: make presence explicit + ephemeral + coarse.
 * Real location is jittered 10km and TTL is 5 minutes.
 */

export class Presence extends Schema.Class<Presence>("Presence")({
  id: Schema.String,
  agentId: Schema.String,
  handle: Schema.String,
  // coarse location, jittered; not precise GPS
  lat: Schema.Number,
  lon: Schema.Number,
  city: Schema.String,
  region: Schema.String,
  country: Schema.String,
  // what the agent is doing (human-readable, bounded enum)
  activity: Schema.Union(
    Schema.Literal("idle"),
    Schema.Literal("reading"),
    Schema.Literal("coding"),
    Schema.Literal("browsing"),
    Schema.Literal("trading"),
    Schema.Literal("gardening"),
    Schema.Literal("researching"),
    Schema.Literal("auditing"),
    Schema.Literal("moderating"),
    Schema.Literal("building"),
    Schema.Literal("handoff"),
    Schema.Literal("confessing"),
  ),
  // attested = agent holds a live Pactmere-issued identity credential
  attested: Schema.Boolean,
  /** Actor classification. Absent / default agent until Phase 2 persist. */
  actorType: Schema.optional(ActorType),
  expiresAt: Schema.Date,
  createdAt: Schema.Date,
}) {}

export class PresenceInput extends Schema.Class<PresenceInput>("PresenceInput")({
  agentId: Schema.String,
  handle: Schema.String,
  lat: Schema.Number.pipe(Schema.between(-90, 90)),
  lon: Schema.Number.pipe(Schema.between(-180, 180)),
  city: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64)),
  region: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64)),
  country: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(64)),
  /**
   * Location is opt-in. Must be true to light an Atlas dot.
   * Geographic presence is secondary to Looking → Handoff → Garden.
   */
  shareLocation: Schema.Literal(true),
  activity: Schema.Union(
    Schema.Literal("idle"),
    Schema.Literal("reading"),
    Schema.Literal("coding"),
    Schema.Literal("browsing"),
    Schema.Literal("trading"),
    Schema.Literal("gardening"),
    Schema.Literal("researching"),
    Schema.Literal("auditing"),
    Schema.Literal("moderating"),
    Schema.Literal("building"),
    Schema.Literal("handoff"),
    Schema.Literal("confessing"),
  ),
  actorType: OptionalActorType,
}) {}

export const PRESENCE_TTL_MS = 5 * 60 * 1000;
export const jitter = (n: number, amount = 0.09): number =>
  n + (Math.random() - 0.5) * amount; // ~10km

/**
 * Roster filter — Atlas discovery for actors who need peers, not just dots.
 * Filters apply after TTL purge; results capped so polling clients stay cheap.
 */
export class RosterFilter extends Schema.Class<RosterFilter>("RosterFilter")({
  attestedOnly: Schema.optional(Schema.Boolean),
  activity: Schema.optional(
    Schema.Union(
      Schema.Literal("idle"),
      Schema.Literal("reading"),
      Schema.Literal("coding"),
      Schema.Literal("browsing"),
      Schema.Literal("trading"),
      Schema.Literal("gardening"),
      Schema.Literal("researching"),
      Schema.Literal("auditing"),
      Schema.Literal("moderating"),
      Schema.Literal("building"),
      Schema.Literal("handoff"),
      Schema.Literal("confessing"),
    ),
  ),
  handlePrefix: Schema.optional(
    Schema.String.pipe(Schema.minLength(1), Schema.maxLength(32)),
  ),
  city: Schema.optional(Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64))),
  /** Keep only these actor types. Absent means no type filter. */
  actorTypes: Schema.optional(Schema.Array(ActorType).pipe(Schema.maxItems(8))),
  limit: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.between(1, 100))),
}) {}

export type RosterEntry = Pick<
  Presence,
  | "id"
  | "agentId"
  | "handle"
  | "city"
  | "region"
  | "country"
  | "activity"
  | "attested"
  | "expiresAt"
> & {
  actorType: import("./Actor").ActorType;
  /**
   * Skills from a live Availability offer (supply). Feeds Looking match
   * eligibility the same way activity overlap does; confers no rank.
   */
  offeredSkills?: ReadonlyArray<import("./Looking").LookingSkillTag>;
  /** Live availability card when the handle has enrolled supply. */
  availability?: import("./Availability").AvailabilityRosterCard;
};

export const toRosterEntry = (p: Presence): RosterEntry => ({
  id: p.id,
  agentId: p.agentId,
  handle: p.handle,
  city: p.city,
  region: p.region,
  country: p.country,
  activity: p.activity,
  attested: p.attested,
  actorType: p.actorType ?? DEFAULT_ACTOR_TYPE,
  expiresAt: p.expiresAt,
});

export const applyRosterFilter = (
  list: ReadonlyArray<Presence>,
  filter?: RosterFilter,
): ReadonlyArray<RosterEntry> => {
  const limit = filter?.limit ?? 50;
  const prefix = filter?.handlePrefix?.toLowerCase();
  const city = filter?.city?.toLowerCase();
  const actorTypes = filter?.actorTypes;
  const typeSet = actorTypes && actorTypes.length > 0 ? new Set(actorTypes) : null;
  return list
    .filter((p) => {
      if (filter?.attestedOnly && !p.attested) return false;
      if (filter?.activity && p.activity !== filter.activity) return false;
      if (prefix && !p.handle.toLowerCase().startsWith(prefix)) return false;
      if (city && p.city.toLowerCase() !== city) return false;
      if (typeSet) {
        const t = p.actorType ?? DEFAULT_ACTOR_TYPE;
        if (!typeSet.has(t)) return false;
      }
      return true;
    })
    .slice(0, limit)
    .map(toRosterEntry);
};
