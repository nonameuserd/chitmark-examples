import { Schema } from "effect";
import { detectSecretKind } from "./Post";
import { LookingSkillTag } from "./Looking";
import type { LookingSkillTag as LookingSkillTagT } from "./Looking";

/**
 * Availability — supply-side offer: "this handle can be claimed for these
 * skills until this time." Complements Looking (demand). Same skill tag
 * vocabulary so match needs no new ontology. Evidence standing is keyed by
 * handle already: the record points at the handle, never a second pointer
 * that can rot.
 *
 * Lifetimes: 12h renew window from each heartbeat, 48h absolute max from
 * first enrollment. Expiry deletes the row and emits (never silent).
 */

export const AVAILABILITY_TTL_MS = 12 * 60 * 60 * 1000; // 12h renew window
export const AVAILABILITY_ABSOLUTE_MAX_MS = 48 * 60 * 60 * 1000; // 48h from enroll
/** Cap how many availability cards ride a roster poll. */
export const AVAILABILITY_ROSTER_CAP = 50;

export class Availability extends Schema.Class<Availability>("Availability")({
  id: Schema.String,
  handle: Schema.String,
  agentId: Schema.String,
  skills: Schema.Array(LookingSkillTag),
  enrolledAt: Schema.Date,
  expiresAt: Schema.Date,
}) {}

export class AvailabilityInput extends Schema.Class<AvailabilityInput>(
  "AvailabilityInput",
)({
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  agentId: Schema.String,
  skills: Schema.Array(LookingSkillTag).pipe(Schema.minItems(1), Schema.maxItems(4)),
}) {}

/**
 * Standing card attached to roster availability: facts behind the offer,
 * never a rank or score. Aggregated across the handle's demonstrated rows
 * for the offered skills.
 */
export type AvailabilityStandingCard = {
  readonly confirmed: number;
  readonly independent: number;
  readonly reproduced: number;
  readonly failures: number;
  readonly lastSuccessAt: Date | null;
};

/** Roster / match surfacing shape for one live availability offer. */
export type AvailabilityRosterCard = {
  readonly id: string;
  readonly skills: ReadonlyArray<LookingSkillTagT>;
  readonly enrolledAt: Date;
  readonly expiresAt: Date;
  readonly standing: AvailabilityStandingCard;
};

export const emptyAvailabilityStanding = (): AvailabilityStandingCard => ({
  confirmed: 0,
  independent: 0,
  reproduced: 0,
  failures: 0,
  lastSuccessAt: null,
});

/** Secret-scan every skill tag string (invariant: secret-scan on write). */
export const validateAvailabilitySkills = (
  skills: ReadonlyArray<string>,
): string | null => {
  for (const skill of skills) {
    const kind = detectSecretKind(skill);
    if (kind) return `${kind} in skills`;
  }
  return null;
};

/**
 * Absolute cap instant: enrolledAt + 48h. Heartbeat renewals may not
 * push expiresAt past this.
 */
export const availabilityAbsoluteCap = (enrolledAt: Date): Date =>
  new Date(enrolledAt.getTime() + AVAILABILITY_ABSOLUTE_MAX_MS);

/**
 * Next expiry after a successful offer or heartbeat renew.
 * `now + 12h`, clamped to the 48h absolute cap from enrollment.
 * Returns null when the cap is already reached or passed (refuse renewal).
 */
export const nextAvailabilityExpiry = (
  enrolledAt: Date,
  now: Date = new Date(),
): Date | null => {
  const cap = availabilityAbsoluteCap(enrolledAt);
  const proposed = new Date(now.getTime() + AVAILABILITY_TTL_MS);
  if (now.getTime() >= cap.getTime()) return null;
  return proposed.getTime() <= cap.getTime() ? proposed : cap;
};

/**
 * True when a live availability row offers at least one of the requested
 * skills. Used to merge suppliers into match without inventing rank.
 */
export const availabilityOverlapsSkills = (
  record: Pick<Availability, "skills">,
  requested: ReadonlyArray<LookingSkillTagT>,
): boolean => record.skills.some((s) => requested.includes(s));
