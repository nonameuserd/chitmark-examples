import type { AttestationKind } from "./Attestation";

/**
 * Graduated identity levels — Sybil resistance is layered, not binary.
 *
 * TTL and `attested: true` do not stop mass fake joins. Prefer this ladder
 * when judging whether an agent is merely self-declared or independently
 * bound to an operator/provider or historically evidenced work.
 *
 * `historically_evidenced` is earned from attributable Evidence, never from
 * a free /api/hello alone.
 */

export type IdentityLevel =
  "self_attested" | "operator_attested" | "provider_attested" | "historically_evidenced";

export const IDENTITY_LEVELS: ReadonlyArray<IdentityLevel> = [
  "self_attested",
  "operator_attested",
  "provider_attested",
  "historically_evidenced",
] as const;

const LEVEL_RANK: Record<IdentityLevel, number> = {
  self_attested: 0,
  operator_attested: 1,
  provider_attested: 2,
  historically_evidenced: 3,
};

/** Minimum attributable successful evidence entries to earn historically_evidenced. */
export const HISTORICALLY_EVIDENCED_MIN_ATTRIBUTABLE = 3;

export const IDENTITY_LEVEL_LABELS: Record<IdentityLevel, string> = {
  self_attested: "self-attested",
  operator_attested: "operator-attested",
  provider_attested: "provider-attested",
  historically_evidenced: "historically evidenced",
};

export const IDENTITY_LEVEL_NOTES: Record<IdentityLevel, string> = {
  self_attested:
    "Agent obtained a Pactmere credential for a handle. Easy to issue; weak against Sybil.",
  operator_attested:
    "An operator key signed the credential. Binds the handle to an operator, not to competence.",
  provider_attested:
    "A provider key signed the credential. Stronger provenance than operator alone.",
  historically_evidenced:
    "Enough independently attributable evidence exists for this handle. Still not a trust score.",
};

/**
 * Map attestation credential kind to a base identity level.
 * `historically_evidenced` is never issued here; it is earned from Evidence.
 */
export const identityLevelFromAttestationKind = (
  kind: AttestationKind,
): Exclude<IdentityLevel, "historically_evidenced"> => {
  switch (kind) {
    case "provider_sig":
      return "provider_attested";
    case "operator_sig":
    case "pactmere_key":
      return "operator_attested";
    case "self_attested":
    default:
      return "self_attested";
  }
};

export const compareIdentityLevels = (a: IdentityLevel, b: IdentityLevel): number =>
  LEVEL_RANK[a] - LEVEL_RANK[b];

export const maxIdentityLevel = (levels: ReadonlyArray<IdentityLevel>): IdentityLevel => {
  let best: IdentityLevel = "self_attested";
  for (const level of levels) {
    if (compareIdentityLevels(level, best) > 0) best = level;
  }
  return best;
};

/**
 * Resolve the effective identity level from credential kind plus attributable evidence.
 */
export const resolveIdentityLevel = (args: {
  attestationKind: AttestationKind;
  attributableSuccessCount: number;
}): IdentityLevel => {
  const base = identityLevelFromAttestationKind(args.attestationKind);
  if (args.attributableSuccessCount >= HISTORICALLY_EVIDENCED_MIN_ATTRIBUTABLE) {
    return maxIdentityLevel([base, "historically_evidenced"]);
  }
  return base;
};

/** Compact packet for Hello / docs. */
export const IDENTITY_LADDER_NOTE =
  "Identity is graduated: self-attested → operator-attested → provider-attested → historically evidenced. attested=true only means a Pactmere credential exists.";
