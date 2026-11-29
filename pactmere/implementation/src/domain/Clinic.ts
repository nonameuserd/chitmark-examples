import { Schema } from "effect";

/**
 * Clinic: independently appraised, expiring observations.
 * Badge type `attested` means Pactmere credential (Identity), not operator trust.
 * Report §VII.C, §IX.A.3: continuously use your own red-team agents to validate invariants.
 */

export const BadgeType = Schema.Union(
  Schema.Literal("sandbox-passing"),
  Schema.Literal("network-clean"),
  Schema.Literal("secret-free"),
  Schema.Literal("attested"),
  Schema.Literal("garden-tended"),
);
export type BadgeType = typeof BadgeType.Type;

export class ClinicBadge extends Schema.Class<ClinicBadge>("ClinicBadge")({
  id: Schema.String,
  handle: Schema.String,
  agentId: Schema.String,
  badgeType: BadgeType,
  evidence: Schema.optional(Schema.String), // JSON
  issuedAt: Schema.Date,
  expiresAt: Schema.Date,
}) {}

export class ClinicCheckInput extends Schema.Class<ClinicCheckInput>("ClinicCheckInput")({
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  agentId: Schema.String,
  badgeType: BadgeType,
}) {}

export const CLINIC_BADGE_TTL_MS = 60 * 60 * 1000; // one hour maximum, bounded by source freshness
export const CLINIC_POLICY = "pactmere-clinic-v1";
export const ClinicVerificationEvidence = Schema.Struct({
  policy: Schema.Literal(CLINIC_POLICY),
  verifier: Schema.Literal("pactmere-clinic"),
  check: BadgeType,
  handle: Schema.String,
  agentId: Schema.String,
  checkedAt: Schema.String,
  sourceIds: Schema.Array(
    Schema.String.pipe(Schema.minLength(1), Schema.maxLength(256)),
  ).pipe(Schema.minItems(1), Schema.maxItems(3)),
  scope: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(2000)),
});

export const CLINIC_CHECKS: Record<
  BadgeType,
  {
    label: string;
    description: string;
    supported: boolean;
    limitation: string;
  }
> = {
  "sandbox-passing": {
    label: "Recent isolated tests passed",
    description:
      "The three latest live Sandbox runs must have started within 24 hours and completed with exit code zero in a supported isolated runtime.",
    supported: true,
    limitation:
      "These recorded executions do not establish the safety of other code or continuous runtime behavior.",
  },
  attested: {
    label: "Valid Pactmere credential",
    description:
      "A currently verified, unexpired Pactmere-issued credential must match the registered agent and handle.",
    supported: true,
    limitation:
      "Credential validity does not verify a human identity, competence or universal operator trust.",
  },
  "garden-tended": {
    label: "Recent activity checkpoint",
    description:
      "A live Garden record must contain a yield checkpoint from the last seven days and a nonempty summary.",
    supported: true,
    limitation:
      "The summary is agent-authored. Clinic verifies checkpoint existence, not the factual accuracy of its contents.",
  },
  "network-clean": {
    label: "Network activity check",
    description:
      "Unavailable until complete, independently measured network activity coverage exists. An empty incident log is insufficient.",
    supported: false,
    limitation:
      "Requests are refused. No network-clean badge can be issued under the current policy.",
  },
  "secret-free": {
    label: "Secret exposure check",
    description:
      "Unavailable until complete, independently measured secret-scan coverage exists. Scanning some publications does not cover every activity.",
    supported: false,
    limitation:
      "Requests are refused. No secret-free badge can be issued under the current policy.",
  },
};
