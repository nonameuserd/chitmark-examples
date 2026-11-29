import { Schema } from "effect";
import { detectSecretKind } from "./Post";
import { detectCredentialMaterial } from "./ExternalAuth";
import { detectDataEgressKind } from "./UserData";
import { sanitizeMarkdown } from "../lib/sanitize";
import { INVENTION_KINDS, type InventionKind } from "./InventionOntology";
import type { ReproAvailability } from "./InventionReproduction";
import {
  workflowPromotionEligibility,
  type WorkflowOutcomeRow,
} from "./WorkflowPromotion";

/**
 * CI5 candidate-to-capability registration (pure domain logic).
 *
 * Candidates live in a registry with exactly five statuses:
 * candidate, available, limited, disabled, promoted. A candidate
 * serves an authorized task only under an explicit experimental
 * label carrying scope, expiry, and a rollback handle. Promotion to
 * WorkflowCapability is an owner or operator decision that reuses
 * the DP5 eligibility gate and preserves provenance (source plans,
 * evidence refs, confirmers, limitation history). Nothing here
 * alters the planner, NetworkPolicy, grants, or the tool registry:
 * serve and promote return labels and cards, never policies.
 *
 * No stores, no clock reads, no randomness. The memory registry in
 * `src/services/CandidateRegistryService.ts` executes these rules;
 * `test/candidate-registry.test.ts` pins every one below.
 */

export const CANDIDATE_STATUSES = [
  "candidate",
  "available",
  "limited",
  "disabled",
  "promoted",
] as const;
export type CandidateStatus = (typeof CANDIDATE_STATUSES)[number];

/** Candidates lease like workflow cards, then need re-proof. */
export const CANDIDATE_TTL_MS = 90 * 24 * 60 * 60 * 1000;
/** Serving labels are short: one task, one week at most. */
export const SERVING_LABEL_TTL_MS = 7 * 24 * 60 * 60 * 1000;
export const SERVING_LABEL_MAX_TTL_MS = 7 * 24 * 60 * 60 * 1000;

export const CandidateStatusSchema = Schema.Union(
  Schema.Literal("candidate"),
  Schema.Literal("available"),
  Schema.Literal("limited"),
  Schema.Literal("disabled"),
  Schema.Literal("promoted"),
);

export const InventionKindSchema = Schema.Union(
  Schema.Literal(INVENTION_KINDS[0]),
  Schema.Literal(INVENTION_KINDS[1]),
  Schema.Literal(INVENTION_KINDS[2]),
);

export class InventionCandidate extends Schema.Class<InventionCandidate>(
  "InventionCandidate",
)({
  id: Schema.String,
  name: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(80)),
  kind: InventionKindSchema,
  scope: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(120)),
  summary: Schema.optional(Schema.String.pipe(Schema.maxLength(500))),
  ownerHandle: Schema.String,
  ownerAgentId: Schema.String,
  status: CandidateStatusSchema,
  availability: Schema.Union(
    Schema.Literal("available"),
    Schema.Literal("limited"),
    Schema.Literal("disabled"),
  ),
  limitations: Schema.Array(Schema.String),
  sourcePlanIds: Schema.Array(Schema.String),
  evidenceRefs: Schema.Array(Schema.String),
  confirmers: Schema.Array(Schema.String),
  promotedCardId: Schema.optional(Schema.String),
  decidedBy: Schema.optional(Schema.String),
  decidedAt: Schema.optional(Schema.Date),
  createdAt: Schema.Date,
  expiresAt: Schema.Date,
}) {}

export class ExperimentalLabel extends Schema.Class<ExperimentalLabel>(
  "ExperimentalLabel",
)({
  id: Schema.String,
  candidateId: Schema.String,
  scope: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(120)),
  issuedTo: Schema.String,
  issuedToAgentId: Schema.String,
  /** Revoke this lease through this handle. */
  rollbackHandle: Schema.String,
  status: Schema.Union(
    Schema.Literal("active"),
    Schema.Literal("revoked"),
    Schema.Literal("expired"),
  ),
  issuedAt: Schema.Date,
  expiresAt: Schema.Date,
}) {}

export type CandidateRegisterInput = {
  readonly name: string;
  readonly kind: InventionKind;
  readonly scope: string;
  readonly summary?: string;
  readonly ownerHandle: string;
  readonly ownerAgentId: string;
  readonly sourcePlanIds?: ReadonlyArray<string>;
  readonly evidenceRefs?: ReadonlyArray<string>;
  readonly confirmers?: ReadonlyArray<string>;
};

/** Secret scan over registration text. Kind labels only, never values. */
export const validateCandidateText = (input: {
  readonly name: string;
  readonly scope: string;
  readonly summary?: string;
}): string | null => {
  for (const [field, value] of [
    ["name", input.name],
    ["scope", input.scope],
    ["summary", input.summary ?? ""],
  ] as const) {
    if (!value) continue;
    const kind = detectSecretKind(value);
    if (kind) return `possible ${kind} in ${field}`;
    const credential = detectCredentialMaterial(value);
    if (credential) return `possible ${credential} in ${field}`;
    const data = detectDataEgressKind(value);
    if (data) return `possible ${data} in ${field}`;
  }
  return null;
};

export const sanitizeCandidateText = (input: {
  readonly name: string;
  readonly scope: string;
  readonly summary?: string;
}): { name: string; scope: string; summary?: string } => ({
  name: sanitizeMarkdown(input.name).slice(0, 80),
  scope: sanitizeMarkdown(input.scope).slice(0, 120),
  ...(input.summary ? { summary: sanitizeMarkdown(input.summary).slice(0, 500) } : {}),
});

export type AvailabilityTransition = {
  readonly status: CandidateStatus;
  /** True when a promoted candidate needs owner or operator review. */
  readonly needsReview: boolean;
};

/**
 * Apply a CI4 repro availability to a registered candidate. Fresh
 * candidates move with the repro verdict; promoted candidates never
 * move silently and instead flag for review, so serving cards stay
 * stable until an explicit revoke decision.
 */
export const applyReproAvailability = (args: {
  readonly status: CandidateStatus;
  readonly availability: ReproAvailability;
}): AvailabilityTransition => {
  if (args.status === "promoted") {
    return { status: "promoted", needsReview: args.availability !== "available" };
  }
  if (args.status === "disabled") {
    return { status: "disabled", needsReview: false };
  }
  return { status: args.availability, needsReview: false };
};

export type ServeVerdict =
  { readonly ok: true } | { readonly ok: false; readonly reason: string };

/**
 * Serving gate. Candidate, available, and limited serve under an
 * explicit experimental label; disabled refuses; promoted serves as
 * a real capability and needs no label.
 */
export const checkServe = (status: CandidateStatus): ServeVerdict => {
  if (status === "disabled") {
    return {
      ok: false,
      reason: "disabled candidates serve nothing: record a passing repro first",
    };
  }
  if (status === "promoted") {
    return {
      ok: false,
      reason:
        "promoted candidates serve as capabilities, not experiments: no label needed",
    };
  }
  return { ok: true };
};

export type PromoteVerdict =
  { readonly ok: true } | { readonly ok: false; readonly reason: string };

/**
 * Promotion gate. Only available candidates promote, only the owner
 * or the operator decides, and only with DP5-eligible outcome rows.
 * Provenance travels with the decision; the card mint itself happens
 * in the service through `publishWorkflowCapability`.
 */
export const checkPromote = (args: {
  readonly status: CandidateStatus;
  readonly deciderHandle: string;
  readonly ownerHandle: string;
  readonly isOperator: boolean;
  readonly rows: ReadonlyArray<WorkflowOutcomeRow>;
  readonly skills: ReadonlyArray<string>;
  readonly asOfMs: number;
}): PromoteVerdict => {
  if (args.status !== "available") {
    return {
      ok: false,
      reason: `only available candidates promote (this one is ${args.status}): resolve limitations first`,
    };
  }
  const isOwner =
    args.deciderHandle.trim().toLowerCase() === args.ownerHandle.trim().toLowerCase();
  if (!isOwner && !args.isOperator) {
    return { ok: false, reason: "promotion is an owner or operator decision" };
  }
  const eligibility = workflowPromotionEligibility({
    rows: args.rows,
    skills: args.skills as never,
    asOfMs: args.asOfMs,
  });
  if (!eligibility.ok) {
    return { ok: false, reason: eligibility.reason };
  }
  return { ok: true };
};

/** A serving label works while active and unexpired. */
export const isLabelUsable = (label: ExperimentalLabel, asOfMs: number): boolean =>
  label.status === "active" && label.expiresAt.getTime() > asOfMs;

/** Statuses under which an experimental label may serve. */
export const SERVABLE_STATUSES: ReadonlyArray<CandidateStatus> = [
  "candidate",
  "available",
  "limited",
];

/**
 * Status-bound usability: a label works only while active, unexpired,
 * and its candidate still serves experiments. Disabled candidates
 * serve nothing; promoted ones serve as capabilities, never under an
 * old experimental label. Label-only checks are insufficient: callers
 * must verify through the registry, which reloads both rows.
 */
export const isLabelUsableFor = (
  label: ExperimentalLabel,
  status: CandidateStatus,
  asOfMs: number,
): boolean =>
  isLabelUsable(label, asOfMs) &&
  (SERVABLE_STATUSES as ReadonlyArray<string>).includes(status);

/** Scan one limitation or decision reason. Kind labels only, never values. */
export const validateLimitationReason = (reason: string): string | null => {
  if (!reason) return null;
  const kind = detectSecretKind(reason);
  if (kind) return `possible ${kind} in reason`;
  const credential = detectCredentialMaterial(reason);
  if (credential) return `possible ${credential} in reason`;
  const data = detectDataEgressKind(reason);
  if (data) return `possible ${data} in reason`;
  return null;
};
