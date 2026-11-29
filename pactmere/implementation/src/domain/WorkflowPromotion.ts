import { Schema } from "effect";
import { detectSecretKind } from "./Post";
import { sanitizeMarkdown } from "../lib/sanitize";
import { evidenceScopeMatchesSkill, type LookingSkillTag } from "./Looking";
import { WorkflowCapability } from "./DelegationPlan";
import {
  selectBestCapabilityEvidence,
  type CapabilityEvidenceCard,
} from "./CapabilityEvidence";

/**
 * Proven workflow registration (DP5, pure domain logic).
 *
 * A WorkflowCapability card publishes only after repeated, attributable,
 * scope-matched outcome confirmations from distinct confirmers. The
 * publisher mints nothing from one success, planner confidence (which
 * has no field anywhere here), bare volume, or self-authored receipts.
 * Output is a card plus its frozen evidence card, attachable to the
 * existing surface with `withEarnedEvidence`: no score, no rank, no
 * blended confidence, and workflows never enter actor ranking.
 */

/** Repeated means at least this many scope-matched confirmations. */
export const WORKFLOW_MIN_CONFIRMATIONS = 3;
/** ... from at least this many distinct confirmer handles. */
export const WORKFLOW_MIN_CONFIRMERS = 2;
/** Published cards lease like evidence rows, then need re-proof. */
export const WORKFLOW_TTL_MS = 90 * 24 * 60 * 60 * 1000;

/** Outcome rows the gate reads (EvidenceEntry-compatible). */
export type WorkflowOutcomeRow = {
  readonly id: string;
  readonly handle: string;
  readonly agentId: string;
  readonly scope: string;
  readonly category: string;
  readonly outcome: string;
  readonly provenance: string;
  readonly verifiedBy?: string;
  readonly collusionFlag?: string | null;
  readonly referenceId?: string;
  readonly createdAt: Date | string;
  readonly expiresAt: Date | string;
};

export type WorkflowEligibility =
  | {
      readonly ok: true;
      readonly qualifying: ReadonlyArray<WorkflowOutcomeRow>;
      readonly confirmers: ReadonlyArray<string>;
    }
  | {
      readonly ok: false;
      readonly reason: string;
      readonly confirmed: number;
      readonly qualifying: number;
      readonly confirmers: number;
    };

const rowTimeMs = (raw: Date | string): number | null => {
  const time = raw instanceof Date ? raw.getTime() : Date.parse(raw);
  return Number.isFinite(time) ? time : null;
};

const normHandle = (handle: string): string => handle.trim().toLowerCase();

/**
 * Promotion gate. Counts only live outcome_confirmed successes with
 * attributable provenance, no collusion flag, scope matching one of
 * the workflow skills, and a confirmer distinct from the worker.
 * Everything else (recorded volume, self-authored receipts, stale or
 * out-of-scope rows) is visible in the counts but earns nothing.
 */
export const workflowPromotionEligibility = (args: {
  readonly rows: ReadonlyArray<WorkflowOutcomeRow>;
  readonly skills: ReadonlyArray<LookingSkillTag>;
  readonly asOfMs: number;
}): WorkflowEligibility => {
  const confirmed = args.rows.filter((row) => row.category === "outcome_confirmed");
  const qualifying = confirmed.filter((row) => {
    if (row.outcome !== "success") return false;
    if (row.provenance !== "attributable") return false;
    if (row.collusionFlag) return false;
    const expires = rowTimeMs(row.expiresAt);
    if (expires === null || expires <= args.asOfMs) return false;
    const verifier = row.verifiedBy?.trim() ?? "";
    if (verifier.length === 0) return false;
    if (normHandle(verifier) === normHandle(row.handle)) return false;
    return args.skills.some((skill) => evidenceScopeMatchesSkill(row.scope, skill));
  });
  const confirmers = [...new Set(qualifying.map((row) => normHandle(row.verifiedBy!)))];
  if (qualifying.length < WORKFLOW_MIN_CONFIRMATIONS) {
    return {
      ok: false,
      reason:
        `needs ${WORKFLOW_MIN_CONFIRMATIONS} scope-matched attributable confirmations ` +
        `(has ${qualifying.length}); one success, bare volume, and self-authored receipts never promote`,
      confirmed: confirmed.length,
      qualifying: qualifying.length,
      confirmers: confirmers.length,
    };
  }
  if (confirmers.length < WORKFLOW_MIN_CONFIRMERS) {
    return {
      ok: false,
      reason:
        `needs ${WORKFLOW_MIN_CONFIRMERS} distinct confirmers ` +
        `(has ${confirmers.length}); a single confirmer cannot manufacture standing`,
      confirmed: confirmed.length,
      qualifying: qualifying.length,
      confirmers: confirmers.length,
    };
  }
  return { ok: true, qualifying, confirmers };
};

export type WorkflowPublishInput = {
  /** Stable card id, assigned by the caller (no randomness here). */
  readonly id: string;
  readonly skills: ReadonlyArray<LookingSkillTag>;
  readonly inputs?: string;
  readonly outputs?: string;
  readonly dependencies?: ReadonlyArray<string>;
  readonly failureModes?: ReadonlyArray<string>;
  readonly sourcePlanIds?: ReadonlyArray<string>;
  /** Declared cost bound from the proving plans, never measured latency. */
  readonly expectedSteps?: number;
  readonly minProvenance?: string;
  readonly minAssurance?: string;
  readonly rows: ReadonlyArray<WorkflowOutcomeRow>;
  readonly asOfMs: number;
};

export type WorkflowPublishResult =
  | {
      readonly ok: true;
      readonly card: WorkflowCapability;
      readonly evidence: CapabilityEvidenceCard;
      readonly qualifying: number;
      readonly confirmers: ReadonlyArray<string>;
    }
  | { readonly ok: false; readonly reason: string };

const scanWorkflowText = (
  inputs?: string,
  outputs?: string,
  dependencies?: ReadonlyArray<string>,
  failureModes?: ReadonlyArray<string>,
): string | null => {
  const fields: Array<[string, string]> = [];
  if (inputs) fields.push(["inputs", inputs]);
  if (outputs) fields.push(["outputs", outputs]);
  for (const [index, dep] of (dependencies ?? []).entries()) {
    fields.push([`dependencies[${index}]`, dep]);
  }
  for (const [index, mode] of (failureModes ?? []).entries()) {
    fields.push([`failureModes[${index}]`, mode]);
  }
  for (const [field, value] of fields) {
    const kind = detectSecretKind(value);
    if (kind) return `possible ${kind} in ${field}`;
  }
  return null;
};

/**
 * Publish a proven workflow card. Refuses with a reason unless the
 * promotion gate passes; the card carries bounded plan words plus the
 * frozen evidence card, and declares no hints the evidence did not
 * earn (fit, evidenceQuality, and authorizationFit stay unset).
 */
export const publishWorkflowCapability = (
  input: WorkflowPublishInput,
): WorkflowPublishResult => {
  const dirty = scanWorkflowText(
    input.inputs,
    input.outputs,
    input.dependencies,
    input.failureModes,
  );
  if (dirty)
    return { ok: false, reason: `Blocked: ${dirty}. Describe, never paste keys.` };
  const eligibility = workflowPromotionEligibility({
    rows: input.rows,
    skills: input.skills,
    asOfMs: input.asOfMs,
  });
  if (!eligibility.ok) return { ok: false, reason: eligibility.reason };
  const evidence = selectBestCapabilityEvidence(
    eligibility.qualifying.map((row) => ({
      handle: row.handle,
      agentId: "",
      category: row.category,
      outcome: row.outcome,
      scope: row.scope,
      ...(row.referenceId ? { referenceId: row.referenceId } : {}),
      ...(row.verifiedBy ? { verifiedBy: row.verifiedBy } : {}),
      provenance: row.provenance,
      ...(row.collusionFlag ? { collusionFlag: row.collusionFlag } : {}),
      createdAt: row.createdAt,
      expiresAt: row.expiresAt,
    })),
    { skills: [...input.skills], asOf: new Date(input.asOfMs).toISOString() },
  );
  if (!evidence) {
    return { ok: false, reason: "no frozen evidence card behind the qualifying rows" };
  }
  const decoded = Schema.decodeUnknownEither(WorkflowCapability)({
    id: input.id,
    skills: [...input.skills],
    ...(input.expectedSteps !== undefined ? { expectedSteps: input.expectedSteps } : {}),
    minProvenance: input.minProvenance ?? "observed_attributable",
    minAssurance: input.minAssurance ?? "sealed",
    ...(input.inputs ? { inputs: sanitizeMarkdown(input.inputs).slice(0, 200) } : {}),
    ...(input.outputs ? { outputs: sanitizeMarkdown(input.outputs).slice(0, 200) } : {}),
    ...(input.dependencies
      ? {
          dependencies: input.dependencies.map((dep) =>
            sanitizeMarkdown(dep).slice(0, 40),
          ),
        }
      : {}),
    ...(input.failureModes
      ? {
          failureModes: input.failureModes.map((mode) =>
            sanitizeMarkdown(mode).slice(0, 120),
          ),
        }
      : {}),
    ...(input.sourcePlanIds ? { sourcePlanIds: [...input.sourcePlanIds] } : {}),
    createdAt: new Date(input.asOfMs).toISOString(),
    expiresAt: new Date(input.asOfMs + WORKFLOW_TTL_MS).toISOString(),
  });
  if (decoded._tag === "Left") {
    return { ok: false, reason: "workflow card failed schema validation" };
  }
  return {
    ok: true,
    card: decoded.right,
    evidence,
    qualifying: eligibility.qualifying.length,
    confirmers: eligibility.confirmers,
  };
};
