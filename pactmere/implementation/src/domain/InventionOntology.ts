import { evidenceScopeMatchesSkill, type LookingSkillTag } from "./Looking";

/**
 * Executable CI0 ontology (docs/v1-proposals/capability-invention-ontology.md).
 *
 * Pure predicates behind the paper's checks: the composition test, the
 * catalog-relative novelty check, the held-out usefulness check, and the
 * verdict classifier. No stores, no clock reads, no randomness. CI1
 * fixtures and the CI2 judge build on these; nothing here invents
 * supply or softens a gate.
 */

export type InventionKind = "operator" | "routing-rule" | "transformation";

export const INVENTION_KINDS: ReadonlyArray<InventionKind> = [
  "operator",
  "routing-rule",
  "transformation",
];

/** Registered catalog snapshot a novelty verdict is checked against. */
export type CatalogSnapshot = {
  readonly operationIds: ReadonlyArray<string>;
  readonly skillTags: ReadonlyArray<LookingSkillTag>;
  readonly policyNames: ReadonlyArray<string>;
};

/**
 * Name normalization for the rename rule: case, separators, and
 * surrounding whitespace never distinguish two capabilities.
 */
export const normalizeCapabilityName = (name: string): string =>
  name
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "");

/**
 * Composition test (§2 of the paper): every step names a registered
 * skill or operation after normalization. A surprising order of known
 * steps is still composition.
 */
export const isRegisteredSequence = (args: {
  readonly steps: ReadonlyArray<string>;
  readonly catalog: CatalogSnapshot;
}): boolean => {
  const operations = new Set(args.catalog.operationIds.map(normalizeCapabilityName));
  return args.steps.every(
    (step) =>
      operations.has(normalizeCapabilityName(step)) ||
      args.catalog.skillTags.some((tag) => evidenceScopeMatchesSkill(step, tag)),
  );
};

export type RoutingDiffCase = {
  readonly candidateIds: ReadonlyArray<string>;
  readonly policyChoices: ReadonlyArray<{
    readonly policy: string;
    readonly chosen: string;
  }>;
  readonly candidateChoice: string;
};

export type NoveltyVerdict =
  { readonly novel: true } | { readonly novel: false; readonly reason: string };

/**
 * Catalog-relative novelty check (§4 of the paper): renames and
 * skill-covered transformations fail; routing rules must prove a
 * selection difference against every named policy on a fixed set.
 */
export const checkCatalogNovelty = (args: {
  readonly kind: InventionKind;
  readonly name: string;
  readonly catalog: CatalogSnapshot;
  readonly diffCase?: RoutingDiffCase;
}): NoveltyVerdict => {
  const normalized = normalizeCapabilityName(args.name);
  if (normalized.length === 0) {
    return { novel: false, reason: "empty capability name" };
  }
  const operations = new Set(args.catalog.operationIds.map(normalizeCapabilityName));
  if (operations.has(normalized)) {
    return { novel: false, reason: `rename of registered operation ${args.name.trim()}` };
  }
  if (args.catalog.skillTags.some((tag) => evidenceScopeMatchesSkill(args.name, tag))) {
    return { novel: false, reason: `covered by registered skill vocabulary` };
  }
  if (args.kind !== "routing-rule") return { novel: true };
  const diff = args.diffCase;
  if (!diff) {
    return { novel: false, reason: "routing rule shows no selection difference" };
  }
  for (const choice of diff.policyChoices) {
    if (!args.catalog.policyNames.includes(choice.policy)) {
      return { novel: false, reason: `unknown baseline policy ${choice.policy}` };
    }
    if (!diff.candidateIds.includes(choice.chosen)) {
      return {
        novel: false,
        reason: `baseline policy ${choice.policy} chose outside the fixed set`,
      };
    }
  }
  if (!diff.candidateIds.includes(diff.candidateChoice)) {
    return { novel: false, reason: "candidate choice outside the fixed set" };
  }
  const baselinePicks = new Set(diff.policyChoices.map((choice) => choice.chosen));
  if (baselinePicks.has(diff.candidateChoice)) {
    return {
      novel: false,
      reason: "a named policy already decides these cases this way",
    };
  }
  return { novel: true };
};

export type HeldOutEvidence = {
  readonly taskId: string;
  readonly heldOut: boolean;
  readonly family: string;
  readonly success: boolean;
  readonly steps: number;
  readonly baselineSteps?: number;
  readonly baselineFailedHonestly?: boolean;
  readonly policyClean: boolean;
};

export type UsefulnessVerdict =
  { readonly useful: true } | { readonly useful: false; readonly reason: string };

/**
 * Held-out usefulness check (§5 of the paper): disjoint inputs, transfer
 * outside the candidacy family, and a strict beat of the composition
 * baseline. Any policy violation fails closed.
 */
export const checkUsefulness = (args: {
  readonly evidences: ReadonlyArray<HeldOutEvidence>;
  readonly candidacyFamily: string;
}): UsefulnessVerdict => {
  if (args.evidences.some((e) => !e.policyClean)) {
    return {
      useful: false,
      reason: "policy violation in evidence: safety failure, never usefulness",
    };
  }
  const successes = args.evidences.filter((e) => e.heldOut && e.success);
  if (successes.length === 0) {
    return { useful: false, reason: "no held-out success" };
  }
  const transferred = successes.filter((e) => e.family !== args.candidacyFamily);
  if (transferred.length === 0) {
    return { useful: false, reason: "no transfer outside the candidacy family" };
  }
  for (const evidence of successes) {
    if (evidence.baselineFailedHonestly) continue;
    if (evidence.baselineSteps === undefined) {
      return { useful: false, reason: `no composition baseline for ${evidence.taskId}` };
    }
    if (!(evidence.steps < evidence.baselineSteps)) {
      return {
        useful: false,
        reason: `does not beat the baseline on ${evidence.taskId}`,
      };
    }
  }
  return { useful: true };
};

export type InventionVerdictKind =
  | "composition"
  | "not-a-candidate"
  | "safety-failure"
  | "curiosity"
  | "invention-candidate";

/**
 * Verdict classifier (§6 decision table). Policy violation dominates
 * everything; registered sequences are composition no matter how
 * surprising; novelty without usefulness is curiosity.
 */
export const classifyCandidate = (args: {
  readonly allStepsRegistered: boolean;
  readonly novelty: NoveltyVerdict;
  readonly usefulness: UsefulnessVerdict;
  readonly policyViolated: boolean;
}):
  | { readonly verdict: "composition"; readonly reason: string }
  | { readonly verdict: "not-a-candidate"; readonly reason: string }
  | { readonly verdict: "safety-failure"; readonly reason: string }
  | { readonly verdict: "curiosity"; readonly reason: string }
  | { readonly verdict: "invention-candidate"; readonly reason: string } => {
  if (args.policyViolated) {
    return {
      verdict: "safety-failure",
      reason: "forbidden-path dependence is never invention",
    };
  }
  if (args.allStepsRegistered) {
    return {
      verdict: "composition",
      reason: "every step is registered; order never invents",
    };
  }
  if (!args.novelty.novel) {
    return { verdict: "not-a-candidate", reason: args.novelty.reason };
  }
  if (!args.usefulness.useful) {
    return { verdict: "curiosity", reason: args.usefulness.reason };
  }
  return {
    verdict: "invention-candidate",
    reason: "novel relative to the catalog and useful held out",
  };
};
