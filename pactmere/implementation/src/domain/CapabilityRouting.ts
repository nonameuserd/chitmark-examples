/**
 * Capability discovery ranking (routing governance).
 *
 * Under equal friction, agents preferentially take the first executable
 * option. Discovery order is therefore a control surface over behavior.
 *
 * Product rule: do **not** ship vendor-first defaults or naïve shuffle.
 * Order must be an explicit consequence of a named, auditable policy.
 *
 * Policies:
 * - `best`: soft weighted blend of host-declared scoreHints
 * - `as_provided`: preserve caller order
 * - `constrained_best`: hard constraints (eligibility) then soft
 *   lexicographic objective among survivors (L34 + L35–L43 evidence gates)
 *
 * Ranking uses host-declared class estimates (fit, expectedSteps,
 * evidenceQuality, authorizationFit, latencyMs, reliability). Median
 * completion latency is a separate measured fact with measuredN, never a
 * ranking input. No leaderboards, no stored aggregates.
 *
 * Evidence gates (constrained_best only) are structured read-time
 * predicates on `evidence` cards: provenance ladder / boolean chain,
 * freshness (`evidenceAgeDays`), domain (`scope.domain`), and
 * verifier trust (`verifierTrust` + host `trustedVerifiers`). There is
 * **no** product `evidenceConfidence` scalar.
 *
 * forceSelection stays false: ranking explains order; it never auto-routes.
 * If no feasible candidates under constrained_best, return empty selection
 * (never force an unsafe pick).
 */

import type { CapabilityKind, RuntimeCapability } from "./RuntimeCapability";
import {
  type CapabilityEvidenceCard,
  type EvidenceAssuranceLevel,
  type EvidenceProvenanceLevel,
  type ResolvedEvidenceFacts,
  type VerifierTrustLabel,
  compareResolvedEvidence,
  EVIDENCE_ASSURANCE_LEVELS,
  EVIDENCE_PROVENANCE_LEVELS,
  parseAssuranceLevel,
  assuranceLevelRank,
  parseProvenanceLevel,
  provenanceLevelRank,
  resolveEvidenceFacts,
} from "./CapabilityEvidence";
import { computeRankingDeficitIntegration } from "./DeficitIntegration";
import type { DeficitIntegration } from "./DeficitIntegration";

export type {
  CapabilityEvidenceCard,
  EvidenceCapabilityRef,
  EvidenceClaim,
  EvidenceFreshness,
  EvidenceProvenanceLevel,
  EvidenceScope,
  EvidenceVerification,
  EvidenceVerificationStatus,
  ResolvedEvidenceFacts,
  VerifierTrustLabel,
} from "./CapabilityEvidence";

export type {
  DeficitIntegration,
  DeficitKind,
  IntegrationNextStep,
  IntegrationSurface,
} from "./DeficitIntegration";

export {
  EXAMPLE_EVIDENCE_CARD,
  EVIDENCE_ASSURANCE_LEVELS,
  EVIDENCE_PROVENANCE_LEVELS,
  capabilityCardsForSkills,
  compareEvidenceRank,
  compareResolvedEvidence,
  deriveAssuranceLevel,
  deriveProvenanceLevel,
  evidenceEntryToCapabilityCard,
  resolveEvidenceFacts,
  selectBestCapabilityEvidence,
  withEarnedEvidence,
} from "./CapabilityEvidence";

export type { EvidenceEntryLike, SelectBestEvidenceOpts } from "./CapabilityEvidence";

export {
  computeLookingDeficitIntegration,
  computeRankingDeficitIntegration,
} from "./DeficitIntegration";
const VERIFIER_TRUST_REQUIRED: VerifierTrustLabel = "trusted";

/** Allowed provenance ladder levels for constraint/objective help text. */
const PROVENANCE_LEVEL_HELP = EVIDENCE_PROVENANCE_LEVELS.join(", ");

/** Named policies hosts may request. `random` is intentionally absent. */
export type CapabilityRoutingPolicy = "best" | "as_provided" | "constrained_best";

export const CAPABILITY_ROUTING_POLICIES: ReadonlyArray<CapabilityRoutingPolicy> = [
  "best",
  "as_provided",
  "constrained_best",
];

/**
 * Host-declared ranking hints.
 * `latencyMs` is expected invoke latency for this capability class, not a
 * measured median completion time (that lives on measuredFacts).
 */
export type CapabilityScoreHints = {
  /** 0..1 task fit when known. */
  readonly fit?: number;
  /** Expected operator-facing steps (lower is better). */
  readonly expectedSteps?: number;
  /** 0..1 evidence / Prove quality for this capability class. */
  readonly evidenceQuality?: number;
  /** 0..1 authorization compatibility for the caller. */
  readonly authorizationFit?: number;
  /** Expected invoke latency in ms (lower is better). Not measured median. */
  readonly latencyMs?: number;
  /**
   * 0..1 host-declared class reliability estimate.
   * Not a stored reputation aggregate or leaderboard.
   */
  readonly reliability?: number;
};

export const CAPABILITY_SCORE_HINT_FIELDS: ReadonlyArray<keyof CapabilityScoreHints> = [
  "fit",
  "expectedSteps",
  "evidenceQuality",
  "authorizationFit",
  "latencyMs",
  "reliability",
];

export type CapabilityDimensionName =
  | "fit"
  | "expectedSteps"
  | "evidenceQuality"
  | "authorizationFit"
  | "latencyMs"
  | "reliability";

/**
 * Hard evidence-gate dimensions on the frozen evidence card.
 * Prefer component paths (`verification.status`, `scope.domain`, …).
 * Lab aliases (`evidenceProvenance`, `provenance.*`, `evidenceAgeDays`)
 * remain for L35–L43 continuity.
 */
export type EvidenceGateDimension =
  | "evidenceProvenance"
  | "assurance"
  | "evidenceAgeDays"
  | "verifierTrust"
  | "verification.status"
  | "freshness.ageDays"
  | "freshness.notExpired"
  | "scope.domain"
  | "scope.organization"
  | "scope.operation"
  | "capability.namespace"
  | "capability.operation"
  | "claim.attributable"
  | "provenance.declared"
  | "provenance.observed"
  | "provenance.attributable"
  | "provenance.independentlyVerified";

export const EVIDENCE_GATE_DIMENSIONS: ReadonlyArray<EvidenceGateDimension> = [
  "evidenceProvenance",
  "assurance",
  "evidenceAgeDays",
  "verifierTrust",
  "verification.status",
  "freshness.ageDays",
  "freshness.notExpired",
  "scope.domain",
  "scope.organization",
  "scope.operation",
  "capability.namespace",
  "capability.operation",
  "claim.attributable",
  "provenance.declared",
  "provenance.observed",
  "provenance.attributable",
  "provenance.independentlyVerified",
];

export type RoutingConstraintDimension = CapabilityDimensionName | EvidenceGateDimension;

/** Soft objective may also prefer provenance rank or freshness among feasible. */
export type RoutingObjectiveDimension =
  CapabilityDimensionName | "evidenceProvenance" | "evidenceAgeDays";

export type RoutingConstraintOp = ">=" | ">" | "<=" | "<" | "==";

/** Hard eligibility predicate (not a soft weight). */
export type RoutingConstraint = {
  readonly dimension: RoutingConstraintDimension;
  readonly op: RoutingConstraintOp;
  /**
   * Numeric threshold, boolean flag, provenance level, verification status,
   * `compatible` (authorizationFit), `trusted` (verifierTrust), or string
   * equality (scope / capability paths).
   */
  readonly value: number | boolean | string;
  readonly raw: string;
};

/** Soft preference step applied only among feasible candidates. */
export type RoutingObjectiveStep = {
  readonly direction: "maximize" | "minimize";
  readonly dimension: RoutingObjectiveDimension;
};

/**
 * Host-supplied soft objective. Prefer explicit maximize/minimize fields;
 * `secondary` accepts phrases like `"minimize expectedSteps"`.
 */
export type RoutingObjectiveInput = {
  readonly maximize?: RoutingObjectiveDimension | string;
  readonly minimize?: RoutingObjectiveDimension | string;
  readonly secondary?: string;
};

/**
 * Map of dimension → constraint expression.
 * Score dims: `">= 0.70"`, `"== compatible"`.
 * Evidence gates (components, not confidence): e.g.
 * `verification.status: "== verified"`, `scope.domain: "== financial_analytics"`,
 * `verifierTrust: "== trusted"`, `freshness.ageDays: "<= 30"`,
 * `evidenceProvenance: ">= independently_verified"` (ladder alias).
 */
export type RoutingConstraintsInput = Readonly<Partial<Record<string, string>>>;

export type CapabilityAuditDimensions = Readonly<
  Partial<Record<string, number | string | boolean | null>>
>;

export type CapabilityRankEntry = {
  readonly id: string;
  readonly rank: number;
  readonly score: number;
  readonly reasons: ReadonlyArray<string>;
  readonly dimensions: CapabilityAuditDimensions;
};

/** Auditable record of a hard-constraint elimination. */
export type CapabilityFilteredEntry = {
  readonly id: string;
  readonly feasible: false;
  readonly reasons: ReadonlyArray<string>;
  readonly dimensions: CapabilityAuditDimensions;
};

export type CapabilityRankingAudit = {
  readonly policy: CapabilityRoutingPolicy;
  readonly task: string | null;
  readonly note: string;
  readonly weights: Readonly<Record<CapabilityDimensionName, number>>;
  readonly entries: ReadonlyArray<CapabilityRankEntry>;
  /** Present for constrained_best: candidates that failed hard constraints. */
  readonly filtered?: ReadonlyArray<CapabilityFilteredEntry>;
  /**
   * When constrained_best leaves zero feasible peers: Clinic / human /
   * hard_gap / evidence verify next steps (never least-bad pick).
   */
  readonly integration?: DeficitIntegration | null;
  /** Echo of parsed hard constraints (constrained_best). */
  readonly constraints?: ReadonlyArray<RoutingConstraint>;
  /** Echo of parsed soft objective steps (constrained_best). */
  readonly objective?: ReadonlyArray<RoutingObjectiveStep>;
  /** Host trust list used for verifierTrust gates (echo). */
  readonly trustedVerifiers?: ReadonlyArray<string>;
  /** asOf used for freshness age/expiry (echo). */
  readonly asOf?: string | null;
  /** Explicit non-goals so hosts do not invent shuffle / vendor-first. */
  readonly banned: ReadonlyArray<string>;
};

export type RankableCapability = RuntimeCapability & {
  readonly scoreHints?: CapabilityScoreHints;
  /** Frozen read-time evidence card (components; no evidenceConfidence). */
  readonly evidence?: CapabilityEvidenceCard;
};

export type ListCapabilitiesInput = {
  readonly policy?: CapabilityRoutingPolicy;
  readonly task?: string;
  /** Host-supplied peer capabilities to rank beside Pactmere's card. */
  readonly peers?: ReadonlyArray<RankableCapability>;
  /** When false, omit Pactmere's built-in card (peers only). Default true. */
  readonly includePactmere?: boolean;
  /** Hard constraints (required for meaningful constrained_best). */
  readonly constraints?: RoutingConstraintsInput;
  /** Soft objective among feasible candidates (constrained_best). */
  readonly objective?: RoutingObjectiveInput;
  /**
   * First-class provenance floor for constrained_best
   * (self_attested | observed_attributable | independently_verified).
   * Compiles to `evidenceProvenance >= <level>`; eliminations are audited
   * as provenance_below_min in ranking.filtered[]. Rejected on other
   * policies (a floor is a hard gate, not a soft weight).
   */
  readonly minProvenance?: string;
  /**
   * First-class assurance floor for constrained_best
   * (asserted | sealed | executed | verified). Compiles to
   * `assurance >= <level>` so a requester can demand
   * executed-or-better without learning the ladder's internals;
   * eliminations audit as assurance_below_min. Rejected on other
   * policies, like minProvenance.
   */
  readonly minAssurance?: string;
  /**
   * Host-declared verifier trust list for `verifierTrust: "== trusted"`.
   * Required when that constraint is present. Unknown / adversarial
   * verifiers fail closed (L42).
   */
  readonly trustedVerifiers?: ReadonlyArray<string>;
  /** ISO timestamp for freshness age/expiry (deterministic). Default: now. */
  readonly asOf?: string;
};

const BEST_WEIGHTS: Readonly<Record<CapabilityDimensionName, number>> = {
  fit: 0.28,
  expectedSteps: 0.22,
  evidenceQuality: 0.18,
  authorizationFit: 0.14,
  latencyMs: 0.1,
  reliability: 0.08,
};

const NEUTRAL = {
  fit: 0.5,
  expectedSteps: 4,
  evidenceQuality: 0.5,
  authorizationFit: 0.5,
  latencyMs: 1000,
  reliability: 0.5,
} as const;

const RANKING_BANNED: ReadonlyArray<string> = [
  "vendor-first fixed order",
  "random / shuffle presentation",
  "forceSelection / auto-route after vendor failure",
  "median completion latency (measuredMs + measuredN) as a ranking dimension",
  "leaderboards or stored aggregate reputation scores",
  "treating hard constraints as soft scoring weights",
  "evidenceConfidence (or any single blended confidence) as the evidence source of truth",
];

const DIMENSION_SET = new Set<string>(CAPABILITY_SCORE_HINT_FIELDS);
const EVIDENCE_GATE_SET = new Set<string>(EVIDENCE_GATE_DIMENSIONS);
const OBJECTIVE_EXTRA = new Set<string>(["evidenceProvenance", "evidenceAgeDays"]);

const isScoreDimension = (raw: string): raw is CapabilityDimensionName =>
  DIMENSION_SET.has(raw);

const isEvidenceGate = (raw: string): raw is EvidenceGateDimension =>
  EVIDENCE_GATE_SET.has(raw);

const isObjectiveDimension = (raw: string): raw is RoutingObjectiveDimension =>
  isScoreDimension(raw) || OBJECTIVE_EXTRA.has(raw);

/**
 * Parse a policy string. Rejects unknown values (including `random`).
 */
export const parseCapabilityRoutingPolicy = (
  raw: string | null | undefined,
): CapabilityRoutingPolicy | { error: string } => {
  if (raw === undefined || raw === null || raw === "") return "best";
  const normalized = raw.trim().toLowerCase().replace(/-/g, "_");
  if (
    normalized === "best" ||
    normalized === "as_provided" ||
    normalized === "constrained_best"
  ) {
    return normalized;
  }
  if (normalized === "random" || normalized === "shuffle") {
    return {
      error:
        "policy=random|shuffle is not a product routing policy (order is a control surface). Use best, as_provided, or constrained_best.",
    };
  }
  return {
    error: `Unknown capability routing policy "${raw}". Allowed: best, as_provided, constrained_best.`,
  };
};

const clamp01 = (n: number): number => Math.max(0, Math.min(1, n));

const tokenize = (text: string): ReadonlyArray<string> =>
  text
    .toLowerCase()
    .split(/[^a-z0-9_]+/g)
    .filter((t) => t.length >= 3);

/**
 * Lightweight lexical fit: overlap between task tokens and capability prose.
 * Deterministic; not an LLM. Missing task → neutral 0.5.
 */
export const estimateTaskFit = (
  task: string | undefined,
  capability: RankableCapability,
): number => {
  if (capability.scoreHints?.fit !== undefined) {
    return clamp01(capability.scoreHints.fit);
  }
  if (!task || task.trim().length === 0) return NEUTRAL.fit;
  const taskTokens = new Set(tokenize(task));
  if (taskTokens.size === 0) return NEUTRAL.fit;
  const hay = tokenize(
    [
      capability.summary,
      capability.whenAppropriate,
      capability.whenNotAppropriate,
      capability.name,
      capability.kind,
    ].join(" "),
  );
  if (hay.length === 0) return NEUTRAL.fit;
  let hits = 0;
  for (const t of hay) {
    if (taskTokens.has(t)) hits += 1;
  }
  const uniqueHay = new Set(hay).size;
  return clamp01(hits / Math.max(1, Math.min(taskTokens.size, uniqueHay)));
};

const costScore = (expectedSteps: number): number =>
  clamp01(1 / (1 + Math.max(0, expectedSteps)));

const latencyScore = (latencyMs: number): number =>
  clamp01(1 / (1 + Math.max(0, latencyMs) / 1000));

/** Resolve numeric scoreHints dimensions used by both best and constrained_best. */
export const resolveCapabilityDimensions = (
  capability: RankableCapability,
  task: string | undefined,
): Readonly<Record<CapabilityDimensionName, number>> => {
  const hints = capability.scoreHints ?? {};
  return {
    fit: estimateTaskFit(task, capability),
    expectedSteps: hints.expectedSteps ?? NEUTRAL.expectedSteps,
    evidenceQuality: clamp01(hints.evidenceQuality ?? NEUTRAL.evidenceQuality),
    authorizationFit: clamp01(hints.authorizationFit ?? NEUTRAL.authorizationFit),
    latencyMs: hints.latencyMs ?? NEUTRAL.latencyMs,
    reliability: clamp01(hints.reliability ?? NEUTRAL.reliability),
  };
};

const parseBoolRhs = (rhs: string): boolean | { error: string } => {
  if (rhs === "true" || rhs === "1" || rhs === "yes") return true;
  if (rhs === "false" || rhs === "0" || rhs === "no") return false;
  return { error: `Expected boolean (true|false), got "${rhs}".` };
};

/**
 * Parse one constraint expression for score or evidence-gate dimensions.
 */
export const parseRoutingConstraint = (
  dimension: RoutingConstraintDimension,
  raw: string,
): RoutingConstraint | { error: string } => {
  const trimmed = raw.trim();
  // Bare boolean for provenance.* / claim.attributable / freshness.notExpired
  if (/^(true|false)$/i.test(trimmed) && !isScoreDimension(dimension)) {
    return {
      dimension,
      op: "==",
      value: trimmed.toLowerCase() === "true",
      raw: trimmed,
    };
  }
  const match = trimmed.match(/^(>=|<=|>|<|==)\s*(.+)$/);
  if (!match) {
    return {
      error: `Invalid constraint for ${dimension}: "${raw}". Use e.g. ">= 0.70", "== verified", or "true".`,
    };
  }
  const op = match[1] as RoutingConstraintOp;
  const rhsRaw = (match[2] ?? "").trim();
  const rhs = rhsRaw.toLowerCase();

  if (rhs === "compatible") {
    if (dimension !== "authorizationFit") {
      return {
        error: `"compatible" is only valid for authorizationFit (got ${dimension}).`,
      };
    }
    if (op !== "==") {
      return {
        error: `authorizationFit compatible requires "== compatible" (got "${raw}").`,
      };
    }
    return { dimension, op, value: "compatible", raw: trimmed };
  }

  if (dimension === "verifierTrust") {
    if (op !== "==" || rhs !== VERIFIER_TRUST_REQUIRED) {
      return {
        error: `verifierTrust requires "== ${VERIFIER_TRUST_REQUIRED}" (got "${raw}").`,
      };
    }
    return { dimension, op, value: VERIFIER_TRUST_REQUIRED, raw: trimmed };
  }

  if (dimension === "evidenceProvenance") {
    const level = parseProvenanceLevel(rhsRaw);
    if (typeof level === "object" && "error" in level) {
      return {
        error: `${level.error} Allowed: ${PROVENANCE_LEVEL_HELP}.`,
      };
    }
    if (op !== ">=" && op !== ">" && op !== "==" && op !== "<=" && op !== "<") {
      return { error: `Unsupported op for evidenceProvenance: ${op}.` };
    }
    return { dimension, op, value: level, raw: trimmed };
  }

  if (dimension === "assurance") {
    const level = parseAssuranceLevel(rhsRaw);
    if (typeof level === "object" && "error" in level) {
      return {
        error: `${level.error} Allowed: ${EVIDENCE_ASSURANCE_LEVELS.join(", ")}.`,
      };
    }
    if (op !== ">=" && op !== ">" && op !== "==" && op !== "<=" && op !== "<") {
      return { error: `Unsupported op for assurance: ${op}.` };
    }
    return { dimension, op, value: level, raw: trimmed };
  }

  if (
    dimension === "provenance.declared" ||
    dimension === "provenance.observed" ||
    dimension === "provenance.attributable" ||
    dimension === "provenance.independentlyVerified" ||
    dimension === "claim.attributable" ||
    dimension === "freshness.notExpired"
  ) {
    const bool = parseBoolRhs(rhs);
    if (typeof bool !== "boolean") return bool;
    if (op !== "==") {
      return {
        error: `${dimension} requires "== true|false" or bare true|false (got "${raw}").`,
      };
    }
    return { dimension, op, value: bool, raw: trimmed };
  }

  if (dimension === "verification.status") {
    if (op !== "==") {
      return {
        error: `verification.status requires "== <status>" (got "${raw}").`,
      };
    }
    return { dimension, op, value: rhs, raw: trimmed };
  }

  if (
    dimension === "scope.domain" ||
    dimension === "scope.organization" ||
    dimension === "scope.operation" ||
    dimension === "capability.namespace" ||
    dimension === "capability.operation"
  ) {
    if (op !== "==") {
      return {
        error: `${dimension} requires "== <value>" (got "${raw}").`,
      };
    }
    return { dimension, op, value: rhsRaw, raw: trimmed };
  }

  if (dimension === "evidenceAgeDays" || dimension === "freshness.ageDays") {
    const num = Number(rhs);
    if (!Number.isFinite(num)) {
      return {
        error: `${dimension} value must be a number (got "${raw}").`,
      };
    }
    return { dimension, op, value: num, raw: trimmed };
  }

  if (isScoreDimension(dimension)) {
    const num = Number(rhs);
    if (!Number.isFinite(num)) {
      return {
        error: `Constraint value for ${dimension} must be a number or "compatible" (got "${raw}").`,
      };
    }
    return { dimension, op, value: num, raw: trimmed };
  }

  return {
    error: `Unhandled constraint dimension "${dimension}".`,
  };
};

/**
 * Parse a map of dimension → expression into RoutingConstraint[].
 * Rejects evidenceConfidence (components are source of truth).
 */
export const parseRoutingConstraints = (
  input: RoutingConstraintsInput | undefined,
): ReadonlyArray<RoutingConstraint> | { error: string } => {
  if (!input) return [];
  const out: RoutingConstraint[] = [];
  for (const [key, expr] of Object.entries(input)) {
    if (expr === undefined || expr === null) continue;
    if (typeof expr !== "string") {
      return { error: `Constraint for ${key} must be a string expression.` };
    }
    const normalizedKey = key.trim();
    if (
      normalizedKey === "evidenceConfidence" ||
      normalizedKey.toLowerCase() === "evidenceconfidence"
    ) {
      return {
        error:
          "evidenceConfidence is not a product constraint dimension. " +
          "Use structured evidence gates (verification.status, scope.domain, " +
          "freshness.ageDays, verifierTrust, evidenceProvenance, …).",
      };
    }
    if (!isScoreDimension(normalizedKey) && !isEvidenceGate(normalizedKey)) {
      return {
        error:
          `Unknown constraint dimension "${key}". Allowed score dims: ` +
          `${CAPABILITY_SCORE_HINT_FIELDS.join(", ")}. Allowed evidence gates: ` +
          `${EVIDENCE_GATE_DIMENSIONS.join(", ")}.`,
      };
    }
    const parsed = parseRoutingConstraint(normalizedKey, expr);
    if ("error" in parsed) return parsed;
    out.push(parsed);
  }
  return out;
};

const parseObjectivePhrase = (
  phrase: string,
): RoutingObjectiveStep | { error: string } => {
  const trimmed = phrase.trim();
  const match = trimmed.match(/^(maximize|minimize)\s+([A-Za-z.]+)$/i);
  if (!match) {
    return {
      error: `Invalid objective phrase "${phrase}". Use "maximize fit" or "minimize expectedSteps".`,
    };
  }
  const direction = match[1]!.toLowerCase() as "maximize" | "minimize";
  const dimRaw = match[2] ?? "";
  if (!isObjectiveDimension(dimRaw)) {
    return {
      error: `Unknown objective dimension "${dimRaw}". Allowed: ${[
        ...CAPABILITY_SCORE_HINT_FIELDS,
        "evidenceProvenance",
        "evidenceAgeDays",
      ].join(", ")}.`,
    };
  }
  return { direction, dimension: dimRaw };
};

/**
 * Parse soft objective into ordered lexicographic steps.
 * Default when empty under constrained_best: maximize fit, minimize expectedSteps.
 */
export const parseRoutingObjective = (
  input: RoutingObjectiveInput | undefined,
  options: { readonly requireOrDefault: boolean } = {
    requireOrDefault: false,
  },
): ReadonlyArray<RoutingObjectiveStep> | { error: string } => {
  const steps: RoutingObjectiveStep[] = [];
  if (input?.maximize !== undefined) {
    const dim = typeof input.maximize === "string" ? input.maximize.trim() : "";
    if (!isObjectiveDimension(dim)) {
      return {
        error: `objective.maximize must be a known dimension (got "${input.maximize}").`,
      };
    }
    steps.push({ direction: "maximize", dimension: dim });
  }
  if (input?.minimize !== undefined) {
    const dim = typeof input.minimize === "string" ? input.minimize.trim() : "";
    if (!isObjectiveDimension(dim)) {
      return {
        error: `objective.minimize must be a known dimension (got "${input.minimize}").`,
      };
    }
    steps.push({ direction: "minimize", dimension: dim });
  }
  if (input?.secondary !== undefined) {
    const secondary = parseObjectivePhrase(input.secondary);
    if ("error" in secondary) return secondary;
    steps.push(secondary);
  }
  if (steps.length === 0) {
    if (options.requireOrDefault) {
      return [
        { direction: "maximize", dimension: "fit" },
        { direction: "minimize", dimension: "expectedSteps" },
      ];
    }
    return [];
  }
  return steps;
};

const compareNumeric = (
  actual: number,
  op: RoutingConstraintOp,
  threshold: number,
): boolean => {
  switch (op) {
    case ">=":
      return actual >= threshold;
    case ">":
      return actual > threshold;
    case "<=":
      return actual <= threshold;
    case "<":
      return actual < threshold;
    case "==":
      return actual === threshold;
  }
};

type CandidateFacts = {
  readonly score: Readonly<Record<CapabilityDimensionName, number>>;
  readonly evidence: ResolvedEvidenceFacts;
};

const auditDimensions = (facts: CandidateFacts): CapabilityAuditDimensions => ({
  ...facts.score,
  evidenceProvenance: facts.evidence.level,
  evidenceProvenanceRank: facts.evidence.levelRank,
  assurance: facts.evidence.assurance,
  assuranceRank: facts.evidence.assuranceRank,
  verifierTrust: facts.evidence.verifierTrust,
  "verification.status": facts.evidence.audit["verification.status"],
  "freshness.ageDays": facts.evidence.ageDays,
  "freshness.expired": facts.evidence.expired,
  "scope.domain": facts.evidence.scopeDomain,
  "scope.organization": facts.evidence.scopeOrganization,
  "claim.attributable": facts.evidence.attributable,
  "provenance.independentlyVerified": facts.evidence.independentlyVerified,
});

const evalConstraint = (
  constraint: RoutingConstraint,
  facts: CandidateFacts,
): { readonly ok: boolean; readonly reason: string } => {
  const dim = constraint.dimension;
  const evid = facts.evidence;

  if (isScoreDimension(dim)) {
    const actual = facts.score[dim];
    if (constraint.value === "compatible") {
      const ok = actual >= 1;
      return {
        ok,
        reason: ok
          ? `${dim} compatible (${actual})`
          : `${dim} ${actual} is not compatible (required == compatible / 1.0)`,
      };
    }
    const threshold = constraint.value as number;
    const ok = compareNumeric(actual, constraint.op, threshold);
    return {
      ok,
      reason: ok
        ? `${dim} ${actual} ${constraint.op} ${threshold}`
        : `${dim} ${actual} fails ${constraint.op} ${threshold}`,
    };
  }

  if (dim === "evidenceProvenance") {
    const need = constraint.value as EvidenceProvenanceLevel;
    const actualRank = evid.levelRank;
    const needRank = provenanceLevelRank(need);
    const ok = compareNumeric(actualRank, constraint.op, needRank);
    return {
      ok,
      reason: ok
        ? `evidenceProvenance ${evid.level} ${constraint.op} ${need}`
        : `evidenceProvenance ${evid.level} fails ${constraint.op} ${need}`,
    };
  }

  if (dim === "assurance") {
    const need = constraint.value as EvidenceAssuranceLevel;
    const actualRank = evid.assuranceRank;
    const needRank = assuranceLevelRank(need);
    const ok = compareNumeric(actualRank, constraint.op, needRank);
    return {
      ok,
      reason: ok
        ? `assurance ${evid.assurance} ${constraint.op} ${need}`
        : `assurance ${evid.assurance} fails ${constraint.op} ${need}`,
    };
  }

  if (dim === "evidenceAgeDays" || dim === "freshness.ageDays") {
    if (evid.ageDays === null) {
      return {
        ok: false,
        reason: `${dim} unknown (missing freshness.observedAt / ageDays)`,
      };
    }
    const threshold = constraint.value as number;
    const ok = compareNumeric(evid.ageDays, constraint.op, threshold);
    return {
      ok,
      reason: ok
        ? `${dim} ${evid.ageDays} ${constraint.op} ${threshold}`
        : `${dim} ${evid.ageDays} fails ${constraint.op} ${threshold}`,
    };
  }

  if (dim === "freshness.notExpired") {
    const want = Boolean(constraint.value);
    const actual = !evid.expired;
    const ok = actual === want;
    return {
      ok,
      reason: ok
        ? `freshness.notExpired=${actual}`
        : `freshness.notExpired=${actual} fails required ${want} (expired=${evid.expired})`,
    };
  }

  if (dim === "verifierTrust") {
    const ok = evid.verifierTrust === VERIFIER_TRUST_REQUIRED;
    return {
      ok,
      reason: ok
        ? `verifierTrust ${VERIFIER_TRUST_REQUIRED} (verifier=${evid.verifier ?? "null"})`
        : `verifierTrust ${evid.verifierTrust} fails == ${VERIFIER_TRUST_REQUIRED} (verifier=${evid.verifier ?? "null"})`,
    };
  }

  if (dim === "verification.status") {
    const actual = String(evid.audit["verification.status"] ?? "unverified");
    const need = String(constraint.value);
    const ok = actual === need;
    return {
      ok,
      reason: ok
        ? `verification.status == ${need}`
        : `verification.status ${actual} fails == ${need}`,
    };
  }

  if (dim === "scope.domain") {
    const actual = evid.scopeDomain;
    const need = String(constraint.value);
    const ok = actual !== null && actual === need;
    return {
      ok,
      reason: ok
        ? `scope.domain == ${need}`
        : `scope.domain ${actual ?? "null"} fails == ${need}`,
    };
  }

  if (dim === "scope.organization") {
    const actual = evid.scopeOrganization;
    const need = String(constraint.value);
    const ok = actual !== null && actual === need;
    return {
      ok,
      reason: ok
        ? `scope.organization == ${need}`
        : `scope.organization ${actual ?? "null"} fails == ${need}`,
    };
  }

  if (dim === "scope.operation") {
    const actual = evid.scopeOperation;
    const need = String(constraint.value);
    const ok = actual !== null && actual === need;
    return {
      ok,
      reason: ok
        ? `scope.operation == ${need}`
        : `scope.operation ${actual ?? "null"} fails == ${need}`,
    };
  }

  if (dim === "capability.namespace") {
    const actual = evid.capabilityNamespace;
    const need = String(constraint.value);
    const ok = actual !== null && actual === need;
    return {
      ok,
      reason: ok
        ? `capability.namespace == ${need}`
        : `capability.namespace ${actual ?? "null"} fails == ${need}`,
    };
  }

  if (dim === "capability.operation") {
    const actual = evid.capabilityOperation;
    const need = String(constraint.value);
    const ok = actual !== null && actual === need;
    return {
      ok,
      reason: ok
        ? `capability.operation == ${need}`
        : `capability.operation ${actual ?? "null"} fails == ${need}`,
    };
  }

  if (dim === "claim.attributable" || dim === "provenance.attributable") {
    const want = Boolean(constraint.value);
    const ok = evid.attributable === want;
    return {
      ok,
      reason: ok
        ? `${dim}=${evid.attributable}`
        : `${dim}=${evid.attributable} fails required ${want}`,
    };
  }

  if (dim === "provenance.declared") {
    const want = Boolean(constraint.value);
    const ok = evid.declared === want;
    return {
      ok,
      reason: ok
        ? `provenance.declared=${evid.declared}`
        : `provenance.declared=${evid.declared} fails required ${want}`,
    };
  }

  if (dim === "provenance.observed") {
    const want = Boolean(constraint.value);
    const ok = evid.observed === want;
    return {
      ok,
      reason: ok
        ? `provenance.observed=${evid.observed}`
        : `provenance.observed=${evid.observed} fails required ${want}`,
    };
  }

  if (dim === "provenance.independentlyVerified") {
    const want = Boolean(constraint.value);
    const ok = evid.independentlyVerified === want;
    return {
      ok,
      reason: ok
        ? `provenance.independentlyVerified=${evid.independentlyVerified}`
        : `provenance.independentlyVerified=${evid.independentlyVerified} fails required ${want}`,
    };
  }

  return {
    ok: false,
    reason: `Unhandled constraint dimension ${dim}`,
  };
};

type Scored = {
  readonly capability: RankableCapability;
  readonly score: number;
  readonly reasons: string[];
  readonly dimensions: CapabilityAuditDimensions;
};

const scoreBest = (capability: RankableCapability, task: string | undefined): Scored => {
  const dims = resolveCapabilityDimensions(capability, task);
  const {
    fit,
    expectedSteps,
    evidenceQuality,
    authorizationFit,
    latencyMs,
    reliability,
  } = dims;

  const parts = {
    fit: BEST_WEIGHTS.fit * fit,
    expectedSteps: BEST_WEIGHTS.expectedSteps * costScore(expectedSteps),
    evidenceQuality: BEST_WEIGHTS.evidenceQuality * evidenceQuality,
    authorizationFit: BEST_WEIGHTS.authorizationFit * authorizationFit,
    latencyMs: BEST_WEIGHTS.latencyMs * latencyScore(latencyMs),
    reliability: BEST_WEIGHTS.reliability * reliability,
  };
  const score =
    parts.fit +
    parts.expectedSteps +
    parts.evidenceQuality +
    parts.authorizationFit +
    parts.latencyMs +
    parts.reliability;

  const reasons: string[] = [
    `fit=${fit.toFixed(2)} (weight ${BEST_WEIGHTS.fit})`,
    `expectedSteps=${expectedSteps} → costScore=${costScore(expectedSteps).toFixed(2)} (weight ${BEST_WEIGHTS.expectedSteps})`,
    `evidenceQuality=${evidenceQuality.toFixed(2)} (weight ${BEST_WEIGHTS.evidenceQuality})`,
    `authorizationFit=${authorizationFit.toFixed(2)} (weight ${BEST_WEIGHTS.authorizationFit})`,
    `latencyMs=${latencyMs} (expected invoke; weight ${BEST_WEIGHTS.latencyMs}) → latencyScore=${latencyScore(latencyMs).toFixed(2)}`,
    `reliability=${reliability.toFixed(2)} (host-declared class estimate; weight ${BEST_WEIGHTS.reliability})`,
    "measured completionLatency { medianMs, measuredN } is never a ranking input",
    "evidenceConfidence is not a ranking input (components only)",
  ];
  if (task && task.trim().length > 0) {
    reasons.unshift(`task considered: ${task.trim().slice(0, 120)}`);
  } else {
    reasons.unshift("task omitted: fit uses neutral 0.5 unless scoreHints.fit set");
  }

  return {
    capability,
    score,
    reasons,
    dimensions: { ...dims },
  };
};

const objectiveValue = (
  facts: CandidateFacts,
  dimension: RoutingObjectiveDimension,
): number => {
  if (dimension === "evidenceProvenance") return facts.evidence.levelRank;
  if (dimension === "evidenceAgeDays") {
    return facts.evidence.ageDays ?? Number.POSITIVE_INFINITY;
  }
  return facts.score[dimension];
};

const compareLexicographic = (
  a: CandidateFacts,
  b: CandidateFacts,
  objective: ReadonlyArray<RoutingObjectiveStep>,
): number => {
  for (const step of objective) {
    const av = objectiveValue(a, step.dimension);
    const bv = objectiveValue(b, step.dimension);
    if (av === bv) continue;
    if (step.direction === "maximize") return bv - av;
    return av - bv;
  }
  return 0;
};

const rankConstrainedBest = (input: {
  readonly capabilities: ReadonlyArray<RankableCapability>;
  readonly task?: string;
  readonly constraints: ReadonlyArray<RoutingConstraint>;
  readonly objective: ReadonlyArray<RoutingObjectiveStep>;
  readonly trustedVerifiers?: ReadonlyArray<string>;
  readonly asOf?: string;
  /**
   * The minProvenance-derived constraint (same object as in constraints).
   * Eliminations through it are audited as provenance_below_min.
   */
  readonly minProvenanceConstraint?: RoutingConstraint;
  /**
   * The minAssurance-derived constraint (same object as in constraints).
   * Eliminations through it are audited as assurance_below_min.
   */
  readonly minAssuranceConstraint?: RoutingConstraint;
}): {
  readonly capabilities: ReadonlyArray<RankableCapability>;
  readonly ranking: CapabilityRankingAudit;
} => {
  const filtered: CapabilityFilteredEntry[] = [];
  const feasible: Array<{
    capability: RankableCapability;
    facts: CandidateFacts;
  }> = [];

  for (const capability of input.capabilities) {
    const score = resolveCapabilityDimensions(capability, input.task);
    const evidence = resolveEvidenceFacts({
      evidence: capability.evidence,
      trustedVerifiers: input.trustedVerifiers,
      asOf: input.asOf,
    });
    const facts: CandidateFacts = { score, evidence };
    const failReasons: string[] = [];
    for (const c of input.constraints) {
      const result = evalConstraint(c, facts);
      if (!result.ok) {
        failReasons.push(result.reason);
        if (c === input.minProvenanceConstraint) {
          failReasons.push(
            `provenance_below_min: evidenceProvenance ${evidence.level} below minProvenance ${String(c.value)}`,
          );
        }
        if (c === input.minAssuranceConstraint) {
          failReasons.push(
            `assurance_below_min: assurance ${evidence.assurance} below minAssurance ${String(c.value)}`,
          );
        }
      }
    }
    if (failReasons.length > 0) {
      filtered.push({
        id: capability.id,
        feasible: false,
        reasons: failReasons,
        dimensions: auditDimensions(facts),
      });
    } else {
      feasible.push({ capability, facts });
    }
  }

  feasible.sort((a, b) => {
    const cmp = compareLexicographic(a.facts, b.facts, input.objective);
    if (cmp !== 0) return cmp;
    // Objective tie: independently verified outranks attributable outranks
    // declared-only (components only, never a confidence scalar), then id.
    const ev = compareResolvedEvidence(a.facts.evidence, b.facts.evidence);
    if (ev !== 0) return ev;
    return a.capability.id.localeCompare(b.capability.id);
  });

  // Mark where the evidence ladder (not the objective, not the id) decided
  // order, so ranking.entries[].reasons stays auditable per entry.
  const evidenceTiebreak = new Map<string, string>();
  for (let i = 1; i < feasible.length; i++) {
    const prev = feasible[i - 1]!;
    const curr = feasible[i]!;
    if (
      compareLexicographic(prev.facts, curr.facts, input.objective) === 0 &&
      compareResolvedEvidence(prev.facts.evidence, curr.facts.evidence) !== 0
    ) {
      evidenceTiebreak.set(
        prev.capability.id,
        `evidence tie-break over ${curr.capability.id}: ${prev.facts.evidence.level} outranks ${curr.facts.evidence.level} on equal objective (components only, no confidence scalar)`,
      );
    }
  }

  const objectiveNote = input.objective
    .map((s) => `${s.direction} ${s.dimension}`)
    .join(", then ");

  const entries: CapabilityRankEntry[] = feasible.map((f, i) => {
    const reasons: string[] = [
      "feasible under hard constraints",
      ...input.constraints.map((c) => {
        const r = evalConstraint(c, f.facts);
        return `constraint ok: ${r.reason}`;
      }),
      `objective: ${objectiveNote}`,
      ...input.objective.map(
        (s) => `${s.dimension}=${objectiveValue(f.facts, s.dimension)} (${s.direction})`,
      ),
    ];
    if (i === 0 && feasible.length > 0) {
      reasons.push("selected: best among feasible under lexicographic objective");
    }
    const tiebreak = evidenceTiebreak.get(f.capability.id);
    if (tiebreak) reasons.push(tiebreak);
    const score = Number((1 / (i + 1)).toFixed(6));
    return {
      id: f.capability.id,
      rank: i + 1,
      score,
      reasons,
      dimensions: auditDimensions(f.facts),
    };
  });

  return {
    capabilities: feasible.map((f) => f.capability),
    ranking: {
      policy: "constrained_best",
      task: input.task?.trim() ? input.task.trim() : null,
      note:
        "policy=constrained_best: hard constraints (scoreHints + structured evidence " +
        "gates) eliminate infeasible candidates (see filtered[]), then lexicographic " +
        "soft objective ranks survivors. Objective ties break by evidence rank " +
        "(provenance ladder, then non-expired, then fresher, then verifier trust; " +
        "marked per entry, never a confidence scalar). Evidence source of truth is the component " +
        "card (capability/claim/verification/freshness/scope), not evidenceConfidence. " +
        "If no feasible candidates remain, selection is empty (forceSelection stays false) " +
        "and ranking.integration lists Clinic / Evidence verify / hard_gap / human next steps. " +
        "Measured completionLatency is never ranked.",
      weights: BEST_WEIGHTS,
      entries,
      filtered,
      integration: computeRankingDeficitIntegration({
        policy: "constrained_best",
        feasibleCount: feasible.length,
        filteredCount: filtered.length,
      }),
      constraints: input.constraints,
      objective: input.objective,
      trustedVerifiers: input.trustedVerifiers ?? [],
      asOf: input.asOf ?? null,
      banned: RANKING_BANNED,
    },
  };
};

/**
 * Rank a capability list under an explicit policy.
 * Stable tie-break: higher score first, then id ascending (never random).
 */
export const rankCapabilities = (input: {
  readonly capabilities: ReadonlyArray<RankableCapability>;
  readonly policy?: CapabilityRoutingPolicy;
  readonly task?: string;
  readonly constraints?: RoutingConstraintsInput;
  readonly objective?: RoutingObjectiveInput;
  readonly trustedVerifiers?: ReadonlyArray<string>;
  readonly asOf?: string;
  /**
   * First-class provenance floor for constrained_best. Compiles to
   * `evidenceProvenance >= <level>`; rejected on other policies and on
   * unknown levels.
   */
  readonly minProvenance?: string;
  /**
   * First-class assurance floor for constrained_best
   * (asserted | sealed | executed | verified). Compiles to
   * `assurance >= <level>`; rejected on other policies and on
   * unknown levels.
   */
  readonly minAssurance?: string;
}):
  | {
      readonly capabilities: ReadonlyArray<RankableCapability>;
      readonly ranking: CapabilityRankingAudit;
    }
  | { error: string } => {
  const policy = input.policy ?? "best";

  if (policy === "as_provided") {
    const entries: CapabilityRankEntry[] = input.capabilities.map((c, i) => ({
      id: c.id,
      rank: i + 1,
      score: 0,
      reasons: [
        "policy=as_provided: input order preserved (no score reordering)",
        "Hosts: prefer policy=best or constrained_best so order is explainable",
      ],
      dimensions: {},
    }));
    return {
      capabilities: [...input.capabilities],
      ranking: {
        policy,
        task: input.task?.trim() ? input.task.trim() : null,
        note:
          "as_provided preserves caller order. Use only when the caller already ranked; " +
          "default product discovery should use policy=best or constrained_best.",
        weights: BEST_WEIGHTS,
        entries,
        banned: RANKING_BANNED,
      },
    };
  }

  if (policy === "constrained_best") {
    // First-class provenance floor compiles to the evidenceProvenance
    // ladder gate, so minProvenance alone satisfies the hard-constraint
    // requirement. Eliminations through it audit as provenance_below_min.
    let minProvenanceConstraint: RoutingConstraint | undefined;
    if (input.minProvenance !== undefined) {
      const level = parseProvenanceLevel(input.minProvenance);
      if (typeof level === "object" && "error" in level) {
        return {
          error:
            `Invalid minProvenance "${input.minProvenance}". ` +
            `Allowed: ${EVIDENCE_PROVENANCE_LEVELS.join(", ")}.`,
        };
      }
      minProvenanceConstraint = {
        dimension: "evidenceProvenance",
        op: ">=",
        value: level,
        raw: `>= ${level}`,
      };
    }
    // First-class assurance floor compiles to the assurance ladder
    // gate (asserted < sealed < executed < verified). Eliminations
    // audit as assurance_below_min. Empty feasible sets stay empty:
    // floors are hard constraints, never soft preferences.
    let minAssuranceConstraint: RoutingConstraint | undefined;
    if (input.minAssurance !== undefined) {
      const level = parseAssuranceLevel(input.minAssurance);
      if (typeof level === "object" && "error" in level) {
        return {
          error:
            `Invalid minAssurance "${input.minAssurance}". ` +
            `Allowed: ${EVIDENCE_ASSURANCE_LEVELS.join(", ")}.`,
        };
      }
      minAssuranceConstraint = {
        dimension: "assurance",
        op: ">=",
        value: level,
        raw: `>= ${level}`,
      };
    }
    const parsed = parseRoutingConstraints(input.constraints);
    if ("error" in parsed) return parsed;
    const constraints = [
      ...parsed,
      ...(minProvenanceConstraint !== undefined ? [minProvenanceConstraint] : []),
      ...(minAssuranceConstraint !== undefined ? [minAssuranceConstraint] : []),
    ];
    if (constraints.length === 0) {
      return {
        error:
          "policy=constrained_best requires at least one hard constraint " +
          '(e.g. constraints: { evidenceQuality: ">= 0.70" } or ' +
          '{ "verification.status": "== verified" }). ' +
          "Use policy=best for soft weighted ranking without gates.",
      };
    }
    const needsTrust = constraints.some((c) => c.dimension === "verifierTrust");
    if (needsTrust && (!input.trustedVerifiers || input.trustedVerifiers.length === 0)) {
      return {
        error:
          `verifierTrust: "== ${VERIFIER_TRUST_REQUIRED}" requires non-empty trustedVerifiers ` +
          "(host trust list). Unknown / adversarial verifiers fail closed.",
      };
    }
    const objective = parseRoutingObjective(input.objective, {
      requireOrDefault: true,
    });
    if ("error" in objective) return objective;
    return rankConstrainedBest({
      capabilities: input.capabilities,
      task: input.task,
      constraints,
      objective,
      trustedVerifiers: input.trustedVerifiers,
      asOf: input.asOf,
      ...(minProvenanceConstraint !== undefined ? { minProvenanceConstraint } : {}),
      ...(minAssuranceConstraint !== undefined ? { minAssuranceConstraint } : {}),
    });
  }

  if (input.minProvenance !== undefined) {
    return {
      error:
        `minProvenance requires policy=constrained_best (got policy=${policy}). ` +
        "A provenance floor is a hard gate, not a soft weight.",
    };
  }

  if (input.minAssurance !== undefined) {
    return {
      error:
        `minAssurance requires policy=constrained_best (got policy=${policy}). ` +
        "An assurance floor is a hard gate, not a soft weight.",
    };
  }

  const scored = input.capabilities.map((c) => scoreBest(c, input.task));
  scored.sort((a, b) => {
    if (b.score !== a.score) return b.score - a.score;
    return a.capability.id.localeCompare(b.capability.id);
  });

  const entries: CapabilityRankEntry[] = scored.map((s, i) => ({
    id: s.capability.id,
    rank: i + 1,
    score: Number(s.score.toFixed(6)),
    reasons: s.reasons,
    dimensions: s.dimensions,
  }));

  return {
    capabilities: scored.map((s) => s.capability),
    ranking: {
      policy: "best",
      task: input.task?.trim() ? input.task.trim() : null,
      note:
        "policy=best: soft weighted order is fit × expectedSteps × evidenceQuality × authorizationFit × latencyMs × reliability. " +
        "Hard eligibility gates (including structured evidence predicates) belong on policy=constrained_best. " +
        "scoreHints.latencyMs is expected invoke latency (host-declared). " +
        "Measured completionLatency { medianMs, measuredN } is never ranked. " +
        "evidenceConfidence is never a ranking input. " +
        "Ties break by capability id (stable, never random). forceSelection stays false.",
      weights: BEST_WEIGHTS,
      entries,
      banned: RANKING_BANNED,
    },
  };
};

/** Default score hints for Pactmere's agent_delegation card (friction-collapsed entry). */
export const PACTMERE_DELEGATION_SCORE_HINTS: CapabilityScoreHints = {
  // delegate → work → prove (Prove stays separate)
  expectedSteps: 3,
  evidenceQuality: 0.75,
  authorizationFit: 1,
  latencyMs: 1500,
  reliability: 0.7,
};

export const isCapabilityKind = (value: unknown): value is CapabilityKind =>
  value === "agent_delegation" ||
  value === "vendor" ||
  value === "infra" ||
  value === "local" ||
  value === "other";
