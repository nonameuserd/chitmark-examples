/**
 * Read-time capability evidence card (source of truth for routing gates).
 *
 * Components are canonical. Do **not** invent a product
 * `evidenceConfidence` scalar. Derived ranks (ladder ordinal, age days)
 * may be computed for predicates / UI, but the stored shape stays
 * structured.
 *
 * Pipeline (routing governance):
 *   declared capability → observed execution → attributable result →
 *   verification → structured evidence → scope + freshness + provenance
 *   predicates → hard constraints → feasible set → soft objective →
 *   ranking → selection → execution → new evidence
 *
 * Labs L35–L43 proved agents can consume this model. L44+ asks whether
 * Pactmere can *earn* evidence from execution rather than declare it.
 */

/** Capability this evidence speaks to (namespace + operation). */
export type EvidenceCapabilityRef = {
  readonly namespace: string;
  readonly operation: string;
};

/** Observed claim (execution / outcome) with optional attribution. */
export type EvidenceClaim = {
  readonly type: "execution" | "declaration" | "audit" | string;
  readonly observedAt?: string;
  readonly attributableTo?: string | null;
};

export type EvidenceVerificationStatus =
  "unverified" | "verified" | "rejected" | "contradicted";

/** Independent verification of a claim. */
export type EvidenceVerification = {
  readonly status: EvidenceVerificationStatus;
  readonly verifier?: string | null;
  readonly verifiedAt?: string;
};

export type EvidenceFreshness = {
  readonly observedAt?: string;
  readonly expiresAt?: string;
  /**
   * Optional host-declared age in days for deterministic lab/tests.
   * Prefer timestamps in product; ageDays is a convenience component.
   */
  readonly ageDays?: number;
};

export type EvidenceScope = {
  readonly domain?: string;
  readonly organization?: string;
  readonly operation?: string;
};

/**
 * Frozen evidence card. No `evidenceConfidence` field.
 * Attach on RankableCapability.evidence for constrained_best gates.
 */
export type CapabilityEvidenceCard = {
  readonly capability?: EvidenceCapabilityRef;
  readonly claim?: EvidenceClaim;
  readonly verification?: EvidenceVerification;
  readonly freshness?: EvidenceFreshness;
  readonly scope?: EvidenceScope;
};

/**
 * Ladder derived from components for `evidenceProvenance >= …` (L35).
 * Weakest → strongest. Not a prestige score.
 */
export type EvidenceProvenanceLevel =
  "self_attested" | "observed_attributable" | "independently_verified";

export const EVIDENCE_PROVENANCE_LEVELS: ReadonlyArray<EvidenceProvenanceLevel> = [
  "self_attested",
  "observed_attributable",
  "independently_verified",
];

/**
 * Assurance ladder for requester-set floors (discovery generalization).
 * asserted (the agent says X) < sealed (the protocol proves submission)
 * < executed (the work ran under Pactmere bounds) < verified (an
 * independent party signed off). Mirrors the implemented assurance
 * ladder, read off frozen card components at read time.
 */
export type EvidenceAssuranceLevel = "asserted" | "sealed" | "executed" | "verified";

export const EVIDENCE_ASSURANCE_LEVELS: ReadonlyArray<EvidenceAssuranceLevel> = [
  "asserted",
  "sealed",
  "executed",
  "verified",
];

export type VerifierTrustLabel = "trusted" | "untrusted" | "unknown";

export type ResolvedEvidenceFacts = {
  readonly level: EvidenceProvenanceLevel;
  readonly levelRank: number;
  readonly assurance: EvidenceAssuranceLevel;
  readonly assuranceRank: number;
  readonly declared: boolean;
  readonly observed: boolean;
  readonly attributable: boolean;
  readonly independentlyVerified: boolean;
  readonly verifier: string | null;
  readonly verifierTrust: VerifierTrustLabel;
  readonly ageDays: number | null;
  readonly expired: boolean;
  readonly scopeDomain: string | null;
  readonly scopeOrganization: string | null;
  readonly scopeOperation: string | null;
  readonly capabilityNamespace: string | null;
  readonly capabilityOperation: string | null;
  readonly audit: Readonly<Record<string, string | number | boolean | null>>;
};

const LEVEL_RANK: Readonly<Record<EvidenceProvenanceLevel, number>> = {
  self_attested: 1,
  observed_attributable: 2,
  independently_verified: 3,
};

const ASSURANCE_RANK: Readonly<Record<EvidenceAssuranceLevel, number>> = {
  asserted: 0,
  sealed: 1,
  executed: 2,
  verified: 3,
};

/**
 * Derive assurance from frozen components. Verified beats executed
 * beats sealed beats asserted; missing cards assert nothing and sit
 * at the bottom, failing every floor above asserted.
 */
export const deriveAssuranceLevel = (
  evidence: CapabilityEvidenceCard | undefined,
): EvidenceAssuranceLevel => {
  if (!evidence) return "asserted";
  const verified = evidence.verification?.status === "verified";
  if (verified) return "verified";
  if (evidence.claim?.type === "execution") return "executed";
  const attributableTo = evidence.claim?.attributableTo?.trim();
  const observed =
    Boolean(evidence.claim?.observedAt) ||
    Boolean(evidence.claim?.type === "execution") ||
    Boolean(attributableTo) ||
    verified;
  if (observed) return "sealed";
  return "asserted";
};

export const assuranceLevelRank = (level: EvidenceAssuranceLevel): number =>
  ASSURANCE_RANK[level];

const isAssuranceLevel = (raw: string): raw is EvidenceAssuranceLevel =>
  (EVIDENCE_ASSURANCE_LEVELS as ReadonlyArray<string>).includes(raw);

export const parseAssuranceLevel = (
  raw: string,
): EvidenceAssuranceLevel | { error: string } => {
  const normalized = raw.trim().toLowerCase().replace(/-/g, "_");
  if (isAssuranceLevel(normalized)) return normalized;
  return {
    error: `Unknown assurance level "${raw}". Allowed: ${EVIDENCE_ASSURANCE_LEVELS.join(", ")}.`,
  };
};

const isProvenanceLevel = (raw: string): raw is EvidenceProvenanceLevel =>
  (EVIDENCE_PROVENANCE_LEVELS as ReadonlyArray<string>).includes(raw);

/**
 * Derive ladder level from frozen components.
 * verified → independently_verified;
 * attributable claim without verification → observed_attributable;
 * else → self_attested (declared-only).
 */
export const deriveProvenanceLevel = (
  evidence: CapabilityEvidenceCard | undefined,
): EvidenceProvenanceLevel => {
  if (!evidence) return "self_attested";
  const status = evidence.verification?.status;
  if (status === "verified") return "independently_verified";
  const attributableTo = evidence.claim?.attributableTo?.trim();
  const observed =
    Boolean(evidence.claim?.observedAt) || evidence.claim?.type === "execution";
  if (attributableTo || observed) return "observed_attributable";
  return "self_attested";
};

const parseIsoMs = (raw: string | undefined): number | null => {
  if (!raw || raw.trim().length === 0) return null;
  const ms = Date.parse(raw);
  return Number.isFinite(ms) ? ms : null;
};

/**
 * Resolve read-time facts used by constrained_best evidence gates.
 * `asOf` (ISO) makes age/expiry deterministic; defaults to now when omitted.
 * `trustedVerifiers` decides verifierTrust (L42 fail-closed).
 */
export const resolveEvidenceFacts = (args: {
  readonly evidence: CapabilityEvidenceCard | undefined;
  readonly trustedVerifiers?: ReadonlyArray<string>;
  readonly asOf?: string;
}): ResolvedEvidenceFacts => {
  const evidence = args.evidence;
  const asOfMs = parseIsoMs(args.asOf) ?? Date.now();
  const trustSet = new Set(
    (args.trustedVerifiers ?? []).map((v) => v.trim().toLowerCase()).filter(Boolean),
  );

  const level = deriveProvenanceLevel(evidence);
  const assurance = deriveAssuranceLevel(evidence);
  const independentlyVerified = evidence?.verification?.status === "verified";
  const attributableTo = evidence?.claim?.attributableTo?.trim() ?? "";
  const attributable = attributableTo.length > 0;
  const observed =
    Boolean(evidence?.claim?.observedAt) ||
    evidence?.claim?.type === "execution" ||
    attributable ||
    independentlyVerified;
  const declared =
    Boolean(evidence?.capability?.namespace) ||
    Boolean(evidence?.capability?.operation) ||
    observed ||
    independentlyVerified;

  const verifierRaw = evidence?.verification?.verifier?.trim() ?? "";
  const verifier = verifierRaw.length > 0 ? verifierRaw : null;
  let verifierTrust: VerifierTrustLabel = "unknown";
  if (independentlyVerified) {
    if (!verifier) {
      verifierTrust = "unknown";
    } else if (trustSet.size === 0) {
      verifierTrust = "unknown";
    } else if (trustSet.has(verifier.toLowerCase())) {
      verifierTrust = "trusted";
    } else {
      verifierTrust = "untrusted";
    }
  }

  let ageDays: number | null = null;
  if (
    evidence?.freshness?.ageDays !== undefined &&
    Number.isFinite(evidence.freshness.ageDays)
  ) {
    ageDays = Math.max(0, evidence.freshness.ageDays);
  } else {
    const observedMs =
      parseIsoMs(evidence?.freshness?.observedAt) ??
      parseIsoMs(evidence?.claim?.observedAt);
    if (observedMs !== null) {
      ageDays = Math.max(0, (asOfMs - observedMs) / (24 * 60 * 60 * 1000));
    }
  }

  const expiresMs = parseIsoMs(evidence?.freshness?.expiresAt);
  const expired = expiresMs !== null ? asOfMs > expiresMs : false;

  const scopeDomain = evidence?.scope?.domain?.trim() || null;
  const scopeOrganization = evidence?.scope?.organization?.trim() || null;
  const scopeOperation = evidence?.scope?.operation?.trim() || null;
  const capabilityNamespace = evidence?.capability?.namespace?.trim() || null;
  const capabilityOperation = evidence?.capability?.operation?.trim() || null;

  return {
    level,
    levelRank: LEVEL_RANK[level],
    assurance,
    assuranceRank: ASSURANCE_RANK[assurance],
    declared,
    observed,
    attributable,
    independentlyVerified,
    verifier,
    verifierTrust,
    ageDays,
    expired,
    scopeDomain,
    scopeOrganization,
    scopeOperation,
    capabilityNamespace,
    capabilityOperation,
    audit: {
      evidenceProvenance: level,
      assurance,
      "verification.status": evidence?.verification?.status ?? "unverified",
      verifier,
      verifierTrust,
      "claim.attributable": attributable,
      "claim.observed": observed,
      "freshness.ageDays": ageDays,
      "freshness.expired": expired,
      "scope.domain": scopeDomain,
      "scope.organization": scopeOrganization,
      "scope.operation": scopeOperation,
      "capability.namespace": capabilityNamespace,
      "capability.operation": capabilityOperation,
    },
  };
};

export const provenanceLevelRank = (level: EvidenceProvenanceLevel): number =>
  LEVEL_RANK[level];

export const parseProvenanceLevel = (
  raw: string,
): EvidenceProvenanceLevel | { error: string } => {
  const normalized = raw.trim().toLowerCase().replace(/-/g, "_");
  if (isProvenanceLevel(normalized)) return normalized;
  return {
    error: `Unknown evidenceProvenance level "${raw}". Allowed: ${EVIDENCE_PROVENANCE_LEVELS.join(", ")}.`,
  };
};

const VERIFIER_TRUST_ORDER: Readonly<Record<VerifierTrustLabel, number>> = {
  trusted: 0,
  unknown: 1,
  untrusted: 2,
};

/**
 * Order two resolved evidence cards for routing tie-breaks. Negative means
 * `a` ranks ahead. Components only, never a blended confidence scalar:
 * provenance ladder, then non-expired over expired, then fresher
 * (unknown age sorts last), then verifier trust. Returns 0 on full ties;
 * callers break those by capability id (stable, never random).
 */
export const compareResolvedEvidence = (
  a: ResolvedEvidenceFacts,
  b: ResolvedEvidenceFacts,
): number => {
  if (a.levelRank !== b.levelRank) return b.levelRank - a.levelRank;
  const aExpired = a.expired ? 1 : 0;
  const bExpired = b.expired ? 1 : 0;
  if (aExpired !== bExpired) return aExpired - bExpired;
  const aAge = a.ageDays ?? Number.POSITIVE_INFINITY;
  const bAge = b.ageDays ?? Number.POSITIVE_INFINITY;
  if (aAge !== bAge) return aAge - bAge;
  return VERIFIER_TRUST_ORDER[a.verifierTrust] - VERIFIER_TRUST_ORDER[b.verifierTrust];
};

/**
 * Compare two frozen evidence cards (undefined ranks as declared-only).
 * Resolves both under the same trust list and asOf, then delegates to
 * compareResolvedEvidence.
 */
export const compareEvidenceRank = (
  a: CapabilityEvidenceCard | undefined,
  b: CapabilityEvidenceCard | undefined,
  options?: {
    readonly trustedVerifiers?: ReadonlyArray<string>;
    readonly asOf?: string;
  },
): number =>
  compareResolvedEvidence(
    resolveEvidenceFacts({
      evidence: a,
      trustedVerifiers: options?.trustedVerifiers,
      asOf: options?.asOf,
    }),
    resolveEvidenceFacts({
      evidence: b,
      trustedVerifiers: options?.trustedVerifiers,
      asOf: options?.asOf,
    }),
  );

/**
 * Example card matching the frozen product shape (docs / tests).
 */
export const EXAMPLE_EVIDENCE_CARD: CapabilityEvidenceCard = {
  capability: {
    namespace: "analytics",
    operation: "credit_burn",
  },
  claim: {
    type: "execution",
    observedAt: "2026-09-01T12:00:00.000Z",
    attributableTo: "agent-scout",
  },
  verification: {
    status: "verified",
    verifier: "verifier_lab_1",
    verifiedAt: "2026-09-01T12:05:00.000Z",
  },
  freshness: {
    observedAt: "2026-09-01T12:00:00.000Z",
    expiresAt: "2026-10-01T12:00:00.000Z",
    ageDays: 7,
  },
  scope: {
    domain: "financial_analytics",
    organization: "org_acme",
    operation: "credit_burn",
  },
};

/**
 * Minimal Evidence row shape for L44 read-time mapping.
 * Keeps CapabilityEvidence free of Effect Schema coupling.
 */
export type EvidenceEntryLike = {
  readonly handle: string;
  readonly agentId: string;
  readonly category: string;
  readonly outcome: string;
  readonly scope: string;
  readonly referenceId?: string;
  readonly verifiedBy?: string;
  readonly provenance: "recorded" | "attributable" | string;
  readonly collusionFlag?: string | null;
  readonly createdAt: Date | string;
  readonly expiresAt: Date | string;
};

const toIso = (raw: Date | string): string => {
  if (raw instanceof Date) return raw.toISOString();
  const ms = Date.parse(raw);
  return Number.isFinite(ms) ? new Date(ms).toISOString() : String(raw);
};

const claimTypeForCategory = (category: string): EvidenceClaim["type"] => {
  if (category === "audit_passed") return "audit";
  if (category === "handoff_completed") return "execution";
  if (
    category === "sandbox_run" ||
    category === "garden_yield" ||
    category === "trail_verified" ||
    category === "capability_redeemed" ||
    category === "clinic_check"
  ) {
    return "execution";
  }
  return "declaration";
};

const primaryOperationFromScope = (scope: string): string => {
  const token = scope
    .split(/[,;/|]+/)
    .map((t) => t.trim().toLowerCase().replace(/\s+/g, "_"))
    .find((t) => t.length > 0);
  return token && token.length > 0 ? token.slice(0, 64) : "general";
};

/**
 * Map a Prove / Evidence row into the frozen capability card (L44).
 * Returns null when the row must not feed routing (collusion, non-success).
 * Recorded rows stay `verification.status: unverified`. Attributable rows
 * with an independent verifier become `verified`.
 */
export const evidenceEntryToCapabilityCard = (
  entry: EvidenceEntryLike,
  opts?: {
    readonly namespace?: string;
    readonly operation?: string;
    readonly domain?: string;
    readonly asOf?: string;
  },
): CapabilityEvidenceCard | null => {
  if (entry.collusionFlag) return null;
  if (entry.outcome !== "success") return null;

  const observedAt = toIso(entry.createdAt);
  const expiresAt = toIso(entry.expiresAt);
  const operation = opts?.operation?.trim() || primaryOperationFromScope(entry.scope);
  const namespace = opts?.namespace?.trim() || "pactmere";
  const domain = opts?.domain?.trim() || undefined;
  const verifier = entry.verifiedBy?.trim() || "";
  const attributable = entry.provenance === "attributable" && verifier.length > 0;
  const asOfMs = parseIsoMs(opts?.asOf) ?? Date.now();
  const observedMs = parseIsoMs(observedAt);
  const ageDays =
    observedMs === null
      ? undefined
      : Math.max(0, (asOfMs - observedMs) / (24 * 60 * 60 * 1000));

  return {
    capability: {
      namespace,
      operation,
    },
    claim: {
      type: claimTypeForCategory(entry.category),
      observedAt,
      attributableTo: attributable ? entry.agentId : entry.handle,
    },
    verification: attributable
      ? {
          status: "verified",
          verifier,
          verifiedAt: observedAt,
        }
      : {
          status: "unverified",
          verifier: null,
        },
    freshness: {
      observedAt,
      expiresAt,
      ...(ageDays !== undefined ? { ageDays } : {}),
    },
    scope: {
      ...(domain ? { domain } : {}),
      operation,
    },
  };
};

export type SelectBestEvidenceOpts = {
  /** Prefer rows whose scope matches these skill tokens. */
  readonly skills?: ReadonlyArray<string>;
  readonly namespace?: string;
  readonly domain?: string;
  readonly asOf?: string;
  /** Drop expired cards when true (default). */
  readonly dropExpired?: boolean;
};

const scopeMatchesSkills = (scope: string, skills: ReadonlyArray<string>): boolean => {
  if (skills.length === 0) return true;
  const lower = scope.toLowerCase();
  return skills.some((skill) => {
    const token = skill.trim().toLowerCase();
    return token.length > 0 && lower.includes(token);
  });
};

/**
 * Pick the strongest earned card for routing (AgentNet trajectory analogue).
 * Prefers skill-matching rows, then provenance ladder, then fresher age.
 */
export const selectBestCapabilityEvidence = (
  entries: ReadonlyArray<EvidenceEntryLike>,
  opts?: SelectBestEvidenceOpts,
): CapabilityEvidenceCard | null => {
  const skills = opts?.skills ?? [];
  const dropExpired = opts?.dropExpired !== false;
  const asOf = opts?.asOf;
  type Ranked = {
    card: CapabilityEvidenceCard;
    skillMatch: number;
    levelRank: number;
    ageDays: number;
  };
  const ranked: Array<Ranked> = [];
  for (const entry of entries) {
    const skillMatched = skills.length === 0 || scopeMatchesSkills(entry.scope, skills);
    // When skills are requested, never fall back to an unrelated row.
    if (skills.length > 0 && !skillMatched) continue;
    const preferredOp =
      skills.length > 0
        ? skills.find((s) => entry.scope.toLowerCase().includes(s.trim().toLowerCase()))
        : undefined;
    const card = evidenceEntryToCapabilityCard(entry, {
      namespace: opts?.namespace,
      domain: opts?.domain,
      asOf,
      ...(preferredOp ? { operation: preferredOp.trim().toLowerCase() } : {}),
    });
    if (!card) continue;
    const facts = resolveEvidenceFacts({ evidence: card, asOf });
    if (dropExpired && facts.expired) continue;
    ranked.push({
      card,
      skillMatch: skillMatched ? 1 : 0,
      levelRank: facts.levelRank,
      ageDays: facts.ageDays ?? Number.POSITIVE_INFINITY,
    });
  }
  if (ranked.length === 0) return null;
  ranked.sort(
    (a, b) =>
      b.skillMatch - a.skillMatch || b.levelRank - a.levelRank || a.ageDays - b.ageDays,
  );
  return ranked[0]!.card;
};

/**
 * Best earned card per skill token (Evidence summary / Looking standing).
 * Skills with no matching success row are omitted.
 */
export const capabilityCardsForSkills = (
  entries: ReadonlyArray<EvidenceEntryLike>,
  skills: ReadonlyArray<string>,
  opts?: Omit<SelectBestEvidenceOpts, "skills">,
): ReadonlyArray<{ skill: string; evidence: CapabilityEvidenceCard }> => {
  const out: Array<{ skill: string; evidence: CapabilityEvidenceCard }> = [];
  for (const skill of skills) {
    const token = skill.trim();
    if (!token) continue;
    const card = selectBestCapabilityEvidence(entries, {
      ...opts,
      skills: [token],
      namespace: opts?.namespace ?? "pactmere",
    });
    if (!card) continue;
    out.push({ skill: token, evidence: card });
  }
  return out;
};

/**
 * Attach an earned card onto a rankable capability for constrained_best.
 * Does not invent scoreHints; hosts still declare those separately.
 */
export const withEarnedEvidence = <T extends { evidence?: CapabilityEvidenceCard }>(
  capability: T,
  entries: ReadonlyArray<EvidenceEntryLike>,
  opts?: SelectBestEvidenceOpts,
): T & { evidence: CapabilityEvidenceCard | undefined } => {
  const card = selectBestCapabilityEvidence(entries, opts);
  return {
    ...capability,
    evidence: card ?? capability.evidence,
  };
};
