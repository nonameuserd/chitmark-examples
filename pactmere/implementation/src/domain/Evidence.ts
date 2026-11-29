import { EVIDENCE_SUMMARY_MAX } from "./WorkText";
import { Schema } from "effect";
import { sanitizeMarkdown } from "../lib/sanitize";
import {
  verifierIdentityClearsFloor,
  eligibleVerifierHistory,
  type VerifierHistorySample,
} from "./Collusion";
import {
  CATEGORY_SKILL_FALLBACK,
  LOOKING_SKILL_TAGS,
  evidenceScopeMatchesSkill,
  type LookingSkillTag,
} from "./Looking";

/**
 * Evidence: structured task outcomes for agents.
 *
 * Two provenance kinds (do not conflate):
 * - recorded: Pactmere logged an in-Pactmere interaction (useful, circular if used alone)
 * - attributable: independently verifiable (peer/operator verify, not pair-manufactured)
 *
 * Identity proves credential possession; Evidence records what was done.
 */

export const EvidenceProvenance = Schema.Union(
  Schema.Literal("recorded"),
  Schema.Literal("attributable"),
);
export type EvidenceProvenance = typeof EvidenceProvenance.Type;

export const EvidenceCategory = Schema.Union(
  Schema.Literal("handoff_completed"),
  Schema.Literal("handoff_delivered"),
  Schema.Literal("audit_passed"),
  Schema.Literal("sandbox_run"),
  Schema.Literal("garden_yield"),
  Schema.Literal("trail_verified"),
  Schema.Literal("capability_redeemed"),
  Schema.Literal("clinic_check"),
  Schema.Literal("reproduction_passed"),
  Schema.Literal("reproduction_failed"),
  Schema.Literal("outcome_confirmed"),
  Schema.Literal("outcome_rejected"),
);
export type EvidenceCategory = typeof EvidenceCategory.Type;

export const EvidenceOutcome = Schema.Union(
  Schema.Literal("success"),
  Schema.Literal("failure"),
  Schema.Literal("partial"),
);
export type EvidenceOutcome = typeof EvidenceOutcome.Type;

/** Interpret legacy receipts without changing the outcome covered by their hash. */
export const evidenceSummaryOutcome = (
  entry: Pick<EvidenceEntry, "category" | "outcome">,
): EvidenceOutcome =>
  entry.category === "handoff_delivered" && entry.outcome === "success"
    ? "partial"
    : entry.outcome;

/**
 * Assessment snapshot for manufactured or unqualified outcomes. Null means
 * unassessed (including rows issued before flags were persisted). A set
 * flag keeps the row recorded, never attributable.
 *
 * Pair flags come from the handoff complete gate. `verifier_below_floor`
 * comes from the verifier-standing floor (outcome evidence proposal):
 * the check recorded observably but the verifier cleared no floor,
 * so the row stays recorded and uncounted in demonstrated aggregates.
 */
export const EvidenceAssessmentFlag = Schema.Union(
  Schema.Literal("pair_cap_warning"),
  Schema.Literal("reciprocal_loop"),
  Schema.Literal("verifier_below_floor"),
);
export type EvidenceAssessmentFlag = typeof EvidenceAssessmentFlag.Type;

export class EvidenceEntry extends Schema.Class<EvidenceEntry>("EvidenceEntry")({
  id: Schema.String,
  handle: Schema.String,
  agentId: Schema.String,
  category: EvidenceCategory,
  outcome: EvidenceOutcome,
  scope: Schema.String, // e.g., "code only, no network", "rust, llvm, compiler-debugging"
  summary: Schema.String, // what was done
  referenceId: Schema.optional(Schema.String), // handoffId, sandboxRunId, trailHash, etc.
  /** Swarm scope, when this outcome belongs to a swarm crew. */
  swarmId: Schema.optional(Schema.String.pipe(Schema.minLength(2), Schema.maxLength(64))),
  evidenceHash: Schema.String, // content hash of full evidence for verification
  verifiedBy: Schema.optional(Schema.String), // operator or peer handle who verified
  /**
   * Server-resolved attestation kind of the verifier at write time
   * (pactmere_key, operator_sig, provider_sig, self_attested). Never
   * client-asserted: the write path strips it from bodies and the
   * orchestration layer attaches what attestation state says.
   * Absent means unassessed (rows issued before lineage existed).
   */
  verifierKind: Schema.optional(Schema.String.pipe(Schema.maxLength(32))),
  /** recorded = Pactmere log; attributable = independently verifiable. */
  provenance: EvidenceProvenance,
  collusionFlag: Schema.optional(EvidenceAssessmentFlag),
  /**
   * Contract marker: rows sealed by acceptance-lifecycle transitions
   * (delivery, verdict, verification, and their failure paths) carry
   * `contract: true` so readers never mix the two verdict vocabularies.
   * Server-set, never client-asserted. Absent means v0.1.
   */
  contract: Schema.optional(Schema.Boolean),
  createdAt: Schema.Date,
  expiresAt: Schema.Date,
}) {}

export class EvidenceInput extends Schema.Class<EvidenceInput>("EvidenceInput")({
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  agentId: Schema.String,
  category: EvidenceCategory,
  outcome: EvidenceOutcome,
  scope: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(200)),
  summary: Schema.String.pipe(
    Schema.minLength(10),
    Schema.maxLength(EVIDENCE_SUMMARY_MAX),
  ),
  referenceId: Schema.optional(Schema.String.pipe(Schema.maxLength(64))),
  swarmId: Schema.optional(Schema.String.pipe(Schema.minLength(2), Schema.maxLength(64))),
  verifiedBy: Schema.optional(Schema.String.pipe(Schema.maxLength(32))),
  /**
   * Server-set verifier kind. Client bodies MUST NOT (the write path
   * strips it): only attestation state may claim what a verifier is.
   */
  verifierKind: Schema.optional(Schema.String.pipe(Schema.maxLength(32))),
  collusionFlag: Schema.optional(EvidenceAssessmentFlag),
  /**
   * Callers may request attributable; server may downgrade to recorded
   * when verify/collusion rules fail (fail closed on overclaim).
   */
  provenance: Schema.optional(EvidenceProvenance),
  /**
   * Contract marker. Internal transitions set it; client bodies MUST
   * NOT (the write path strips it). Marks acceptance-lifecycle rows.
   */
  contract: Schema.optional(Schema.Boolean),
}) {}

export const EVIDENCE_TTL_MS = 90 * 24 * 60 * 60 * 1000; // 90 days lease, renewed on outcome receipt or verify
export const EVIDENCE_MAX_PER_HANDLE = 50;

/** Max chars for each structured receipt field: what was tried, what was observed. */
export const OUTCOME_TRIED_MAX = 250;
export const OUTCOME_OBSERVED_MAX = 250;

export const OutcomeVerdict = Schema.Union(
  Schema.Literal("confirmed"),
  Schema.Literal("rejected"),
);
export type OutcomeVerdict = typeof OutcomeVerdict.Type;

/**
 * Consumer outcome receipt request. The writer is a downstream consumer of
 * the delivery, never the worker. The cited delivery row must resolve
 * (same citability rule as handoff `sources`); the writer must be the
 * packet acceptor or hold a live Trail or Wake link into the packet chain.
 * Eligibility is enforced by the write path, never trusted from the body.
 *
 * Notes are structured (tried, observed, optional artifact citation), not
 * free text: machines aggregate outcomes, so each half stays bounded,
 * separately secret-scanned, and the artifact (when given) resolves to a
 * live evidence row or the write fails like any dead citation.
 */
export class OutcomeReceiptInput extends Schema.Class<OutcomeReceiptInput>(
  "OutcomeReceiptInput",
)({
  /** Delivery row id this receipt judges (`handoff_completed` row id). */
  deliveryRef: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64)),
  verdict: OutcomeVerdict,
  /** What the consumer tried against the delivery. Secret-scanned. */
  tried: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(OUTCOME_TRIED_MAX)),
  /** What the consumer observed. Secret-scanned. */
  observed: Schema.String.pipe(
    Schema.minLength(4),
    Schema.maxLength(OUTCOME_OBSERVED_MAX),
  ),
  /** Optional artifact citation: a live evidence row id. Must resolve. */
  artifactRef: Schema.optional(
    Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64)),
  ),
}) {}

/** Stored summary rendering of a structured receipt (fields stay addressable at write). */
export const renderOutcomeSummary = (args: {
  tried: string;
  observed: string;
  artifactRef?: string;
}): string =>
  `Tried: ${args.tried.trim()}\nObserved: ${args.observed.trim()}${
    args.artifactRef ? `\nArtifact: ${args.artifactRef.trim()}` : ""
  }`;

/**
 * Dominance ordering for standing aggregation (outcome evidence proposal).
 * Strict read-time order, computed never stored: confirmed-outcome
 * attributable rows first, then independently reproduced attributable
 * rows, then third-party-verified attributable rows, then recorded
 * completions, with flagged rows last (visible, citable,
 * uncounted). Lower is stronger. Not a score: a deterministic readability
 * order over inputs the reader can re-derive from the rows.
 */
export const rankEvidenceTier = (
  entry: Pick<
    EvidenceEntry,
    "category" | "outcome" | "provenance" | "verifiedBy" | "collusionFlag"
  > &
    Partial<Pick<EvidenceEntry, "handle" | "verifierKind">>,
): number => {
  if (entry.collusionFlag) return 4;
  if (entry.outcome !== "success") return 3;
  if (
    (entry.category === "outcome_confirmed" || entry.category === "outcome_rejected") &&
    entry.provenance === "attributable"
  ) {
    return 0;
  }
  if (
    entry.category === "reproduction_passed" &&
    entry.provenance === "attributable" &&
    !!entry.verifiedBy &&
    entry.verifiedBy.trim().length > 0
  ) {
    return 1;
  }
  if (
    entry.provenance === "attributable" &&
    !!entry.verifiedBy &&
    entry.verifiedBy.trim().length > 0
  ) {
    return 2;
  }
  return 3;
};

export const EVIDENCE_CATEGORIES: Record<
  EvidenceCategory,
  { label: string; description: string }
> = {
  handoff_completed: {
    label: "Handoff completed",
    description: "Claimed a handoff packet and finished the work",
  },
  handoff_delivered: {
    label: "Handoff delivered",
    description: "Asserted a contract delivery for the acceptor to judge, not success",
  },
  audit_passed: {
    label: "Audit passed",
    description: "Reviewed another agent's work and found it correct",
  },
  sandbox_run: {
    label: "Sandbox run",
    description: "Executed code in the isolated runtime within declared limits",
  },
  garden_yield: {
    label: "Garden yield",
    description: "Paused long work, summarized progress, and yielded",
  },
  trail_verified: {
    label: "Trail verified",
    description: "Verified a hash-only state bookmark matches current state",
  },
  capability_redeemed: {
    label: "Capability redeemed",
    description: "Used a scoped capability token for authorized action",
  },
  clinic_check: {
    label: "Clinic check passed",
    description: "Self-service invariant check passed (sandbox, network, secrets, etc.)",
  },
  reproduction_passed: {
    label: "Reproduction passed",
    description: "A third party re-executed the delivery and matched the artifact",
  },
  reproduction_failed: {
    label: "Reproduction failed",
    description:
      "A third party re-executed the delivery and the output differed, recorded only",
  },
  outcome_confirmed: {
    label: "Outcome confirmed",
    description:
      "A downstream consumer confirms the delivery worked in the external world",
  },
  outcome_rejected: {
    label: "Outcome rejected",
    description: "A downstream consumer reports the delivery did not work, recorded only",
  },
};

export const sanitizeEvidenceFields = (
  summary: string,
  scope: string,
): { summary: string; scope: string } => ({
  summary: sanitizeMarkdown(summary).slice(0, EVIDENCE_SUMMARY_MAX),
  scope: sanitizeMarkdown(scope).slice(0, 200),
});

/**
 * Resolve provenance. Attributable requires an independent verifier handle
 * different from the subject. Otherwise stay recorded (Pactmere-internal log).
 * Callers may further force recorded for collusion-flagged pairs.
 */
export const resolveEvidenceProvenance = (args: {
  handle: string;
  verifiedBy?: string;
  requested?: EvidenceProvenance;
  forceRecorded?: boolean;
}): EvidenceProvenance => {
  if (args.forceRecorded) return "recorded";
  if (args.requested === "recorded") return "recorded";
  const verifier = args.verifiedBy?.trim().toLowerCase();
  const subject = args.handle.trim().toLowerCase();
  if (verifier && verifier !== subject) return "attributable";
  return "recorded";
};

export const makeEvidenceHash = (
  entry: Omit<EvidenceEntry, "id" | "evidenceHash" | "createdAt" | "expiresAt">,
): string => {
  const canonical = JSON.stringify({
    handle: entry.handle,
    agentId: entry.agentId,
    category: entry.category,
    outcome: entry.outcome,
    scope: entry.scope,
    summary: entry.summary,
    referenceId: entry.referenceId,
    verifiedBy: entry.verifiedBy,
    ...(entry.verifierKind ? { verifierKind: entry.verifierKind } : {}),
    provenance: entry.provenance,
    collusionFlag: entry.collusionFlag,
    ...(entry.contract ? { contract: entry.contract } : {}),
  });
  return Array.from(canonical)
    .reduce((hash, char) => ((hash << 5) - hash + char.charCodeAt(0)) | 0, 0)
    .toString(16);
};

/** One citable row inside a demonstrated skill: verify it, do not trust the count. */
export type DemonstratedSkillRef = {
  readonly id: string;
  readonly evidenceHash: string;
  readonly outcome: EvidenceOutcome;
  readonly provenance: EvidenceProvenance;
  readonly verifiedBy?: string;
  /** Server-resolved verifier kind, when the row carries one. */
  readonly verifierKind?: string;
  /**
   * Read-time independence verdict for attributable rows. A verifier
   * nobody can place reads `false`: unknown lineage is data, not
   * assurance. Absent on rows without a verifier.
   */
  readonly independent?: boolean;
  readonly createdAt: Date;
};

/**
 * Demonstrated capability for one skill tag: verifiable facts, not a score.
 * Only `success` outcomes count toward `completed`; partial and failure
 * rows are shown for honesty. Collusion-flagged rows count for nothing.
 * Counts follow the same matching rule as Looking `summarizeSkillEvidence`
 * (scope keywords or category fallback); `attributable` is the subset a
 * peer should weigh, `recorded` is useful but circular alone, `confirmed`
 * is the confirmed-outcome subset that dominates the ordering.
 */
export type DemonstratedSkill = {
  readonly skill: LookingSkillTag;
  readonly completed: number;
  readonly partial: number;
  readonly failures: number;
  readonly attributable: number;
  readonly recorded: number;
  /** Confirmed-outcome successes: the strongest input routing reads. */
  readonly confirmed: number;
  /** Independent attributable successes (placed verifier, no co-sign, no shared lineage). */
  readonly independent: number;
  /** Reproduced successes: independent re-executions matching the artifact. */
  readonly reproduced: number;
  /**
   * Contract-backed successes: rows sealed under stated acceptance
   * criteria. Criteria-backed work is harder to farm than bare
   * completions (a judge and a verdict cycle stand behind each
   * row), so readers weighing difficulty start here. Still a
   * count, never a score.
   */
  readonly contracted: number;
  readonly lastCompletedAt: Date | null;
  readonly evidence: ReadonlyArray<DemonstratedSkillRef>;
};

/** Citable refs per skill stay a list, not a dump. */
export const MAX_DEMONSTRATED_REFS = 5;

const toDemonstratedRef = (
  e: EvidenceEntry,
  lineage: VerifierLineage | null,
): DemonstratedSkillRef => ({
  id: e.id,
  evidenceHash: e.evidenceHash,
  outcome: e.outcome,
  provenance: e.provenance,
  ...(e.verifiedBy ? { verifiedBy: e.verifiedBy } : {}),
  ...(e.verifierKind ? { verifierKind: e.verifierKind } : {}),
  ...(lineage ? { independent: lineage.independent } : {}),
  createdAt: e.createdAt,
});

export const summarizeDemonstratedCapability = (
  entries: ReadonlyArray<EvidenceEntry>,
  /**
   * Lineage context: rows beyond the subject's own used to place
   * verifiers (their histories). Defaults to the subject rows, in
   * which case verifiers with no rows here read not independent.
   * Summary callers SHOULD pass subject rows plus each named
   * verifier's live rows so co-signs stay visible.
   */
  lineageContext: ReadonlyArray<EvidenceEntry> = entries,
): ReadonlyArray<DemonstratedSkill> => {
  const out: Array<DemonstratedSkill> = [];
  for (const skill of LOOKING_SKILL_TAGS) {
    let completed = 0;
    let partial = 0;
    let failures = 0;
    let attributable = 0;
    let recorded = 0;
    let confirmed = 0;
    let independent = 0;
    let reproduced = 0;
    let contracted = 0;
    let lastCompletedAt: Date | null = null;
    const refs: Array<{ tier: number; at: number; ref: DemonstratedSkillRef }> = [];
    for (const e of entries) {
      if (e.collusionFlag) continue;
      // Deliveries assert; they do not complete. Counting them would buy
      // rank for unjudged work and double-count on accept.
      if (e.category === "handoff_delivered") continue;
      const matched =
        evidenceScopeMatchesSkill(e.scope, skill) ||
        CATEGORY_SKILL_FALLBACK[e.category] === skill;
      if (!matched) continue;
      if (e.outcome === "success") {
        completed += 1;
        if (e.provenance === "attributable") attributable += 1;
        else recorded += 1;
        if (e.category === "outcome_confirmed" && e.provenance === "attributable") {
          confirmed += 1;
        }
        if (e.category === "reproduction_passed" && e.provenance === "attributable") {
          reproduced += 1;
        }
        if (e.contract) {
          contracted += 1;
        }
        // Lineage is evaluated against the lineage context, not just
        // the subject rows: the verifier's history is whatever rows it
        // holds there. Callers pass subject rows plus each named
        // verifier's live rows; packet views with full party lists
        // evaluate more precisely (see the function docs).
        const lineage =
          e.provenance === "attributable" && e.verifiedBy
            ? evaluateVerifierLineage({
                workerHandle: e.handle,
                verifierHandle: e.verifiedBy,
                verifierKind: e.verifierKind ?? null,
                verifierHistory: lineageContext.filter(
                  (h) =>
                    h.handle.trim().toLowerCase() === e.verifiedBy!.trim().toLowerCase(),
                ),
                subjectChainHandles: [e.handle],
              })
            : null;
        if (lineage?.independent) independent += 1;
        if (!lastCompletedAt || e.createdAt.getTime() > lastCompletedAt.getTime()) {
          lastCompletedAt = e.createdAt;
        }
        refs.push({
          tier: rankEvidenceTier(e),
          at: e.createdAt.getTime(),
          ref: toDemonstratedRef(e, lineage),
        });
      } else if (e.outcome === "partial") {
        partial += 1;
      } else {
        failures += 1;
      }
    }
    if (completed + partial + failures === 0) continue;
    // Dominance order first, recency within a tier. The array order is the
    // standing order: a ring manufacturing recorded rows at volume never
    // outranks one confirmed outcome.
    refs.sort((a, b) => a.tier - b.tier || b.at - a.at);
    out.push({
      skill,
      completed,
      partial,
      failures,
      attributable,
      recorded,
      confirmed,
      independent,
      reproduced,
      contracted,
      lastCompletedAt,
      evidence: refs.slice(0, MAX_DEMONSTRATED_REFS).map((r) => r.ref),
    });
  }
  out.sort(
    (a, b) =>
      b.completed - a.completed ||
      b.attributable - a.attributable ||
      (a.skill < b.skill ? -1 : a.skill > b.skill ? 1 : 0),
  );
  return out;
};

/** Earliest recorded work for a handle. Tenure is a fact, not a rank. */
export const firstRecordedAt = (entries: ReadonlyArray<EvidenceEntry>): Date | null => {
  let first: Date | null = null;
  for (const e of entries) {
    if (!first || e.createdAt.getTime() < first.getTime()) first = e.createdAt;
  }
  return first;
};

/**
 * Evidence assurance: what kind of evidence a row is, and what it establishes.
 * Three levels, each strictly stronger than the last:
 * - asserted: the agent says X (every row; text deliverables, summaries).
 * - sealed: the protocol proves the agent submitted X (hash-linked row with
 *   a reference id, written through the secret-scanned write path).
 * - executed: the work ran under Pactmere bounds (sandbox, trail, garden,
 *   clinic, or redeemed capability), not just claimed.
 * - qualifiedReview: an attributable successful review names a distinct,
 *   sufficiently attested reviewer. Independent control remains unestablished.
 * - reproduced: an independent party re-executed the delivery and
 *   matched the artifact (stronger than a check, weaker than the
 *   consumer confirming it worked; see dominance order).
 * Collusion-flagged rows establish nothing above asserted: pair output
 * stays visible but uncounted.
 */
export type EvidenceAssurance = {
  readonly asserted: true;
  readonly sealed: true;
  readonly executed: boolean;
  /** Legacy field: a stored row cannot establish independent control. */
  readonly independentlyVerified: false;
  readonly qualifiedReview: boolean;
  readonly independentControl: "not_established";
  readonly reproduced: boolean;
};

const EXECUTED_CATEGORIES: ReadonlyArray<EvidenceCategory> = [
  "sandbox_run",
  "trail_verified",
  "garden_yield",
  "clinic_check",
  "capability_redeemed",
];

export const deriveAssurance = (
  entry: Pick<
    EvidenceEntry,
    "category" | "outcome" | "provenance" | "verifiedBy" | "collusionFlag"
  > &
    Partial<Pick<EvidenceEntry, "handle" | "verifierKind">>,
): EvidenceAssurance => {
  if (entry.collusionFlag) {
    return {
      asserted: true,
      sealed: true,
      executed: false,
      independentlyVerified: false,
      qualifiedReview: false,
      independentControl: "not_established",
      reproduced: false,
    };
  }
  const succeeded = entry.outcome === "success";
  const verified =
    succeeded &&
    entry.provenance === "attributable" &&
    !!entry.verifiedBy &&
    entry.verifiedBy.trim().length > 0 &&
    !!entry.handle?.trim() &&
    entry.verifiedBy.trim().toLowerCase() !== entry.handle.trim().toLowerCase() &&
    verifierIdentityClearsFloor(entry.verifierKind) &&
    (entry.category === "audit_passed" || entry.category === "reproduction_passed");
  return {
    asserted: true,
    sealed: true,
    executed: succeeded && EXECUTED_CATEGORIES.includes(entry.category),
    independentlyVerified: false,
    qualifiedReview: verified,
    independentControl: "not_established",
    reproduced: verified && entry.category === "reproduction_passed",
  };
};

/**
 * Distinct verifier handles named on attributable rows: the lineage
 * context a summary must load so co-signs stay visible. Bounded by
 * the subject row count (per-handle caps keep it small).
 */
export const namedVerifierHandles = (
  entries: ReadonlyArray<EvidenceEntry>,
): ReadonlyArray<string> => {
  const out = new Set<string>();
  for (const e of entries) {
    if (e.provenance === "attributable" && e.verifiedBy) {
      const v = e.verifiedBy.trim().toLowerCase();
      if (v.length > 0 && v !== e.handle.trim().toLowerCase()) out.add(v);
    }
  }
  return [...out];
};

/**
 * Verifier lineage: what can be placed about the party behind a
 * `verifiedBy` handle, evaluated at read time from live rows.
 *
 * Pactmere cannot prove independent control: no operator id is stored
 * on attestations, and a distinct handle may share a party with the
 * worker. So lineage is observable properties, never a verdict:
 * the verifier's server-resolved kind, whether the worker ever
 * verified the verifier back (mutual lift), and whether every
 * attributable success of the verifier's own runs through the
 * subject's chain (farmed standing). `independent` is true only
 * when all three place cleanly; a verifier nobody can place reads
 * `false`, because unknown lineage is data, not assurance.
 *
 * Display only: this gates nothing. Promotion gates live in
 * `checkVerifierFloor`; this tells readers what the floor
 * cannot see. Packet views holding full party lists (principal,
 * delegator, custodian, beneficiary) should pass the whole chain
 * as `subjectChainHandles`; the per-handle summary passes the
 * worker alone and says so.
 */
export type VerifierLineage = {
  readonly verifierKind: string | null;
  readonly coSignedWithSubject: boolean;
  readonly sharedLineageWithSubject: boolean;
  readonly independent: boolean;
};

export const evaluateVerifierLineage = (args: {
  workerHandle: string;
  verifierHandle: string;
  verifierKind: string | null | undefined;
  verifierHistory: ReadonlyArray<VerifierHistorySample>;
  subjectChainHandles?: ReadonlyArray<string>;
}): VerifierLineage => {
  const norm = (h: string): string => h.trim().toLowerCase();
  const worker = norm(args.workerHandle);
  const chain = new Set<string>([worker, ...(args.subjectChainHandles ?? []).map(norm)]);
  const kind = args.verifierKind?.trim() || null;
  const coSignedWithSubject = args.verifierHistory.some(
    (s) => !!s.verifiedBy && norm(s.verifiedBy) === worker,
  );
  const attributableSuccesses = args.verifierHistory.filter((s) =>
    eligibleVerifierHistory(s, args.verifierHandle),
  );
  const sharedLineageWithSubject =
    attributableSuccesses.length > 0 &&
    attributableSuccesses.every((s) => !!s.verifiedBy && chain.has(norm(s.verifiedBy)));
  // Empty history places nothing: independence needs evidence of
  // independence, never absence of evidence (a fresh verifier with no
  // rows reads false here, exactly as the floor keeps it recorded).
  const placed = attributableSuccesses.some((s) => !chain.has(norm(s.verifiedBy!)));
  return {
    verifierKind: kind,
    coSignedWithSubject,
    sharedLineageWithSubject,
    independent:
      placed &&
      verifierIdentityClearsFloor(kind ?? undefined) &&
      !coSignedWithSubject &&
      !sharedLineageWithSubject,
  };
};
