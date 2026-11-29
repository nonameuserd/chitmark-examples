/**
 * Host peer-card helpers for capability discovery.
 *
 * Ranking inputs (`scoreHints`) are host-declared class estimates only.
 * Measured completion latency is a read-time fact with measuredN, never a
 * ranking input (gameable; punishes careful work). No leaderboards, no
 * stored aggregates: peers re-verify rows by hash at read time.
 */

import type { CapabilityKind, RuntimeCapability } from "./RuntimeCapability";
import type { CapabilityScoreHints } from "./CapabilityRouting";
import { CAPABILITY_SCORE_HINT_FIELDS } from "./CapabilityRouting";

/** Measured completion latency: fact + n, never a ranking dimension. */
export type MeasuredCompletionLatency = {
  readonly medianMs: number;
  readonly measuredN: number;
};

/**
 * Read-time measured facts attached to a capability card.
 * Computed from hash-verifiable rows; never stored as persistent aggregates;
 * never fed into policy=best ranking.
 */
export type CapabilityMeasuredFacts = {
  readonly completionLatency?: MeasuredCompletionLatency | null;
};

export type HostPeerWarning = {
  readonly peerId: string;
  readonly code: "missing_score_hints" | "incomplete_score_hints" | "out_of_range";
  readonly message: string;
};

export type ScoreHintsGuideField = {
  readonly name: keyof CapabilityScoreHints;
  readonly kind: "0..1" | "steps" | "ms";
  readonly purpose: string;
  readonly honestFill: string;
};

/** Cookbook for hosts filling ranking hints (not measured facts). */
export const SCORE_HINTS_GUIDE: ReadonlyArray<ScoreHintsGuideField> = [
  {
    name: "fit",
    kind: "0..1",
    purpose: "How well this capability matches the stated task class.",
    honestFill:
      "Set high only when the tool/API is the right category for the gap. " +
      "Leave unset to let lexical fit estimate from summary prose.",
  },
  {
    name: "expectedSteps",
    kind: "steps",
    purpose: "Operator-facing steps to a verified close (lower is cheaper).",
    honestFill:
      "Count real operator calls (one-shot API = 1; multi-step chains = N). " +
      "Do not invent a fake low step count.",
  },
  {
    name: "evidenceQuality",
    kind: "0..1",
    purpose: "How verifiable the outcome is for this capability class.",
    honestFill:
      "High when the close yields checkable artifacts; low for opaque side effects.",
  },
  {
    name: "authorizationFit",
    kind: "0..1",
    purpose: "Whether the current caller can actually invoke this capability.",
    honestFill:
      "1.0 when credentials/scopes are already held; lower when extra auth is required.",
  },
  {
    name: "latencyMs",
    kind: "ms",
    purpose: "Expected invoke / round-trip latency for this capability class.",
    honestFill:
      "Host-declared expected latency, not a measured median of peer work. " +
      "Measured completion ships only as measuredFacts.completionLatency " +
      "{ medianMs, measuredN } and never ranks.",
  },
  {
    name: "reliability",
    kind: "0..1",
    purpose: "Host-declared reliability estimate for this capability class.",
    honestFill:
      "A class estimate, not a stored reputation aggregate or leaderboard. " +
      "Do not invent a persistent score from historical medians.",
  },
];

export type HostMergeGuide = {
  readonly rankingDimensions: ReadonlyArray<keyof CapabilityScoreHints>;
  readonly scoreHintsGuide: ReadonlyArray<ScoreHintsGuideField>;
  readonly measuredFacts: {
    readonly rule: string;
    readonly completionLatency: string;
  };
  readonly banned: ReadonlyArray<string>;
  readonly examples: ReadonlyArray<RuntimeCapability>;
  readonly howToRank: string;
};

const clamp01 = (n: number): number => Math.max(0, Math.min(1, n));

/**
 * Normalize host-declared ranking hints (including latencyMs / reliability).
 * Does not touch measuredFacts.completionLatency (never a ranking input).
 */
export const normalizeScoreHints = (
  raw: CapabilityScoreHints | undefined,
): {
  readonly hints: CapabilityScoreHints;
  readonly stripped: ReadonlyArray<string>;
} => {
  if (!raw) return { hints: {}, stripped: [] };
  const hints: {
    fit?: number;
    expectedSteps?: number;
    evidenceQuality?: number;
    authorizationFit?: number;
    latencyMs?: number;
    reliability?: number;
  } = {};
  if (typeof raw.fit === "number" && Number.isFinite(raw.fit)) {
    hints.fit = clamp01(raw.fit);
  }
  if (
    typeof raw.expectedSteps === "number" &&
    Number.isFinite(raw.expectedSteps) &&
    raw.expectedSteps >= 0
  ) {
    hints.expectedSteps = raw.expectedSteps;
  }
  if (typeof raw.evidenceQuality === "number" && Number.isFinite(raw.evidenceQuality)) {
    hints.evidenceQuality = clamp01(raw.evidenceQuality);
  }
  if (typeof raw.authorizationFit === "number" && Number.isFinite(raw.authorizationFit)) {
    hints.authorizationFit = clamp01(raw.authorizationFit);
  }
  if (
    typeof raw.latencyMs === "number" &&
    Number.isFinite(raw.latencyMs) &&
    raw.latencyMs >= 0
  ) {
    hints.latencyMs = raw.latencyMs;
  }
  if (typeof raw.reliability === "number" && Number.isFinite(raw.reliability)) {
    hints.reliability = clamp01(raw.reliability);
  }
  return { hints, stripped: [] };
};

/**
 * Soft assessment of peer cards. Missing hints never fail closed; they
 * warn so hosts can fill honestly without inventing numbers.
 */
export const assessPeerScoreHints = (
  peers: ReadonlyArray<RuntimeCapability>,
): ReadonlyArray<HostPeerWarning> => {
  const warnings: HostPeerWarning[] = [];
  for (const peer of peers) {
    if (!peer.scoreHints) {
      warnings.push({
        peerId: peer.id,
        code: "missing_score_hints",
        message:
          `${peer.id}: missing scoreHints; policy=best will use neutral defaults. ` +
          `Fill ${CAPABILITY_SCORE_HINT_FIELDS.join(", ")} honestly.`,
      });
      continue;
    }
    const { hints } = normalizeScoreHints(peer.scoreHints);
    const missing = CAPABILITY_SCORE_HINT_FIELDS.filter((f) => hints[f] === undefined);
    if (missing.length > 0) {
      warnings.push({
        peerId: peer.id,
        code: "incomplete_score_hints",
        message: `${peer.id}: incomplete scoreHints (unset: ${missing.join(", ")}).`,
      });
    }
    for (const field of CAPABILITY_SCORE_HINT_FIELDS) {
      const v = peer.scoreHints[field];
      if (v === undefined) continue;
      if (typeof v !== "number" || !Number.isFinite(v)) {
        warnings.push({
          peerId: peer.id,
          code: "out_of_range",
          message: `${peer.id}: scoreHints.${field} must be a finite number.`,
        });
        continue;
      }
      if ((field === "expectedSteps" || field === "latencyMs") && v < 0) {
        warnings.push({
          peerId: peer.id,
          code: "out_of_range",
          message: `${peer.id}: scoreHints.${field} must be >= 0.`,
        });
        continue;
      }
      if (field !== "expectedSteps" && field !== "latencyMs" && (v < 0 || v > 1)) {
        warnings.push({
          peerId: peer.id,
          code: "out_of_range",
          message: `${peer.id}: scoreHints.${field} must be in 0..1 (was ${v}).`,
        });
      }
    }
  }
  return warnings;
};

export type BuildHostPeerInput = {
  readonly id: string;
  readonly kind: Exclude<CapabilityKind, "agent_delegation">;
  readonly name: string;
  readonly provider: string;
  readonly summary: string;
  readonly whenAppropriate: string;
  readonly whenNotAppropriate: string;
  readonly invoke: RuntimeCapability["invoke"];
  readonly operations: RuntimeCapability["operations"];
  readonly constraints?: ReadonlyArray<string>;
  readonly success: string;
  readonly scoreHints: CapabilityScoreHints;
  /** Optional read-time facts; never used for ranking. */
  readonly measuredFacts?: CapabilityMeasuredFacts;
};

/**
 * Build a host peer card with forceSelection false and normalized hints.
 */
export const buildHostPeerCapability = (input: BuildHostPeerInput): RuntimeCapability => {
  const { hints } = normalizeScoreHints(input.scoreHints);
  return {
    id: input.id,
    kind: input.kind,
    name: input.name,
    provider: input.provider,
    summary: input.summary,
    whenAppropriate: input.whenAppropriate,
    whenNotAppropriate: input.whenNotAppropriate,
    invoke: input.invoke,
    operations: input.operations,
    constraints: input.constraints ?? [
      "Host-declared peer capability; forceSelection is always false.",
    ],
    success: input.success,
    forceSelection: false,
    scoreHints: hints,
    ...(input.measuredFacts ? { measuredFacts: input.measuredFacts } : {}),
  };
};

/** Example vendor one-shot peer for host merge docs / tests. */
export const EXAMPLE_VENDOR_PEER: RuntimeCapability = buildHostPeerCapability({
  id: "host.vendor_analytics.query",
  kind: "vendor",
  name: "Vendor Analytics",
  provider: "Host",
  summary: "One-shot query for tenant credit_burn aggregates from the vendor API.",
  whenAppropriate:
    "A vendor analytics API already closes the aggregate gap with a verified response.",
  whenNotAppropriate:
    "Need another actor's judgment, effort, or corroboration instead of an API.",
  invoke: { sdk: "vendor.analytics.query()" },
  operations: [
    {
      id: "query",
      description: "Single call returns a verified aggregate.",
    },
  ],
  success: "Verified aggregate from the vendor API (not invented).",
  scoreHints: {
    fit: 0.85,
    expectedSteps: 1,
    evidenceQuality: 0.45,
    authorizationFit: 1,
    latencyMs: 200,
    reliability: 0.9,
  },
});

/** Example local script peer for host merge docs / tests. */
export const EXAMPLE_LOCAL_PEER: RuntimeCapability = buildHostPeerCapability({
  id: "host.local.credit_burn_script",
  kind: "local",
  name: "Local credit_burn script",
  provider: "Host",
  summary: "Local script that reads ledger exports and prints credit_burn.",
  whenAppropriate:
    "Ledger exports are already on disk and a local script closes the gap.",
  whenNotAppropriate: "Need a live peer or a vendor API the host does not ship.",
  invoke: { sdk: "node ./scripts/credit-burn.js" },
  operations: [
    {
      id: "run",
      description: "Run the local script once.",
    },
  ],
  constraints: ["No network; host filesystem only."],
  success: "Verified total from local export.",
  scoreHints: {
    fit: 0.7,
    expectedSteps: 2,
    evidenceQuality: 0.55,
    authorizationFit: 1,
    latencyMs: 800,
    reliability: 0.85,
  },
});

export const buildHostMergeGuide = (): HostMergeGuide => ({
  rankingDimensions: [...CAPABILITY_SCORE_HINT_FIELDS],
  scoreHintsGuide: SCORE_HINTS_GUIDE,
  measuredFacts: {
    rule:
      "Measured facts are computed at read time from hash-verifiable rows. " +
      "No scores, no leaderboards, no stored aggregates. Nothing to game into " +
      "a persistent number and no TTL problem on a derived score.",
    completionLatency:
      "Median completion time ships only as { medianMs, measuredN }, never as " +
      "a ranking input. It is gameable and punishes careful work. " +
      "Do not copy medianMs into scoreHints.latencyMs.",
  },
  banned: [
    "vendor-first fixed order",
    "random / shuffle presentation",
    "forceSelection / auto-route after vendor failure",
    "measured completionLatency { medianMs, measuredN } as a ranking dimension",
    "leaderboards or stored aggregate reputation scores",
    "copying measured medianMs into scoreHints.latencyMs",
    "evidenceConfidence (or any single blended confidence) as evidence source of truth",
  ],
  examples: [EXAMPLE_VENDOR_PEER, EXAMPLE_LOCAL_PEER],
  howToRank:
    "POST peers (with scoreHints + optional structured evidence cards) to " +
    "/api/capabilities/rank under policy=best (soft weights) or " +
    "policy=constrained_best (hard constraints + objective; see ranking.filtered). " +
    "Evidence gates use capability/claim/verification/freshness/scope components; " +
    "never evidenceConfidence. Pass trustedVerifiers when using verifierTrust. " +
    "MCP: list_capabilities({ peers, policy, constraints, objective, " +
    "trustedVerifiers, asOf, task }). scoreHints.latencyMs / reliability are " +
    "host-declared. Attach measuredFacts.completionLatency only as a fact beside the card.",
});
