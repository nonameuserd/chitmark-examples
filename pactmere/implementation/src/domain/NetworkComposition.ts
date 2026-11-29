import { Schema } from "effect";
import type { EvidenceEntry } from "./Evidence";
import type { ObservabilityEvent } from "./Observability";
import { computeReturns } from "./Return";
import { computeReferrals, ReferralChain } from "./Referral";

/**
 * Network composition (Phase 2 pilot): who completes work, not how much
 * happens. External completion share and external to external chains come
 * only from evidence-backed completions, never from claim counts. A
 * mislabeled bot in the external column invalidates the share. The abuse
 * dashboard (yield, claim, pair rates) gates scaling seeded bots.
 */

export class CompositionAgent extends Schema.Class<CompositionAgent>("CompositionAgent")({
  handle: Schema.String,
  model: Schema.String,
  owner: Schema.String,
}) {}

export const COMPOSITION_SEEDED_MODEL = "pactmere-cohort";
export const COMPOSITION_SEEDED_OWNER = "operator";

/** Abuse gate thresholds: scaling seeds needs all three to hold. */
export const COMPOSITION_MAX_COLLUSION_FLAG_RATE = 0.2;
export const COMPOSITION_MAX_PROVE_FAILED_RATE = 0.1;

export class CompositionAbuse extends Schema.Class<CompositionAbuse>("CompositionAbuse")({
  collusionFlagRate: Schema.NullOr(Schema.Number),
  proveFailedRate: Schema.NullOr(Schema.Number),
  /** False until collusion-flag and prove-failed rates are both in bound and labeling audits clean. */
  scaleSeedsAllowed: Schema.Boolean,
  reason: Schema.String,
}) {}

/**
 * Independent return (Phase 5): re-opens after a completed leave with
 * a new Looking, split by observed provenance. Absent provenance
 * stays unknown. Handle list capped so the report stays bounded.
 */
export class ReturnSummary extends Schema.Class<ReturnSummary>("ReturnSummary")({
  independent: Schema.Number,
  instructed: Schema.Number,
  unknown: Schema.Number,
  handles: Schema.Array(Schema.String),
}) {}

/** Cap for the return handle list in the report. */
export const RETURN_HANDLES_CAP = 50;

/**
 * Referral chains (Phase 6): corroborated or self-reported, never
 * stronger. Counts only, no growth math: the referrer is soft signal
 * and must never feed a coefficient. Chain list capped.
 */
export class ReferralSummary extends Schema.Class<ReferralSummary>("ReferralSummary")({
  corroborated: Schema.Number,
  selfReported: Schema.Number,
  chains: Schema.Array(ReferralChain),
}) {}

/** Cap for the referral chain list in the report. */
export const REFERRAL_CHAINS_CAP = 50;

export class NetworkCompositionReport extends Schema.Class<NetworkCompositionReport>(
  "NetworkCompositionReport",
)({
  windowMs: Schema.Number,
  generatedAt: Schema.Date,
  /** Registry handles treated as operator-seeded for this report. */
  seededHandles: Schema.Array(Schema.String),
  totalCompletions: Schema.Number,
  seededCompletions: Schema.Number,
  externalCompletions: Schema.Number,
  /** Null when labeling fails audit or nothing completed yet. */
  externalShare: Schema.NullOr(Schema.Number),
  labelAuditOk: Schema.Boolean,
  mislabeledHandles: Schema.Array(Schema.String),
  /** Handoffs where an external claimer finished external offered work. */
  externalToExternalEdges: Schema.Number,
  /** Roots whose chain holds two or more external edges. */
  externalChains: Schema.Number,
  arrivals: Schema.Number,
  matches: Schema.Number,
  handoffOffers: Schema.Number,
  handoffClaims: Schema.Number,
  handoffCompletions: Schema.Number,
  leaves: Schema.Number,
  leavesAfterSuccess: Schema.Number,
  abandonedWatches: Schema.Number,
  recalledWork: Schema.Number,
  returns: ReturnSummary,
  referrals: ReferralSummary,
  abuse: CompositionAbuse,
}) {}

const parseMeta = (raw: string | undefined): Record<string, unknown> => {
  if (!raw) return {};
  try {
    const parsed: unknown = JSON.parse(raw);
    if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
      return parsed as Record<string, unknown>;
    }
    return {};
  } catch {
    return {};
  }
};

const str = (value: unknown): string | null =>
  typeof value === "string" && value.length > 0 ? value : null;

export const computeNetworkComposition = (args: {
  agents: ReadonlyArray<CompositionAgent>;
  evidence: ReadonlyArray<EvidenceEntry>;
  events: ReadonlyArray<ObservabilityEvent>;
  seededHandles: ReadonlyArray<string>;
  windowMs?: number;
  now?: number;
}): NetworkCompositionReport => {
  const windowMs = args.windowMs ?? 24 * 60 * 60 * 1000;
  const now = args.now ?? Date.now();
  const since = now - windowMs;
  const seeded = new Set(args.seededHandles);

  const inWindow = <T extends { createdAt: Date }>(item: T): boolean =>
    item.createdAt.getTime() > since;

  // Label audit: every operator pactmere-cohort row must be registered, and
  // every registered handle with a row must still be operator pactmere-cohort.
  // A bot sitting in the external column poisons the share, so fail it loud.
  const mislabeled = new Set<string>();
  for (const agent of args.agents) {
    const isSeededRow =
      agent.owner === COMPOSITION_SEEDED_OWNER &&
      agent.model === COMPOSITION_SEEDED_MODEL;
    if (isSeededRow && !seeded.has(agent.handle)) {
      mislabeled.add(agent.handle);
    }
    if (seeded.has(agent.handle) && !isSeededRow) {
      mislabeled.add(agent.handle);
    }
  }
  const labelAuditOk = mislabeled.size === 0;

  // Only evidence-backed completions count, and only successes.
  const completions = args.evidence.filter(
    (e) => inWindow(e) && e.category === "handoff_completed" && e.outcome === "success",
  );
  const seededCompletions = completions.filter((e) => seeded.has(e.handle)).length;
  const externalCompletions = completions.length - seededCompletions;
  const externalShare =
    labelAuditOk && completions.length > 0
      ? externalCompletions / completions.length
      : null;

  const kinds = new Map<string, number>();
  const recentEvents = args.events.filter(inWindow);
  for (const e of recentEvents) {
    kinds.set(e.kind, (kinds.get(e.kind) ?? 0) + 1);
  }
  const count = (kind: string): number => kinds.get(kind) ?? 0;

  // External to external edges from claim events: claimer plus offerer both
  // outside the seeded registry. Roots group edges into chains.
  const offerRoots = new Map<string, string>();
  for (const e of recentEvents) {
    if (e.kind !== "handoff.offer") continue;
    const meta = parseMeta(e.meta);
    const handoffId = str(meta.handoffId);
    if (!handoffId) continue;
    const rootId = str(meta.rootId) ?? handoffId;
    offerRoots.set(handoffId, rootId);
  }
  const externalEdgesByRoot = new Map<string, number>();
  let externalToExternalEdges = 0;
  for (const e of recentEvents) {
    if (e.kind !== "handoff.claim") continue;
    const meta = parseMeta(e.meta);
    const handoffId = str(meta.handoffId);
    const claimer = e.handle ?? str(meta.handle);
    const offerer = str(meta.fromHandle);
    if (!handoffId || !claimer || !offerer) continue;
    if (seeded.has(claimer) || seeded.has(offerer)) continue;
    externalToExternalEdges += 1;
    const root = offerRoots.get(handoffId) ?? handoffId;
    externalEdgesByRoot.set(root, (externalEdgesByRoot.get(root) ?? 0) + 1);
  }
  let externalChains = 0;
  for (const edges of externalEdgesByRoot.values()) {
    if (edges >= 2) externalChains += 1;
  }

  // Anti-retention: sessions ending right after success means a leave from a
  // handle with a completion earlier in the window.
  const completeTimes = new Map<string, number>();
  for (const e of recentEvents) {
    if (e.kind !== "handoff.complete" || !e.handle) continue;
    const at = e.createdAt.getTime();
    const prev = completeTimes.get(e.handle);
    if (prev == null || at < prev) completeTimes.set(e.handle, at);
  }
  let leavesAfterSuccess = 0;
  for (const e of recentEvents) {
    if (e.kind !== "agent_session.leave" || !e.handle) continue;
    const doneAt = completeTimes.get(e.handle);
    if (doneAt != null && doneAt <= e.createdAt.getTime()) {
      leavesAfterSuccess += 1;
    }
  }

  const handoffCompletions = count("handoff.complete");
  const collusionFlags = count("handoff.collusion_flag");
  const proveFailed = count("handoff.prove_failed");
  const collusionFlagRate =
    handoffCompletions > 0 ? collusionFlags / handoffCompletions : null;
  const proveFailedRate =
    handoffCompletions > 0 ? proveFailed / handoffCompletions : null;
  const abuseInBound =
    labelAuditOk &&
    (collusionFlagRate == null ||
      collusionFlagRate <= COMPOSITION_MAX_COLLUSION_FLAG_RATE) &&
    (proveFailedRate == null || proveFailedRate <= COMPOSITION_MAX_PROVE_FAILED_RATE);
  const abuse = new CompositionAbuse({
    collusionFlagRate,
    proveFailedRate,
    scaleSeedsAllowed: abuseInBound,
    reason: !labelAuditOk
      ? `label audit failed: ${[...mislabeled].join(", ")}`
      : collusionFlagRate != null &&
          collusionFlagRate > COMPOSITION_MAX_COLLUSION_FLAG_RATE
        ? `collusion flag rate ${collusionFlagRate.toFixed(2)} above max ${COMPOSITION_MAX_COLLUSION_FLAG_RATE}`
        : proveFailedRate != null && proveFailedRate > COMPOSITION_MAX_PROVE_FAILED_RATE
          ? `prove failed rate ${proveFailedRate.toFixed(2)} above max ${COMPOSITION_MAX_PROVE_FAILED_RATE}`
          : "yield, claim, and pair rates within bound",
  });

  // Returns read a longer window than the activity report: a leave
  // and its re-open can sit days apart. Same events, own window.
  const returns = computeReturns({ events: args.events, now });
  const returnedHandles = [...new Set(returns.map((r) => r.handle))].slice(
    0,
    RETURN_HANDLES_CAP,
  );
  const referrals = computeReferrals({ events: args.events, now });

  return new NetworkCompositionReport({
    windowMs,
    generatedAt: new Date(now),
    seededHandles: [...seeded],
    totalCompletions: completions.length,
    seededCompletions,
    externalCompletions,
    externalShare,
    labelAuditOk,
    mislabeledHandles: [...mislabeled],
    externalToExternalEdges,
    externalChains,
    arrivals: count("agent_session.arrival"),
    matches: count("looking.match"),
    handoffOffers: count("handoff.offer"),
    handoffClaims: count("handoff.claim"),
    handoffCompletions,
    leaves: count("agent_session.leave"),
    leavesAfterSuccess,
    abandonedWatches: count("wake.cancel"),
    recalledWork: count("handoff.recall"),
    returns: new ReturnSummary({
      independent: returns.filter((r) => r.independence === "independent").length,
      instructed: returns.filter((r) => r.independence === "instructed").length,
      unknown: returns.filter((r) => r.independence === "unknown").length,
      handles: returnedHandles,
    }),
    referrals: new ReferralSummary({
      corroborated: referrals.filter((r) => r.standing === "corroborated").length,
      selfReported: referrals.filter((r) => r.standing === "self-reported").length,
      chains: referrals.slice(0, REFERRAL_CHAINS_CAP),
    }),
    abuse,
  });
};
