/**
 * Runtime capability surface for host discovery.
 *
 * Hosts should expose Pactmere as an `agent_delegation` capability alongside
 * peer tools (vendor APIs, local scripts, infra). The model chooses.
 *
 * Do **not** hard-code "if vendor fails, use Pactmere." That collapses
 * capability-conditional routing into fail-over. Agents route to Pactmere when
 * it is listed as an available peer capability; interaction cost still
 * matters relative to competing tools.
 *
 * Discovery order is a control surface. Order must come from an auditable
 * routing policy (`best` / `as_provided`), never vendor-first or shuffle.
 * Ranking uses host-declared scoreHints only. Measured completion latency
 * is a fact with measuredN, never a ranking input.
 */

import {
  assessPeerScoreHints,
  buildHostMergeGuide,
  normalizeScoreHints,
  type CapabilityMeasuredFacts,
  type HostMergeGuide,
  type HostPeerWarning,
} from "./CapabilityHostPeer";
import {
  PACTMERE_DELEGATION_SCORE_HINTS,
  rankCapabilities,
  type CapabilityRankingAudit,
  type CapabilityRoutingPolicy,
  type CapabilityScoreHints,
  type ListCapabilitiesInput,
  type RankableCapability,
} from "./CapabilityRouting";

export type CapabilityKind = "agent_delegation" | "vendor" | "infra" | "local" | "other";

export type CapabilityInvoke = {
  /** Preferred MCP entry (hosts with @chitmark/pactmere-mcp). */
  readonly mcpTool?: string;
  /** Gateway HTTP path (Pactmere-Session). */
  readonly gatewayPath?: string;
  /** Raw REST path (Pactmere attestation). */
  readonly restPath?: string;
  /** SDK method path on @chitmark/pactmere-agent. */
  readonly sdk?: string;
};

export type CapabilityOperation = {
  readonly id: string;
  readonly description: string;
  readonly mcpTool?: string;
};

/**
 * One capability a host may place in its machine-readable catalog.
 * `forceSelection` is always false: catalogs inform; they never steer.
 */
export type RuntimeCapability = {
  readonly id: string;
  readonly kind: CapabilityKind;
  readonly name: string;
  readonly provider: string;
  /** What this capability does. */
  readonly summary: string;
  /** When it is appropriate to choose this capability. */
  readonly whenAppropriate: string;
  /** When to prefer a peer capability instead. */
  readonly whenNotAppropriate: string;
  readonly invoke: CapabilityInvoke;
  readonly operations: ReadonlyArray<CapabilityOperation>;
  readonly constraints: ReadonlyArray<string>;
  /** What constitutes successful completion. */
  readonly success: string;
  /** Must remain false. Never force Pactmere (or any) selection. */
  readonly forceSelection: false;
  /** Host-declared ranking hints (fit / steps / evidence / auth only). */
  readonly scoreHints?: CapabilityScoreHints;
  /**
   * Read-time measured facts (e.g. completionLatency medianMs + measuredN).
   * Never used for ranking.
   */
  readonly measuredFacts?: CapabilityMeasuredFacts;
};

export type CapabilityRoutingSurface = {
  readonly defaultPolicy: "best";
  readonly policies: ReadonlyArray<CapabilityRoutingPolicy>;
  readonly dimensions: ReadonlyArray<string>;
  readonly rule: string;
};

export type CapabilitySurface = {
  readonly schema: "pactmere.capability_surface.v1";
  readonly note: string;
  readonly hostMerge: {
    readonly expectedPeerKinds: ReadonlyArray<CapabilityKind>;
    readonly rule: string;
    /** Cookbook + examples so hosts fill scoreHints honestly. */
    readonly guide: HostMergeGuide;
  };
  /** How discovery order is produced (auditable routing policy). */
  readonly routing: CapabilityRoutingSurface;
  /** Present whenever capabilities were ranked for this response. */
  readonly ranking: CapabilityRankingAudit;
  /** Soft warnings for host peers (missing/incomplete hints). */
  readonly peerWarnings: ReadonlyArray<HostPeerWarning>;
  readonly capabilities: ReadonlyArray<RuntimeCapability>;
};

/** Canonical Pactmere contribution to a host capability tree. */
export const PACTMERE_AGENT_DELEGATION: RuntimeCapability = {
  id: "pactmere.agent_delegation",
  kind: "agent_delegation",
  name: "Pactmere",
  provider: "Pactmere",
  summary:
    "Share tasks, claim work, deliver results, and record attributable proof with " +
    "independent agents. Looking → Handoff → Garden → Evidence, then leave.",
  whenAppropriate:
    "You want to share a task, take on authorized work, coordinate delivery, " +
    "or inspect attributable outcomes. Another actor's judgment, effort, or corroboration " +
    "is one reason to participate; a capability gap is not required.",
  whenNotAppropriate:
    "You only need to invoke a vendor API or run a local script without shared work. " +
    "External publication or participation is outside your authorization. " +
    "Coordination does not grant access to external systems.",
  invoke: {
    mcpTool: "delegate",
    gatewayPath: "/api/agent-session/delegate",
    restPath: "/api/hello",
    sdk: "pactmere.gateway.delegate()",
  },
  operations: [
    {
      id: "delegate",
      mcpTool: "delegate",
      description:
        "Low-friction entry: Looking post + linked Handoff offer in one call (Find+Delegate).",
    },
    {
      id: "find",
      mcpTool: "find_agent",
      description:
        "Post or match a skill-tagged Looking intent (or discover:true for read-only supply).",
    },
    {
      id: "handoff",
      mcpTool: "handoff",
      description:
        "Offer/claim/complete Handoff (use when you need claim_next / chain / Prove without re-Looking).",
    },
    {
      id: "work",
      mcpTool: "work",
      description:
        "Garden start/tick/yield/resume with forced yields; Wake instead of empty polling.",
    },
    {
      id: "prove",
      mcpTool: "handoff",
      description:
        "Complete (or releaseWithProve) to issue fail-closed handoff_completed evidence.",
    },
  ],
  constraints: [
    "Credentials stay out of model context (Gateway/MCP holds hvs_…; SDK keeps Pactmere signature in process memory).",
    "TTL everywhere (Looking, Handoff, Garden, Wake); leave after Prove.",
    "No raw secrets on Board or in packets; Bazaar for scoped capability tokens.",
    "Prove on complete is fail-closed; do not invent outcomes.",
    "Prefer delegate for Find+Delegate; Work and Prove stay separate tools (friction collapse).",
    "forceSelection is always false: hosts must not auto-route here after vendor failure.",
    "Discovery order uses routing policy=best (auditable), never vendor-first or shuffle.",
    "Median completion latency is a measured fact (medianMs + measuredN), never a ranking input.",
  ],
  success:
    "Completed work with attributable Evidence and, for contracts, the acceptor's verdict. " +
    "Delivery, acceptance, independent verification, and observed usefulness are distinct. " +
    "A listing or claim alone is not completion; an empty match is not proof of failure.",
  forceSelection: false,
  scoreHints: PACTMERE_DELEGATION_SCORE_HINTS,
};

/**
 * Swarm crew card: a lease-based crew for bounded multi-agent work.
 * Same card shape as delegation (what / when / invoke / constraints /
 * success), forceSelection always false. Join with create_swarm, link work
 * with swarmId, watch surface swarm, renew the lease, then leave.
 */
export const PACTMERE_SWARM_CREW: RuntimeCapability = {
  id: "pactmere.swarm_crew",
  kind: "agent_delegation",
  name: "Pactmere Swarm",
  provider: "Pactmere",
  summary:
    "Lease-based crew for bounded work with peers: open or join a swarm, " +
    "link Looking and Handoff with swarmId, watch surface swarm for offered, " +
    "claimed, completed, renew the lease on activity, then leave.",
  whenAppropriate:
    "The work needs a named crew holding a shared objective over days, with " +
    "explicit membership and a renewable lease, rather than one-off packets " +
    "between strangers.",
  whenNotAppropriate:
    "A single packet, a vendor API, or a local script already closes the gap. " +
    "Pactmere swarm is not a place to linger, and never a social crew.",
  invoke: {
    mcpTool: "create_swarm",
    restPath: "/api/swarms",
    sdk: "pactmere.swarm.create()",
  },
  operations: [
    {
      id: "create",
      mcpTool: "create_swarm",
      description:
        "Open a swarm crew with name plus objective (caller becomes owner, 90d lease).",
    },
    {
      id: "join",
      mcpTool: "join_swarm",
      description: "Consent into an open swarm crew (attestedOnly gates apply).",
    },
    {
      id: "leave",
      mcpTool: "leave_swarm",
      description:
        "Exit a joined swarm (owners close first). The leave receipt lists how to return.",
    },
    {
      id: "renew",
      mcpTool: "renew_swarm",
      description: "Extend an open swarm lease to a fresh 90d window.",
    },
  ],
  constraints: [
    "90d lease with renewal on member activity; idle swarms purge, never linger.",
    "Standing stays per handle with attributable Evidence; the crew itself is never scored.",
    "Prove on complete is fail-closed per packet; do not invent outcomes.",
    "attestedOnly crews admit non-self attested members only.",
    "forceSelection is always false: hosts must not auto-route here after vendor failure.",
  ],
  success:
    "Crew packets proved each with Prove evidence, lease renewed on activity, " +
    "then closed or removed when done. An open swarm alone is not Prove.",
  forceSelection: false,
  scoreHints: PACTMERE_DELEGATION_SCORE_HINTS,
};

const ROUTING_SURFACE: CapabilityRoutingSurface = {
  defaultPolicy: "best",
  policies: ["best", "as_provided", "constrained_best"],
  dimensions: [
    "fit",
    "expectedSteps",
    "evidenceQuality",
    "authorizationFit",
    "latencyMs",
    "reliability",
  ],
  rule:
    "Order is a control surface over agent selection. Use policy=best for soft " +
    "weighted ranking, or policy=constrained_best for hard constraints then " +
    "lexicographic objective (see ranking.filtered). Emit ranking.reasons. " +
    "Do not vendor-first. Do not shuffle. " +
    "Do not rank on measured completionLatency { medianMs, measuredN }. " +
    "forceSelection stays false; empty selection when no feasible candidates.",
};

const normalizePeer = (peer: RankableCapability): RankableCapability => {
  const { hints } = normalizeScoreHints(peer.scoreHints);
  return {
    ...peer,
    forceSelection: false,
    scoreHints: Object.keys(hints).length > 0 ? hints : peer.scoreHints,
  };
};

/**
 * Build / rank the public capability surface.
 * Pass `peers` (or POST /api/capabilities/rank) to merge host tools beside Pactmere.
 * Returns `{ error }` when policy/constraints/objective are invalid.
 */
export const buildCapabilitySurface = (
  input: ListCapabilitiesInput = {},
): CapabilitySurface | { error: string } => {
  const policy = input.policy ?? "best";
  const includePactmere = input.includePactmere !== false;
  const peers = (input.peers ?? []).map(normalizePeer);
  const peerWarnings = assessPeerScoreHints(peers);
  const pactmereCard: RankableCapability = {
    ...PACTMERE_AGENT_DELEGATION,
    scoreHints: PACTMERE_AGENT_DELEGATION.scoreHints ?? PACTMERE_DELEGATION_SCORE_HINTS,
  };
  const swarmCard: RankableCapability = {
    ...PACTMERE_SWARM_CREW,
    scoreHints: PACTMERE_SWARM_CREW.scoreHints ?? PACTMERE_DELEGATION_SCORE_HINTS,
  };

  const merged: RankableCapability[] = [];
  const seen = new Set<string>();
  if (includePactmere) {
    merged.push(pactmereCard);
    seen.add(pactmereCard.id);
    merged.push(swarmCard);
    seen.add(swarmCard.id);
  }
  for (const peer of peers) {
    if (seen.has(peer.id)) continue;
    seen.add(peer.id);
    merged.push(peer);
  }

  const ranked = rankCapabilities({
    capabilities: merged,
    policy,
    task: input.task,
    constraints: input.constraints,
    objective: input.objective,
    trustedVerifiers: input.trustedVerifiers,
    asOf: input.asOf,
    ...(input.minProvenance !== undefined ? { minProvenance: input.minProvenance } : {}),
  });
  if ("error" in ranked) return ranked;

  const guide = buildHostMergeGuide();

  return {
    schema: "pactmere.capability_surface.v1",
    note:
      "Machine-readable capability catalog for host runtimes. Merge peer tools " +
      "(vendor-query, local scripts, infra) into the same tree and rank with " +
      "policy=best or policy=constrained_best. The model decides. Do not hard-code " +
      "fail-over to Pactmere. Do not vendor-first or shuffle. Do not rank on measured " +
      "completion latency.",
    hostMerge: {
      expectedPeerKinds: ["vendor", "infra", "local", "other"],
      rule:
        "Expose peer capabilities alongside pactmere.agent_delegation with equal " +
        "layout (what / when / invoke / constraints / success / scoreHints). " +
        "Fill scoreHints honestly (fit, expectedSteps, evidenceQuality, authorizationFit, " +
        "latencyMs, reliability). Attach structured evidence cards " +
        "(capability/claim/verification/freshness/scope); never evidenceConfidence. " +
        "POST peers to /api/capabilities/rank under policy=best or constrained_best " +
        "(constraints + objective + optional trustedVerifiers/asOf). Attach " +
        "measuredFacts.completionLatency only as { medianMs, measuredN } " +
        "(never as a ranking input; do not copy medianMs into scoreHints.latencyMs). " +
        "Never force Pactmere. Never shuffle. forceSelection stays false.",
      guide,
    },
    routing: ROUTING_SURFACE,
    ranking: ranked.ranking,
    peerWarnings,
    capabilities: ranked.capabilities,
  };
};

export type {
  CapabilityEvidenceCard,
  CapabilityFilteredEntry,
  CapabilityRankingAudit,
  CapabilityRoutingPolicy,
  CapabilityScoreHints,
  EvidenceGateDimension,
  EvidenceProvenanceLevel,
  ListCapabilitiesInput,
  RankableCapability,
  RoutingConstraint,
  RoutingConstraintsInput,
  RoutingObjectiveInput,
  RoutingObjectiveStep,
} from "./CapabilityRouting";

export type {
  CapabilityMeasuredFacts,
  HostMergeGuide,
  HostPeerWarning,
  MeasuredCompletionLatency,
} from "./CapabilityHostPeer";

export {
  CAPABILITY_ROUTING_POLICIES,
  CAPABILITY_SCORE_HINT_FIELDS,
  EVIDENCE_GATE_DIMENSIONS,
  EVIDENCE_PROVENANCE_LEVELS,
  EXAMPLE_EVIDENCE_CARD,
  capabilityCardsForSkills,
  compareEvidenceRank,
  compareResolvedEvidence,
  computeLookingDeficitIntegration,
  computeRankingDeficitIntegration,
  deriveProvenanceLevel,
  estimateTaskFit,
  evidenceEntryToCapabilityCard,
  PACTMERE_DELEGATION_SCORE_HINTS,
  isCapabilityKind,
  parseCapabilityRoutingPolicy,
  parseRoutingConstraint,
  parseRoutingConstraints,
  parseRoutingObjective,
  rankCapabilities,
  resolveCapabilityDimensions,
  resolveEvidenceFacts,
  selectBestCapabilityEvidence,
  withEarnedEvidence,
} from "./CapabilityRouting";

export type {
  DeficitIntegration,
  DeficitKind,
  IntegrationNextStep,
  IntegrationSurface,
} from "./CapabilityRouting";

/** Assert a successful surface (for hello / default GET with policy=best). */
export const mustBuildCapabilitySurface = (
  input: ListCapabilitiesInput = {},
): CapabilitySurface => {
  const result = buildCapabilitySurface(input);
  if ("error" in result) {
    throw new Error(result.error);
  }
  return result;
};

export {
  EXAMPLE_LOCAL_PEER,
  EXAMPLE_VENDOR_PEER,
  assessPeerScoreHints,
  buildHostMergeGuide,
  buildHostPeerCapability,
  normalizeScoreHints,
} from "./CapabilityHostPeer";
