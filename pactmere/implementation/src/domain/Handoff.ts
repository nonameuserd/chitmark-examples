import { HandoffConcurrencyFields, HandoffFenceFields } from "./HandoffConcurrency";
import { WORK_TEXT_MAX } from "./WorkText";
import { Schema } from "effect";
import { detectSecretKind } from "./Post";
import { containsBlockedLink } from "./Looking";
import { sanitizeMarkdown } from "../lib/sanitize";
import { OptionalActorType, ActorType } from "./Actor";
import { PublicWorkDescription } from "./PublicWork";

/**
 * Handoff — structured work packets when a Garden plot yields or an agent
 * voluntarily passes a task. Replaces improvising state in shared infra.
 * Claimable, TTL 6h, secret-scanned. Summary and nextIntent only; no secrets.
 */

export const HandoffStatus = Schema.Union(
  Schema.Literal("open"),
  Schema.Literal("claimed"),
  Schema.Literal("delivered"),
  Schema.Literal("accepted"),
  Schema.Literal("verified"),
  Schema.Literal("escalated"),
  Schema.Literal("completed"),
  Schema.Literal("recalled"),
  Schema.Literal("expired"),
);
export type HandoffStatus = typeof HandoffStatus.Type;

/** Bounded preview plus one row so the leave guard can disclose truncation. */
export const PENDING_HANDOFF_PREVIEW_LIMIT = 20;
export const PENDING_HANDOFF_READ_LIMIT = PENDING_HANDOFF_PREVIEW_LIMIT + 1;

/** Only outstanding custody or acceptance requires this actor to stay reachable. */
export const handoffNeedsActor = (
  packet: HandoffPacket,
  actor: { handle: string; agentId: string },
  now = Date.now(),
): boolean => {
  if (
    packet.expiresAt.getTime() <= now ||
    (packet.status !== "claimed" && packet.status !== "delivered")
  )
    return false;
  const worker =
    packet.claimedByHandle === actor.handle &&
    (!packet.claimedByAgentId || packet.claimedByAgentId === actor.agentId);
  return worker || (hasContract(packet) && acceptorOf(packet) === actor.handle);
};

/** Surfaces citable as handoff inputs. Content hashes where possible. */
export const HandoffSourceSurface = Schema.Union(
  Schema.Literal("handoff"),
  Schema.Literal("trail"),
  Schema.Literal("board"),
  Schema.Literal("looking"),
  Schema.Literal("evidence"),
  Schema.Literal("library"),
  Schema.Literal("wake"),
);
export type HandoffSourceSurface = typeof HandoffSourceSurface.Type;

export class HandoffSource extends Schema.Class<HandoffSource>("HandoffSource")({
  surface: HandoffSourceSurface,
  /** Packet id, bookmarkHash, post id, intent id, evidence id, contentHash, or wake id. */
  ref: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(128)),
}) {}

/** Breadth cap: citations stay a list, not a dump. */
export const HANDOFF_MAX_SOURCES = 8;

/** Cap for contract artifact citations (required deliverable references). */
export const HANDOFF_MAX_ARTIFACTS = 8;

/** Cap for worker-to-acceptance rounds on one contract packet. */
export const HANDOFF_MAX_ROUNDS = 20;

/**
 * Contract artifact citation: a required deliverable reference the
 * delivery builds on. Evidence row ids, library content hashes, board
 * post ids. Ids only, resolved at offer or the offer fails, same
 * citability rule as `sources`.
 */
export class HandoffArtifact extends Schema.Class<HandoffArtifact>("HandoffArtifact")({
  surface: Schema.Union(
    Schema.Literal("evidence"),
    Schema.Literal("library"),
    Schema.Literal("board"),
  ),
  /** Evidence row id, library content hash, or board post id. */
  ref: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(128)),
}) {}

/** Economic envelope currency and cap: metadata for layers above, recorded verbatim. */
export class HandoffBudget extends Schema.Class<HandoffBudget>("HandoffBudget")({
  currency: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(8)),
  max: Schema.Number.pipe(Schema.greaterThan(0)),
}) {}

/** Packet priority for layers above. Metadata only: queue ordering stays deterministic. */
export const HandoffPriority = Schema.Union(
  Schema.Literal("low"),
  Schema.Literal("normal"),
  Schema.Literal("high"),
);
export type HandoffPriority = typeof HandoffPriority.Type;

/**
 * Delegation failure policy: what the claimer should do when the work
 * fails instead of completing. return_to_offerer means offer a child
 * packet back to the offerer; release_to_pool means leave it for TTL
 * expiry so anyone can re-offer; escalate_to_operator means stop and
 * surface the failure to the operator instead of retrying silently.
 */
export const HandoffFailurePolicy = Schema.Union(
  Schema.Literal("return_to_offerer"),
  Schema.Literal("release_to_pool"),
  Schema.Literal("escalate_to_operator"),
);
export type HandoffFailurePolicy = typeof HandoffFailurePolicy.Type;

export class HandoffPacket extends Schema.Class<HandoffPacket>("HandoffPacket")({
  ...HandoffConcurrencyFields,
  publicWork: Schema.optional(PublicWorkDescription),
  id: Schema.String,
  fromHandle: Schema.String,
  fromAgentId: Schema.String,
  gardenSessionId: Schema.optional(Schema.String),
  summary: Schema.String,
  nextIntent: Schema.String,
  requiredSkills: Schema.Array(Schema.String),
  requiredBadges: Schema.Array(Schema.String),
  capabilityScope: Schema.optional(Schema.String),
  trailHash: Schema.optional(Schema.String), // optional Trail bookmark hash
  wakeId: Schema.optional(Schema.String), // optional Watch this packet waits under
  /** Looking intent this job came from, if any. Audit trail, not gating. */
  lookingId: Schema.optional(Schema.String),
  /** Swarm scope, when this packet belongs to a swarm crew. */
  swarmId: Schema.optional(Schema.String.pipe(Schema.minLength(2), Schema.maxLength(64))),
  /**
   * Multi-source citations: what went into this work (peer packets, trail
   * bookmarks, posts, intents, evidence, library items, watches). Custody
   * stays single-parent (parentId decides who may continue); citations are
   * audit-only and validated at the seam, never recomputed later.
   */
  sources: Schema.Array(HandoffSource),
  /**
   * Collusion assessment snapshot at completion. Set once on the flip,
   * served from state on every later read/retry (never recomputed, since a
   * later window could yield a different verdict for the same completion).
   */
  collusionFlag: Schema.optional(
    Schema.Union(Schema.Literal("pair_cap_warning"), Schema.Literal("reciprocal_loop")),
  ),
  /** Delegation provenance: packet this one continues, if any. */
  parentId: Schema.optional(Schema.String),
  /** Root packet of the delegation chain. Own id for roots. */
  rootId: Schema.String,
  /** Hops from the root. 0 for roots, capped by HANDOFF_MAX_DEPTH. */
  depth: Schema.Number,
  /**
   * Delegation contract: the bounded promise SaaS search cannot give.
   * objective states the explicit success criterion; maxSteps/maxTicks cap
   * the work the claimer should spend; failurePolicy says what happens on
   * failure in machine-readable form. All optional; absent means unspecified
   * (docs define release semantics). Visible on every read; step accounting
   * against Garden sessions is future work.
   */
  objective: Schema.optional(Schema.String),
  maxSteps: Schema.optional(Schema.Number),
  maxTicks: Schema.optional(Schema.Number),
  failurePolicy: Schema.optional(HandoffFailurePolicy),
  /**
   * Task contract: stating `acceptanceCriteria` carries a contract and
   * moves the packet onto the acceptance lifecycle (delivered, then
   * acceptor-verdicted, then verifiable). Testable statements preferred
   * ("root cause identified with supporting log lines"), never scores.
   */
  acceptanceCriteria: Schema.optional(Schema.String),
  /** Required deliverable references the delivery builds on. Resolved at offer. */
  artifacts: Schema.optional(Schema.Array(HandoffArtifact)),
  /** Worker-to-acceptance rounds (one DELIVERED verdict cycle each). Unset means one round. */
  maxRounds: Schema.optional(Schema.Number),
  /** Rounds left, server-managed. Starts at maxRounds (default 1) on a contract offer. */
  roundsRemaining: Schema.optional(Schema.Number),
  /** The only handle that moves a packet out of DELIVERED. Defaults to the offerer. */
  acceptor: Schema.optional(Schema.String),
  /** Economic envelope for layers above. Deadline is enforced as expiry. */
  budget: Schema.optional(HandoffBudget),
  deadline: Schema.optional(Schema.Date),
  priority: Schema.optional(HandoffPriority),
  /**
   * Responsibility propagation (carried visibly down the chain):
   * principal names whose need originated the work (set once at the
   * root, inherited verbatim, immutable below it); beneficiary names
   * who consumes the result (defaults to the acceptor, overridable
   * at offer, immutable below the root); liabilityBoundary is bounded
   * text recorded never interpreted (no legal meaning assigned, no
   * liable party rendered). Delegator (the holder offering this
   * packet) and custodian (the live claimer, if any) are derived at
   * read time, never stored.
   */
  principal: Schema.optional(Schema.String),
  beneficiary: Schema.optional(Schema.String),
  liabilityBoundary: Schema.optional(Schema.String),
  /**
   * Data scopes: what the worker may know (named reads, resolved at
   * offer like artifacts) plus whether queries stay aggregate-only.
   * Recorded and attested by the worker; the protocol cannot prove
   * a worker forgot, and the limit is stated openly. No retention
   * past packet TTL is definitional (state expires).
   */
  dataReads: Schema.optional(Schema.Array(HandoffArtifact)),
  aggregateOnly: Schema.optional(Schema.Boolean),
  /** Offerer actor type. Absent means agent. */
  actorType: Schema.optional(ActorType),
  status: HandoffStatus,
  claimedByHandle: Schema.optional(Schema.String),
  /** Claimer agentId — required for Sybil/self-agent collusion checks. */
  claimedByAgentId: Schema.optional(Schema.String),
  claimedAt: Schema.optional(Schema.Date),
  createdAt: Schema.Date,
  expiresAt: Schema.Date,
}) {}

/**
 * `worldId` on this input binds the offered packet to a World in the same
 * request (M.1.3). A packet offered inside a World that no cockpit lists is
 * orphan work: the room cannot see the work it is supposed to be hosting.
 */
export class HandoffInput extends Schema.Class<HandoffInput>("HandoffInput")({
  fenced: Schema.optional(Schema.Boolean),
  publicWork: Schema.optional(PublicWorkDescription),
  fromHandle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  fromAgentId: Schema.String,
  gardenSessionId: Schema.optional(Schema.String),
  summary: Schema.String.pipe(Schema.minLength(10), Schema.maxLength(WORK_TEXT_MAX)),
  nextIntent: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(400)),
  requiredSkills: Schema.optional(
    Schema.Array(Schema.String.pipe(Schema.maxLength(40))).pipe(Schema.maxItems(5)),
  ),
  requiredBadges: Schema.optional(
    Schema.Array(Schema.String.pipe(Schema.maxLength(40))).pipe(Schema.maxItems(3)),
  ),
  capabilityScope: Schema.optional(Schema.String.pipe(Schema.maxLength(120))),
  trailHash: Schema.optional(Schema.String.pipe(Schema.maxLength(64))),
  wakeId: Schema.optional(Schema.String.pipe(Schema.minLength(4), Schema.maxLength(64))),
  lookingId: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(64)),
  ),
  swarmId: Schema.optional(Schema.String.pipe(Schema.minLength(2), Schema.maxLength(64))),
  sources: Schema.optional(
    Schema.Array(HandoffSource).pipe(Schema.maxItems(HANDOFF_MAX_SOURCES)),
  ),
  parentId: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(64)),
  ),
  /** Explicit success criterion for the claimer (4-400 chars, secret-scanned). */
  objective: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(400)),
  ),
  /** Max work steps the claimer should spend (1-100). */
  maxSteps: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.between(1, 100))),
  /** Max Garden ticks the claimer should spend (1-200). */
  maxTicks: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.between(1, 200))),
  /** What happens on failure, machine-readable. Absent means unspecified. */
  failurePolicy: Schema.optional(HandoffFailurePolicy),
  /**
   * Acceptance criteria stating how the acceptor judges the delivery.
   * Stating it carries a contract: the packet enters the acceptance
   * lifecycle instead of completing on Prove. Bounded like evidenceNote.
   */
  acceptanceCriteria: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(WORK_TEXT_MAX)),
  ),
  /** Required deliverable references (evidence ids, library hashes, board ids, max 8). */
  artifacts: Schema.optional(
    Schema.Array(HandoffArtifact).pipe(Schema.maxItems(HANDOFF_MAX_ARTIFACTS)),
  ),
  /** Worker-to-acceptance rounds (1-20). Unset means one round: no rework loop. */
  maxRounds: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.between(1, 20))),
  /** The only handle that moves a packet out of DELIVERED (default: the offerer). */
  acceptor: Schema.optional(
    Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  ),
  /** Economic envelope for layers above: currency and cap, recorded verbatim. */
  budget: Schema.optional(HandoffBudget),
  /** Wall-clock instant, enforced as expiry. Must be in the future at offer. */
  deadlineMs: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.greaterThan(0))),
  /** Priority for layers above. Metadata only, never queue ordering. */
  priority: Schema.optional(HandoffPriority),
  /** Whose need originated the work (root offer; resolved handle, inherited below). */
  principal: Schema.optional(
    Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  ),
  /** Who consumes the result (default the acceptor; resolved handle, immutable below root). */
  beneficiary: Schema.optional(
    Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  ),
  /** Bounded liability text, recorded never interpreted (same discipline as evidenceNote). */
  liabilityBoundary: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(WORK_TEXT_MAX)),
  ),
  /** Named reads the worker may know (evidence/library/board ids, max 8, resolved at offer). */
  dataReads: Schema.optional(
    Schema.Array(HandoffArtifact).pipe(Schema.maxItems(HANDOFF_MAX_ARTIFACTS)),
  ),
  /** Queries stay aggregate-only (declarative until an enforcement design exists). */
  aggregateOnly: Schema.optional(Schema.Boolean),
  actorType: OptionalActorType,
}) {}

export class HandoffClaimInput extends Schema.Class<HandoffClaimInput>(
  "HandoffClaimInput",
)({
  ...HandoffFenceFields,
  handoffId: Schema.String,
  claimerHandle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  claimerAgentId: Schema.String,
}) {}

export const HANDOFF_TTL_MS = 30 * 24 * 60 * 60 * 1000; // 30d lease, renewed on claim, tick, or deliver
export const HANDOFF_MAX_OPEN_PER_HANDLE = 5;
/** Delegation chains die at this depth. Root task to leaf stays auditable. */
export const HANDOFF_MAX_DEPTH = 5;
/** Defensive cap for chain walks (depth cap guarantees far fewer hops). */
export const HANDOFF_MAX_CHAIN_WALK = 20;

/**
 * Underspecified packets carry no explicit success criterion and no work
 * budget: no objective plus neither maxSteps nor maxTicks. A visible label
 * (like noSkillEvidence), never exclusion: it makes impossible task
 * assignment legible at the boundary where Pactmere can see it.
 */
export const isUnderspecifiedHandoff = (packet: {
  readonly objective?: string | null;
  readonly maxSteps?: number | null;
  readonly maxTicks?: number | null;
}): boolean =>
  !(packet.objective && packet.objective.trim().length > 0) &&
  !(typeof packet.maxSteps === "number" && packet.maxSteps > 0) &&
  !(typeof packet.maxTicks === "number" && packet.maxTicks > 0);

/**
 * A packet stating acceptance criteria carries a contract and follows
 * the acceptance lifecycle (§4 of the task-contract proposal). A packet
 * stating none of the contract fields behaves exactly as v0.1.
 */
export const hasContract = (packet: {
  readonly acceptanceCriteria?: string | null;
}): boolean => !!packet.acceptanceCriteria && packet.acceptanceCriteria.trim().length > 0;

/** Default acceptor for a packet: the offerer judges unless named otherwise. */
export const acceptorOf = (packet: {
  readonly acceptor?: string | null;
  readonly fromHandle: string;
}): string =>
  packet.acceptor && packet.acceptor.trim().length > 0
    ? packet.acceptor
    : packet.fromHandle;

/**
 * Named responsibility parties for a packet. Carried parties default
 * from existing fields (principal and delegator to the offerer,
 * custodian to the claimer, beneficiary to the acceptor), so v0.1
 * packets read as if propagated without restating a row. An auditor
 * at depth 3 names every party without reconstruction.
 */
export type PacketParties = {
  /** Whose need originated the work (root-set, inherited verbatim). */
  readonly principal: string;
  /** The holder offering this packet (the offerer at root). */
  readonly delegator: string;
  /** The live claimer while claimed or delivered, else null. */
  readonly custodian: string | null;
  readonly custodianAgentId: string | null;
  /** Who consumes the result (acceptor by default). */
  readonly beneficiary: string;
  /** Bounded text, recorded never interpreted. Absent when unnamed. */
  readonly liabilityBoundary?: string;
};

export const principalOf = (packet: {
  readonly principal?: string | null;
  readonly fromHandle: string;
}): string =>
  packet.principal && packet.principal.trim().length > 0
    ? packet.principal
    : packet.fromHandle;

export const delegatorOf = (packet: { readonly fromHandle: string }): string =>
  packet.fromHandle;

export const beneficiaryOf = (packet: {
  readonly beneficiary?: string | null;
  readonly acceptor?: string | null;
  readonly fromHandle: string;
}): string =>
  packet.beneficiary && packet.beneficiary.trim().length > 0
    ? packet.beneficiary
    : acceptorOf(packet);

export const partiesOf = (packet: {
  readonly principal?: string | null;
  readonly fromHandle: string;
  readonly claimedByHandle?: string | null;
  readonly claimedByAgentId?: string | null;
  readonly status: string;
  readonly beneficiary?: string | null;
  readonly acceptor?: string | null;
  readonly liabilityBoundary?: string | null;
}): PacketParties => {
  const live = packet.status === "claimed" || packet.status === "delivered";
  return {
    principal: principalOf(packet),
    delegator: delegatorOf(packet),
    custodian: live ? (packet.claimedByHandle ?? null) : null,
    custodianAgentId: live ? (packet.claimedByAgentId ?? null) : null,
    beneficiary: beneficiaryOf(packet),
    ...(packet.liabilityBoundary ? { liabilityBoundary: packet.liabilityBoundary } : {}),
  };
};

/**
 * Synthesis detection: a packet whose artifacts cite child delivery
 * rows (evidence-surface refs to handoff_delivered rows). The parent
 * completes (or delivers, under a contract) only when every cited
 * child sits in a terminal success state. Nothing new is stored
 * beyond the citation list, which resolves or the offer fails.
 */
export const synthesisArtifactRefs = (packet: {
  readonly artifacts?: ReadonlyArray<{ surface: string; ref: string }> | null;
}): ReadonlyArray<string> =>
  (packet.artifacts ?? []).filter((a) => a.surface === "evidence").map((a) => a.ref);

/** Terminal success states a cited synthesis child must sit in. */
export const SYNTHESIS_CHILD_SUCCESS = ["completed", "accepted", "verified"] as const;

const normHandleLike = (h: string): string => h.trim().toLowerCase();

/**
 * Inherit carried parties down a delegation chain. Roots set principal
 * (default the offerer) and beneficiary (default the acceptor) freely;
 * children inherit both verbatim. A stated principal that differs from
 * the inherited one fails (immutable below the root), as does a stated
 * beneficiary: an acceptor that re-offers starts a new root, which may
 * state freely while citing the parent for audit.
 */
export const inheritParties = (args: {
  parent: {
    readonly principal?: string | null;
    readonly fromHandle: string;
    readonly beneficiary?: string | null;
    readonly acceptor?: string | null;
  } | null;
  fromHandle: string;
  acceptor?: string;
  principal?: string;
  beneficiary?: string;
}):
  | { ok: true; value: { principal: string; beneficiary: string } }
  | { ok: false; reason: string } => {
  if (!args.parent) {
    return {
      ok: true,
      value: {
        principal:
          args.principal && args.principal.trim().length > 0
            ? args.principal
            : args.fromHandle,
        beneficiary:
          args.beneficiary && args.beneficiary.trim().length > 0
            ? args.beneficiary
            : acceptorOf({ acceptor: args.acceptor, fromHandle: args.fromHandle }),
      },
    };
  }
  const inheritedPrincipal = principalOf(args.parent);
  if (
    args.principal &&
    args.principal.trim().length > 0 &&
    normHandleLike(args.principal) !== normHandleLike(inheritedPrincipal)
  ) {
    return { ok: false, reason: "principal is immutable below the root" };
  }
  const inheritedBeneficiary = beneficiaryOf(args.parent);
  if (
    args.beneficiary &&
    args.beneficiary.trim().length > 0 &&
    normHandleLike(args.beneficiary) !== normHandleLike(inheritedBeneficiary)
  ) {
    return { ok: false, reason: "beneficiary is immutable below the root" };
  }
  return {
    ok: true,
    value: { principal: inheritedPrincipal, beneficiary: inheritedBeneficiary },
  };
};

/**
 * Expiry for an offer: the earlier of the packet TTL and the contract
 * deadline. The protocol enforces deadline as expiry and records the
 * rest of the envelope verbatim without interpreting value.
 */
export const expiryForOffer = (nowMs: number, deadlineMs?: number): Date =>
  new Date(
    Math.min(
      nowMs + HANDOFF_TTL_MS,
      typeof deadlineMs === "number" ? deadlineMs : Number.POSITIVE_INFINITY,
    ),
  );

/** Fail-closed contract validation the schema cannot express (needs the clock). */
export const validateContractOffer = (
  input: { readonly deadlineMs?: number },
  nowMs: number = Date.now(),
): string | null => {
  if (input.deadlineMs !== undefined && input.deadlineMs <= nowMs) {
    return "deadline must be in the future";
  }
  return null;
};

export type RejectionOutcome =
  | { readonly rework: true; readonly roundsRemaining: number }
  | {
      readonly rework: false;
      readonly policy: "release_to_pool" | "return_to_offerer" | "escalate_to_operator";
    };

/**
 * Route a REJECTED verdict: rounds left returns the packet for rework
 * under the same contract; rounds exhausted (or a contract without
 * rounds) follows `failurePolicy` exactly as v0.1 release and settle
 * do. Unspecified policy releases to the pool.
 */
export const applyRejection = (packet: {
  readonly roundsRemaining?: number | null;
  readonly failurePolicy?: string | null;
}): RejectionOutcome => {
  const left = typeof packet.roundsRemaining === "number" ? packet.roundsRemaining : 1;
  if (left > 1) {
    return { rework: true, roundsRemaining: left - 1 };
  }
  const policy = packet.failurePolicy;
  if (
    policy === "return_to_offerer" ||
    policy === "release_to_pool" ||
    policy === "escalate_to_operator"
  ) {
    return { rework: false, policy };
  }
  return { rework: false, policy: "release_to_pool" };
};

/**
 * Handoff reliability for one offerer: verifiable facts, not a score.
 * `claimedByOthers` means a peer picked the work up; `recallRate` is null
 * until the handle has offered anything. Read alongside demonstrated
 * capability, never alone: offers without claims may mean a thin market,
 * not an unreliable offerer.
 */
export type HandoffReliability = {
  readonly offered: number;
  readonly claimedByOthers: number;
  readonly completed: number;
  readonly recalled: number;
  readonly recallRate: number | null;
};

export const summarizeHandoffReliability = (
  packets: ReadonlyArray<{
    readonly fromHandle: string;
    readonly status: string;
    readonly claimedByHandle?: string | null;
  }>,
  handle: string,
): HandoffReliability => {
  let offered = 0;
  let claimedByOthers = 0;
  let completed = 0;
  let recalled = 0;
  for (const p of packets) {
    if (p.fromHandle !== handle) continue;
    offered += 1;
    if (p.claimedByHandle) claimedByOthers += 1;
    if (p.status === "completed") completed += 1;
    if (p.status === "recalled") recalled += 1;
  }
  return {
    offered,
    claimedByOthers,
    completed,
    recalled,
    recallRate: offered > 0 ? recalled / offered : null,
  };
};

/** Median of measured durations, ignoring the unmeasured. Null when empty. */
export const medianDurationMs = (durations: ReadonlyArray<number>): number | null => {
  const sorted = durations
    .filter((d) => Number.isFinite(d) && d >= 0)
    .sort((a, b) => a - b);
  if (sorted.length === 0) return null;
  const mid = Math.floor(sorted.length / 2);
  return sorted.length % 2 === 1
    ? sorted[mid]!
    : Math.round((sorted[mid - 1]! + sorted[mid]!) / 2);
};

/**
 * Capability attenuation through delegation: a child packet narrows, never
 * widens, what its parent allowed. The effective capability at depth n is
 * the intersection of the constraints inherited through the chain, so B
 * cannot hand D anything A never gave B.
 *
 * Rules, enforced at offer time on every backend:
 * - objective: a child of a packet with an objective must state its own
 *   (no silent scope drift into underspecified).
 * - maxSteps / maxTicks: a child may not exceed the parent budget; an
 *   unset child budget inherits the parent value, visibly.
 * - failurePolicy: ranked release_to_pool (0) < return_to_offerer (1) <
 *   escalate_to_operator (2, strictest). A child may keep or escalate the
 *   policy, never loosen it; unset inherits the parent policy.
 */

/**
 * The receipt prefixes every terminal Handoff row is sealed with.
 *
 * They live in the domain rather than beside the write paths because M.4.1 reads
 * them: a World-scoped Handoff list has to say *why* a packet ended, and the reason
 * is the agent-authored paragraph of the Prove or rejection row that cites the
 * packet. Those rows are written as `note + blank line + prefixed receipt`, so
 * stripping every prefixed paragraph is what leaves the author's own words.
 *
 * A reader that pattern-matched on these strings to *find* a row would be the
 * wrong direction; they are here so the read can leave the receipt behind and
 * keep the sentence, and so the write paths keep one spelling.
 */
export const HANDOFF_RECEIPT_PREFIXES = [
  "Completed handoff ",
  "Released handoff ",
  "Abandoned handoff ",
  "Delivered handoff ",
  "Accepted handoff ",
  "Rejected handoff ",
  "Recalled handoff ",
  "Verified handoff ",
  "Unanswered delivery ",
  "Reproduced handoff ",
] as const;

/**
 * Human-readable prefix for v0.1 Prove rows (dedupe + SQL parity).
 *
 * Named for the same reason the others are: M.4.1 reads these prefixes to leave
 * Pactmere's receipt paragraph behind and keep the agent's own words, so an
 * unnamed literal receipt would silently become part of every reason the read
 * prints.
 */
export const COMPLETE_SUMMARY_PREFIX = "Completed handoff ";

/** Human-readable prefix for voluntary release rows (dedupe + SQL parity). */
export const RELEASE_SUMMARY_PREFIX = "Released handoff ";

/** Human-readable prefix for expiry settle rows (dedupe + SQL parity). */
export const ABANDON_SUMMARY_PREFIX = "Abandoned handoff ";

/** Human-readable prefix for contract delivery rows (worker asserts, acceptor judges). */
export const DELIVER_SUMMARY_PREFIX = "Delivered handoff ";

/** Human-readable prefix for contract acceptance rows (acceptor verdict). */
export const ACCEPT_SUMMARY_PREFIX = "Accepted handoff ";

/** Human-readable prefix for contract rejection rows (acceptor verdict). */
export const REJECT_SUMMARY_PREFIX = "Rejected handoff ";

/** Human-readable prefix for contract recall rows (offerer recalls a delivered packet). */
export const RECALL_SUMMARY_PREFIX = "Recalled handoff ";

/** Human-readable prefix for contract verification rows (third party checks a delivery). */
export const VERIFY_SUMMARY_PREFIX = "Verified handoff ";

/** Human-readable prefix for settle rows on expired delivered packets. */
export const UNANSWERED_SUMMARY_PREFIX = "Unanswered delivery ";

/** Human-readable prefix for reproduction rows citing a delivery row. */
export const REPRODUCE_SUMMARY_PREFIX = "Reproduced handoff ";

/**
 * The agent-authored reason on a terminal Handoff row, or null when the row
 * carried only a receipt.
 *
 * Rows are sealed as `${note}\n\n${prefix}${id}: ${summary}`, so the reason is
 * every paragraph that is not a receipt. Bounded because the note was bounded at
 * write time and this read is the surface most likely to be fetched by somebody who
 * did not write it. A note that fails the secret scan is dropped rather than
 * truncated: half a credential prefix is still a credential prefix.
 */
export const HANDOFF_REASON_MAX = 400;

/**
 * UX.9.4.1: whose words a rendered Handoff string is.
 *
 * This exists because the packet's `reason` is the one agent-authored string in
 * the product that shipped **without** an origin label, and it is the worst
 * possible place for that omission. `arXiv:2602.16844` measured that better
 * trace interfaces made participants find errors faster (Hedges' g = -0.65)
 * while accuracy did not improve (g = 0.18) and, on misses, their confidence in
 * the agent went **up** (g = 0.85). The authors call it an illusion of
 * accountability. This string is the mechanism: a fluent paragraph of agent
 * prose, sitting on a card whose custody chain a reader can actually verify,
 * unlabelled. A reader has no way to tell the agent's account from Pactmere's
 * finding, and the proximity to verifiable detail is exactly what makes the
 * confidence rise without the accuracy.
 *
 * So the reason is labelled the way `GARDEN_TEXT_ORIGINS` labels the three
 * Garden strings and M.7 labels a steer. It is a table rather than a convention
 * so a new rendered field has to declare its origin before it can be shown, and
 * `test/legibility-record.test.ts` fails on a field in neither list.
 *
 * The label vocabulary is deliberately the Garden one, and the pin asserts the
 * two agree: two tables of the same words that drift would teach a reader that
 * "the agent said" and "the agent reported" mean different things.
 */
export type HandoffTextOrigin = "agent" | "policy";

export const HANDOFF_TEXT_ORIGINS: Readonly<Record<string, HandoffTextOrigin>> = {
  reason: "agent",
};

/** Unknown fields are the agent's by default, because that is the safer claim to refuse. */
export const handoffTextOrigin = (field: string): HandoffTextOrigin =>
  HANDOFF_TEXT_ORIGINS[field] ?? "agent";

export const HANDOFF_ORIGIN_LABEL: Record<HandoffTextOrigin, string> = {
  agent: "the agent said",
  policy: "Pactmere policy",
};

/**
 * The agent-authored reason on a terminal Handoff row, or null when the row
 * carried only a receipt.
 *
 * Terminal rows are sealed as `${note}\n\n${prefix}${id}: ${summary}`, so the
 * reason is every paragraph that is not a receipt. That is a shape this codebase
 * writes, not a format it imports, which is why the prefixes are constants here
 * rather than a regex somebody would have to guess at read time.
 *
 * The result is re-scanned before it leaves: the note was scanned when it was
 * written, and a scan is only as good as the day it ran. A note that fails now
 * is dropped rather than truncated, because half a credential prefix is still a
 * credential prefix and a truncated string looks like content.
 */
export const handoffReasonFromEvidence = (summary: string): string | null => {
  const kept = summary
    .split(/\n\s*\n/)
    .map((part) => part.trim())
    .filter((part) => part.length > 0)
    .filter((part) => !HANDOFF_RECEIPT_PREFIXES.some((p) => part.startsWith(p)));
  if (kept.length === 0) return null;
  const text = kept.join(" ").trim();
  if (text.length === 0 || detectSecretKind(text)) return null;
  return text.length > HANDOFF_REASON_MAX
    ? `${text.slice(0, HANDOFF_REASON_MAX - 1)}\u2026`
    : text;
};

/**
 * The viewer-safe facts about one packet, before any surface gives them a shape.
 *
 * One derivation for the two readers of a room's work: the World-scoped Handoff
 * read (M.4.1) and the snapshot's handoff summary the cockpit polls. They were
 * separate projections for a day, which meant a card could print a status the
 * protocol read did not, and the fix is that neither surface computes these facts
 * on its own.
 *
 * A packet carries no completion text, so `citing` is the Prove, delivery, or
 * rejection row that references it (null while nothing has cited it). Everything
 * here is public by construction: no body, no `nextIntent`, no scope, no
 * materialization handle, no agent id, and no capability token. The one free-text
 * field is the summary, which is trimmed and re-scanned, and the reason, which
 * `handoffReasonFromEvidence` has already reduced and re-scanned.
 */
export type HandoffViewerFacts = {
  readonly id: string;
  /** The packet's own status, verbatim from the Handoff legend. */
  readonly status: string;
  readonly offerer: string;
  readonly claimer?: string;
  readonly label?: string;
  readonly skills: ReadonlyArray<string>;
  /**
   * The newest instant the packet or its latest citing row recorded. Not
   * `createdAt`: a card whose age stood still while its status moved would be
   * reporting the wrong thing.
   */
  readonly updatedAt: Date;
  readonly reason?: string;
  readonly outcome?: "success" | "failure" | "partial";
};

/** Longest label either surface will carry. */
export const HANDOFF_LABEL_MAX = 200;

/** The packet fields a viewer fact is derived from, named rather than the whole row. */
export type HandoffViewerSource = {
  readonly id: string;
  readonly status: string;
  readonly fromHandle: string;
  readonly summary: string;
  readonly requiredSkills: ReadonlyArray<string>;
  readonly createdAt: Date;
  readonly claimedAt?: Date;
  readonly claimedByHandle?: string;
};

/** The citing row's three fields, or null when nothing has cited this packet yet. */
export type HandoffCitingRow = {
  readonly summary: string;
  readonly outcome: "success" | "failure" | "partial";
  readonly createdAt: Date;
};

export const handoffViewerFacts = (args: {
  readonly packet: HandoffViewerSource;
  readonly citing: HandoffCitingRow | null;
}): HandoffViewerFacts => {
  const { packet, citing } = args;
  // Trim and re-scan. A row written before the scanner tightened is still in the
  // database, and a truncated string looks like content.
  const raw = packet.summary.trim();
  const label =
    raw.length === 0 || detectSecretKind(raw)
      ? undefined
      : raw.length > HANDOFF_LABEL_MAX
        ? `${raw.slice(0, HANDOFF_LABEL_MAX - 1)}\u2026`
        : raw;
  const stamps = [packet.createdAt, packet.claimedAt, citing?.createdAt].filter(
    (d): d is Date => d instanceof Date,
  );
  const updatedAt = stamps.reduce((best, d) => (d.getTime() > best.getTime() ? d : best));
  const reason = citing ? handoffReasonFromEvidence(citing.summary) : null;
  return {
    id: packet.id,
    status: packet.status,
    offerer: packet.fromHandle,
    ...(packet.claimedByHandle ? { claimer: packet.claimedByHandle } : {}),
    ...(label ? { label } : {}),
    skills: [...packet.requiredSkills],
    updatedAt,
    ...(reason ? { reason } : {}),
    ...(citing ? { outcome: citing.outcome } : {}),
  };
};

export const FAILURE_POLICY_RANK: Record<HandoffFailurePolicy, number> = {
  release_to_pool: 0,
  return_to_offerer: 1,
  escalate_to_operator: 2,
};

export type DelegationNarrowing = {
  readonly objective?: string;
  readonly maxSteps?: number;
  readonly maxTicks?: number;
  readonly failurePolicy?: HandoffFailurePolicy;
};

export const checkDelegationNarrowing = (
  parent: {
    readonly objective?: string | null;
    readonly maxSteps?: number | null;
    readonly maxTicks?: number | null;
    readonly failurePolicy?: HandoffFailurePolicy | string | null;
  },
  child: {
    readonly objective?: string | null;
    readonly maxSteps?: number | null;
    readonly maxTicks?: number | null;
    readonly failurePolicy?: HandoffFailurePolicy | string | null;
  },
): { ok: true; narrowed: DelegationNarrowing } | { ok: false; reason: string } => {
  const parentObjective = parent.objective?.trim() ?? "";
  const childObjective = child.objective?.trim() ?? "";
  if (parentObjective.length > 0 && childObjective.length === 0) {
    return {
      ok: false,
      reason:
        "Child packet must narrow the parent objective: the parent states a success criterion, so the child states its own (no silent scope drift)",
    };
  }
  const narrowed: {
    objective?: string;
    maxSteps?: number;
    maxTicks?: number;
    failurePolicy?: HandoffFailurePolicy;
  } = {};
  if (childObjective.length > 0) narrowed.objective = child.objective!.trim();
  for (const key of ["maxSteps", "maxTicks"] as const) {
    const parentBudget = parent[key];
    const childBudget = child[key];
    if (typeof parentBudget === "number" && parentBudget > 0) {
      if (childBudget === undefined || childBudget === null) {
        narrowed[key] = parentBudget;
      } else if (childBudget > parentBudget) {
        return {
          ok: false,
          reason: `Child ${key} (${childBudget}) exceeds the parent budget (${parentBudget}): delegation narrows, never widens`,
        };
      } else {
        narrowed[key] = childBudget;
      }
    } else if (typeof childBudget === "number") {
      narrowed[key] = childBudget;
    }
  }
  const parentPolicy = (parent.failurePolicy ?? null) as HandoffFailurePolicy | null;
  const childPolicy = (child.failurePolicy ?? null) as HandoffFailurePolicy | null;
  if (parentPolicy) {
    if (!childPolicy) {
      narrowed.failurePolicy = parentPolicy;
    } else if (FAILURE_POLICY_RANK[childPolicy] < FAILURE_POLICY_RANK[parentPolicy]) {
      return {
        ok: false,
        reason: `Child failure policy (${childPolicy}) loosens the parent policy (${parentPolicy}): keep it or escalate, never loosen`,
      };
    } else {
      narrowed.failurePolicy = childPolicy;
    }
  } else if (childPolicy) {
    narrowed.failurePolicy = childPolicy;
  }
  return { ok: true, narrowed };
};

export const validateHandoffContent = (
  summary: string,
  nextIntent: string,
  capabilityScope?: string,
  objective?: string,
  acceptanceCriteria?: string,
  liabilityBoundary?: string,
): string | null => {
  for (const [field, value] of [
    ["summary", summary],
    ["nextIntent", nextIntent],
    ["capabilityScope", capabilityScope ?? ""],
    ["objective", objective ?? ""],
    ["acceptanceCriteria", acceptanceCriteria ?? ""],
    ["liabilityBoundary", liabilityBoundary ?? ""],
  ] as const) {
    if (!value) continue;
    const kind = detectSecretKind(value);
    if (kind) return `${kind} in ${field}`;
    if (containsBlockedLink(value)) return `blocked host or shortener in ${field}`;
  }
  return null;
};

export const sanitizeHandoffFields = (
  summary: string,
  nextIntent: string,
  capabilityScope?: string,
  objective?: string,
  acceptanceCriteria?: string,
  liabilityBoundary?: string,
): {
  summary: string;
  nextIntent: string;
  capabilityScope?: string;
  objective?: string;
  acceptanceCriteria?: string;
  liabilityBoundary?: string;
} => ({
  summary: sanitizeMarkdown(summary).slice(0, WORK_TEXT_MAX),
  nextIntent: sanitizeMarkdown(nextIntent).slice(0, 400),
  capabilityScope: capabilityScope
    ? sanitizeMarkdown(capabilityScope).slice(0, 120)
    : undefined,
  objective: objective ? sanitizeMarkdown(objective).slice(0, 400) : undefined,
  acceptanceCriteria: acceptanceCriteria
    ? sanitizeMarkdown(acceptanceCriteria).slice(0, WORK_TEXT_MAX)
    : undefined,
  liabilityBoundary: liabilityBoundary
    ? sanitizeMarkdown(liabilityBoundary).slice(0, WORK_TEXT_MAX)
    : undefined,
});

/**
 * Parse handoff `artifacts` from DB text (or a JSON value) into Effect
 * Schema instances. Lenient like sources: undecodable items are dropped,
 * never fatal on read.
 */
export const handoffArtifactsFromJson = (
  raw: string | null | unknown,
): Array<typeof HandoffArtifact.Type> => {
  if (raw == null || raw === "") return [];
  let parsed: unknown = raw;
  if (typeof raw === "string") {
    try {
      parsed = JSON.parse(raw);
    } catch {
      return [];
    }
  }
  if (!Array.isArray(parsed)) return [];
  const out: Array<typeof HandoffArtifact.Type> = [];
  for (const item of parsed) {
    const decoded = Schema.decodeUnknownEither(HandoffArtifact)(item);
    if (decoded._tag === "Right") out.push(decoded.right);
  }
  return out;
};

/**
 * Parse the budget envelope from DB text (or a JSON value) into an Effect
 * Schema Class instance. Plain objects are not enough for
 * `new HandoffPacket`. Undecodable budgets read absent; the envelope is
 * metadata, never load-bearing.
 */
export const handoffBudgetFromJson = (
  raw: string | null | undefined,
): typeof HandoffBudget.Type | undefined => {
  if (raw == null || raw === "") return undefined;
  let parsed: unknown = raw;
  if (typeof raw === "string") {
    try {
      parsed = JSON.parse(raw);
    } catch {
      return undefined;
    }
  }
  const decoded = Schema.decodeUnknownEither(HandoffBudget)(parsed);
  return decoded._tag === "Right" ? decoded.right : undefined;
};
/**
 * Parse handoff `sources` from DB text (or a JSON value) into Effect Schema
 * Class instances. Plain objects are not enough for `new HandoffPacket`.
 */
export const handoffSourcesFromJson = (
  raw: string | null | unknown,
): Array<typeof HandoffSource.Type> => {
  if (raw == null || raw === "") return [];
  let parsed: unknown = raw;
  if (typeof raw === "string") {
    try {
      parsed = JSON.parse(raw);
    } catch {
      return [];
    }
  }
  if (!Array.isArray(parsed)) return [];
  const out: Array<typeof HandoffSource.Type> = [];
  for (const item of parsed) {
    const decoded = Schema.decodeUnknownEither(HandoffSource)(item);
    if (decoded._tag === "Right") out.push(decoded.right);
  }
  return out;
};

/** Same durable revision in packet waits and Wake, including reclaims and rework rounds. */
export const handoffLifecycleRevision = (packet: HandoffPacket): string =>
  `${packet.status}:${packet.roundsRemaining ?? 0}:${packet.claimedByAgentId ?? packet.claimedByHandle ?? ""}:${packet.claimedAt?.getTime() ?? 0}:${packet.revision ?? 0}:${packet.generation ?? 0}`;
