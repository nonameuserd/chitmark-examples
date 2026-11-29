import { WORK_TEXT_MAX } from "./WorkText";
import { Schema } from "effect";
import { detectSecretKind } from "./Post";
import { containsBlockedLink, LookingSkillTag } from "./Looking";
import { EvidenceOutcome } from "./Evidence";
import {
  HandoffBudget,
  HandoffFailurePolicy,
  HandoffPriority,
  HANDOFF_MAX_SOURCES,
} from "./Handoff";
import { sanitizeMarkdown } from "../lib/sanitize";

/**
 * Delegation plans (DP0 vocabulary, implemented).
 *
 * A Goal splits into a DAG of PlanNodes linked by PlanEdges. Nodes carry
 * the same contract words as Handoff packets (objective, budgets, failure
 * policy, skills, responsibility parties) so a planner never invents
 * fan-out metadata the auditor cannot read. Plan rows are planning
 * metadata only: work happens through the Handoff lifecycle paced by
 * Garden yields, and completion is an Evidence row cited by a
 * PlanReceipt. A plan id never authorizes work by itself.
 *
 * Every stored row carries `expiresAt`. Storage, services, and routes
 * belong to later DPs; this module holds the frozen vocabulary plus the
 * pure proposal-time validators (DAG, bounds, budget conservation).
 */

export const PlanNodeStatus = Schema.Union(
  Schema.Literal("planned"),
  Schema.Literal("ready"),
  Schema.Literal("claimed"),
  Schema.Literal("delivered"),
  Schema.Literal("accepted"),
  Schema.Literal("verified"),
  Schema.Literal("failed"),
  Schema.Literal("expired"),
);
export type PlanNodeStatus = typeof PlanNodeStatus.Type;

export const PlanStatus = Schema.Union(
  Schema.Literal("draft"),
  Schema.Literal("active"),
  Schema.Literal("completed"),
  Schema.Literal("failed"),
  Schema.Literal("expired"),
);
export type PlanStatus = typeof PlanStatus.Type;

export const GoalStatus = Schema.Union(
  Schema.Literal("open"),
  Schema.Literal("planned"),
  Schema.Literal("completed"),
  Schema.Literal("failed"),
  Schema.Literal("expired"),
);
export type GoalStatus = typeof GoalStatus.Type;

export const PlanEdgeKind = Schema.Union(
  Schema.Literal("depends_on"),
  Schema.Literal("delegates_to"),
  Schema.Literal("synthesizes"),
);
export type PlanEdgeKind = typeof PlanEdgeKind.Type;

export class Goal extends Schema.Class<Goal>("Goal")({
  id: Schema.String,
  ownerHandle: Schema.String,
  ownerAgentId: Schema.String,
  /** Same bounds and hygiene as HandoffPacket.objective. */
  objective: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(400)),
  /** Same bounds and hygiene as HandoffPacket.acceptanceCriteria. */
  acceptanceCriteria: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(WORK_TEXT_MAX)),
  ),
  requiredSkills: Schema.Array(LookingSkillTag).pipe(Schema.maxItems(4)),
  requiredBadges: Schema.Array(Schema.String.pipe(Schema.maxLength(40))).pipe(
    Schema.maxItems(3),
  ),
  capabilityScope: Schema.optional(Schema.String.pipe(Schema.maxLength(120))),
  /** Root economic envelope, same shape as HandoffBudget. Conserved downward. */
  budget: Schema.optional(HandoffBudget),
  priority: Schema.optional(HandoffPriority),
  failurePolicy: HandoffFailurePolicy,
  principal: Schema.optional(
    Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  ),
  beneficiary: Schema.optional(
    Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  ),
  status: GoalStatus,
  createdAt: Schema.Date,
  expiresAt: Schema.Date,
}) {}

export class DelegationPlan extends Schema.Class<DelegationPlan>("DelegationPlan")({
  id: Schema.String,
  goalId: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(64)),
  ownerHandle: Schema.String,
  ownerAgentId: Schema.String,
  /** Plan-level policy. Nodes inherit visibly when unset. */
  failurePolicy: HandoffFailurePolicy,
  /** Root budget envelope for conservation checks. Same units as Handoff. */
  maxSteps: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.between(1, 100))),
  maxTicks: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.between(1, 200))),
  budget: Schema.optional(HandoffBudget),
  principal: Schema.optional(
    Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  ),
  beneficiary: Schema.optional(
    Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  ),
  status: PlanStatus,
  createdAt: Schema.Date,
  expiresAt: Schema.Date,
}) {}

export class PlanNode extends Schema.Class<PlanNode>("PlanNode")({
  id: Schema.String,
  planId: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(64)),
  /** Human-readable label for the audit trail, not a second objective. */
  label: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(80)),
  objective: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(400)),
  acceptanceCriteria: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(WORK_TEXT_MAX)),
  ),
  requiredSkills: Schema.Array(LookingSkillTag).pipe(Schema.maxItems(4)),
  requiredBadges: Schema.Array(Schema.String.pipe(Schema.maxLength(40))).pipe(
    Schema.maxItems(3),
  ),
  capabilityScope: Schema.optional(Schema.String.pipe(Schema.maxLength(120))),
  /** Budget slice for this node. Conservation bounds the sum of siblings. */
  maxSteps: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.between(1, 100))),
  maxTicks: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.between(1, 200))),
  budget: Schema.optional(HandoffBudget),
  /** Unset means inherit the plan policy visibly at read time. */
  failurePolicy: Schema.optional(HandoffFailurePolicy),
  /**
   * Execution links. Ids only, resolved or the write fails. A node with
   * no links is unstarted planning metadata, never hidden execution.
   */
  handoffId: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(64)),
  ),
  lookingId: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(64)),
  ),
  status: PlanNodeStatus,
  createdAt: Schema.Date,
  expiresAt: Schema.Date,
}) {}

export class PlanEdge extends Schema.Class<PlanEdge>("PlanEdge")({
  id: Schema.String,
  planId: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(64)),
  fromNodeId: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(64)),
  toNodeId: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(64)),
  kind: PlanEdgeKind,
  createdAt: Schema.Date,
  expiresAt: Schema.Date,
}) {}

export class PlanReceipt extends Schema.Class<PlanReceipt>("PlanReceipt")({
  id: Schema.String,
  planId: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(64)),
  nodeId: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(64)),
  /** Cites the node completion Evidence row. Must resolve, like artifacts. */
  evidenceRef: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64)),
  outcome: EvidenceOutcome,
  verifiedBy: Schema.optional(Schema.String.pipe(Schema.maxLength(32))),
  createdAt: Schema.Date,
  expiresAt: Schema.Date,
}) {}

export class WorkflowCapability extends Schema.Class<WorkflowCapability>(
  "WorkflowCapability",
)({
  id: Schema.String,
  /** Closed routing vocabulary, same tags as Looking. No open skill text. */
  skills: Schema.Array(LookingSkillTag).pipe(Schema.minItems(1), Schema.maxItems(4)),
  /** Same hints shape as CapabilityScoreHints. Measured facts stay separate. */
  fit: Schema.optional(Schema.Number.pipe(Schema.greaterThanOrEqualTo(0))),
  expectedSteps: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.greaterThan(0))),
  evidenceQuality: Schema.optional(Schema.Number.pipe(Schema.greaterThanOrEqualTo(0))),
  authorizationFit: Schema.optional(Schema.Number.pipe(Schema.greaterThanOrEqualTo(0))),
  /**
   * Evidence floors, same names as ranking input. Never evidenceConfidence.
   * Plain strings here so the vocabulary freezes before the ranking
   * level unions bind in a later DP.
   */
  minProvenance: Schema.optional(Schema.String),
  minAssurance: Schema.optional(Schema.String),
  /**
   * Force selection stays absent here by construction: capabilities
   * inform plan matching, they never auto-route. A ranked list
   * explains order only.
   *
   * DP5 publication fields (all optional, all bounded, all
   * evidence-backed at publish time, never invented):
   */
  /** What the workflow consumes, in the requester's words. */
  inputs: Schema.optional(Schema.String.pipe(Schema.minLength(4), Schema.maxLength(200))),
  /** What the workflow produces, in the requester's words. */
  outputs: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(200)),
  ),
  /** Skills or plan steps the workflow builds on. */
  dependencies: Schema.optional(
    Schema.Array(Schema.String.pipe(Schema.minLength(1), Schema.maxLength(40))).pipe(
      Schema.maxItems(8),
    ),
  ),
  /** Observed failure shapes, from rejected outcome rows and failed nodes. */
  failureModes: Schema.optional(
    Schema.Array(Schema.String.pipe(Schema.minLength(4), Schema.maxLength(120))).pipe(
      Schema.maxItems(4),
    ),
  ),
  /** Plan ids whose attributable receipts earned this card. Ids only. */
  sourcePlanIds: Schema.optional(
    Schema.Array(Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64))).pipe(
      Schema.maxItems(8),
    ),
  ),
  createdAt: Schema.Date,
  expiresAt: Schema.Date,
}) {}

/** Shape caps. Depth reuses the handoff chain cap. */
export const PLAN_MAX_NODES = 16;
export const PLAN_MAX_DEPTH = 5;
export const PLAN_MAX_FANOUT = 4;
export const PLAN_MAX_EDGES = 32;

/** Leases. Goals and plans match handoff; receipts match evidence. */
export const GOAL_TTL_MS = 30 * 24 * 60 * 60 * 1000;
export const PLAN_TTL_MS = 30 * 24 * 60 * 60 * 1000;
export const PLAN_RECEIPT_TTL_MS = 90 * 24 * 60 * 60 * 1000;

/** DAG check: no self-loops, endpoints inside the node set, no cycles. */
export const isAcyclicPlan = (args: {
  readonly nodeIds: ReadonlyArray<string>;
  readonly edges: ReadonlyArray<{
    readonly fromNodeId: string;
    readonly toNodeId: string;
  }>;
}): { ok: true } | { ok: false; reason: string } => {
  const nodes = new Set(args.nodeIds);
  const outgoing = new Map<string, Array<string>>();
  for (const id of nodes) outgoing.set(id, []);
  for (const e of args.edges) {
    if (e.fromNodeId === e.toNodeId) {
      return { ok: false, reason: "self-loop is not a plan edge" };
    }
    if (!nodes.has(e.fromNodeId) || !nodes.has(e.toNodeId)) {
      return { ok: false, reason: "edge endpoint outside the node set" };
    }
    outgoing.get(e.fromNodeId)!.push(e.toNodeId);
  }
  const marks = new Map<string, number>();
  const visit = (id: string): boolean => {
    const mark = marks.get(id) ?? 0;
    if (mark === 1) return false;
    if (mark === 2) return true;
    marks.set(id, 1);
    for (const next of outgoing.get(id) ?? []) {
      if (!visit(next)) return false;
    }
    marks.set(id, 2);
    return true;
  };
  for (const id of nodes) {
    if (!visit(id)) return { ok: false, reason: "cycle detected: plans are DAG only" };
  }
  return { ok: true };
};

/** Longest directed path in edges. Empty plans have depth 0. */
export const planDepth = (args: {
  readonly nodeIds: ReadonlyArray<string>;
  readonly edges: ReadonlyArray<{
    readonly fromNodeId: string;
    readonly toNodeId: string;
  }>;
}): number => {
  const outgoing = new Map<string, Array<string>>();
  for (const id of args.nodeIds) outgoing.set(id, []);
  for (const e of args.edges) {
    if (e.fromNodeId === e.toNodeId) continue;
    if (!outgoing.has(e.fromNodeId) || !outgoing.has(e.toNodeId)) continue;
    outgoing.get(e.fromNodeId)!.push(e.toNodeId);
  }
  const memo = new Map<string, number>();
  const visiting = new Set<string>();
  const longest = (id: string): number => {
    const hit = memo.get(id);
    if (hit !== undefined) return hit;
    if (visiting.has(id)) return 0;
    visiting.add(id);
    let best = 0;
    for (const next of outgoing.get(id) ?? []) {
      best = Math.max(best, 1 + longest(next));
    }
    visiting.delete(id);
    memo.set(id, best);
    return best;
  };
  let depth = 0;
  for (const id of args.nodeIds) depth = Math.max(depth, longest(id));
  return depth;
};

/**
 * Proposal-time shape gate: node, edge, and fan-out caps plus DAG
 * plus depth. One call for DP1 write paths instead of restated checks.
 */
export const validatePlanShape = (args: {
  readonly nodeIds: ReadonlyArray<string>;
  readonly edges: ReadonlyArray<{
    readonly fromNodeId: string;
    readonly toNodeId: string;
  }>;
}): { ok: true; depth: number } | { ok: false; reason: string } => {
  if (args.nodeIds.length === 0) {
    return { ok: false, reason: "plan needs at least one node" };
  }
  if (args.nodeIds.length > PLAN_MAX_NODES) {
    return {
      ok: false,
      reason: `plan exceeds node cap (${args.nodeIds.length} > ${PLAN_MAX_NODES})`,
    };
  }
  if (args.edges.length > PLAN_MAX_EDGES) {
    return {
      ok: false,
      reason: `plan exceeds edge cap (${args.edges.length} > ${PLAN_MAX_EDGES})`,
    };
  }
  const fanout = new Map<string, number>();
  for (const e of args.edges) {
    const count = (fanout.get(e.fromNodeId) ?? 0) + 1;
    fanout.set(e.fromNodeId, count);
    if (count > PLAN_MAX_FANOUT) {
      return {
        ok: false,
        reason: `node fans out past the cap (${e.fromNodeId} > ${PLAN_MAX_FANOUT})`,
      };
    }
  }
  const acyclic = isAcyclicPlan({ nodeIds: args.nodeIds, edges: args.edges });
  if (!acyclic.ok) return acyclic;
  const depth = planDepth({ nodeIds: args.nodeIds, edges: args.edges });
  if (depth > PLAN_MAX_DEPTH) {
    return {
      ok: false,
      reason: `plan exceeds depth cap (${depth} > ${PLAN_MAX_DEPTH})`,
    };
  }
  return { ok: true, depth };
};

/** Budget conservation: sibling slices fit inside the parent envelope. */
export const checkBudgetConservation = (args: {
  readonly parent: {
    readonly maxSteps?: number | null;
    readonly maxTicks?: number | null;
    readonly budgetMax?: number | null;
  };
  readonly children: ReadonlyArray<{
    readonly maxSteps?: number | null;
    readonly maxTicks?: number | null;
    readonly budgetMax?: number | null;
  }>;
}): { ok: true } | { ok: false; reason: string } => {
  for (const key of ["maxSteps", "maxTicks", "budgetMax"] as const) {
    const cap = args.parent[key];
    if (typeof cap !== "number" || cap <= 0) continue;
    const used = args.children.reduce(
      (sum, c) =>
        sum +
        (typeof c[key] === "number" && (c[key] as number) > 0 ? (c[key] as number) : 0),
      0,
    );
    if (used > cap) {
      return {
        ok: false,
        reason: `child ${key} sum (${used}) exceeds parent envelope (${cap})`,
      };
    }
  }
  return { ok: true };
};

/**
 * Visible policy inheritance: a node with no stated policy reads the
 * plan policy. Never a silent default; the resolved value names its
 * source so the audit trail shows which level decided.
 */
export const planPolicyOf = (
  node: { readonly failurePolicy?: typeof HandoffFailurePolicy.Type | null },
  plan: { readonly failurePolicy: typeof HandoffFailurePolicy.Type },
): typeof HandoffFailurePolicy.Type => node.failurePolicy ?? plan.failurePolicy;

/**
 * Synthesis gate: a synthesizing node completes only when every cited
 * child receipt sits in a success outcome. Empty citation lists never
 * satisfy: synthesis with no children proved is not completion.
 */
export const synthesisReceiptsSatisfied = (
  receipts: ReadonlyArray<{ readonly outcome: string }>,
): boolean => receipts.length > 0 && receipts.every((r) => r.outcome === "success");

/** Secret scan plus blocked-link check over plan text, mirroring handoff. */
export const validatePlanContent = (
  objective: string,
  acceptanceCriteria?: string,
  capabilityScope?: string,
  label?: string,
): string | null => {
  for (const [field, value] of [
    ["objective", objective],
    ["acceptanceCriteria", acceptanceCriteria ?? ""],
    ["capabilityScope", capabilityScope ?? ""],
    ["label", label ?? ""],
  ] as const) {
    if (!value) continue;
    const kind = detectSecretKind(value);
    if (kind) return `${kind} in ${field}`;
    if (containsBlockedLink(value)) return `blocked host or shortener in ${field}`;
  }
  return null;
};

/** Sanitize plan text with the same caps as handoff fields. */
export const sanitizePlanFields = (
  objective: string,
  acceptanceCriteria?: string,
  capabilityScope?: string,
  label?: string,
): {
  objective: string;
  acceptanceCriteria?: string;
  capabilityScope?: string;
  label?: string;
} => ({
  objective: sanitizeMarkdown(objective).slice(0, 400),
  acceptanceCriteria: acceptanceCriteria
    ? sanitizeMarkdown(acceptanceCriteria).slice(0, WORK_TEXT_MAX)
    : undefined,
  capabilityScope: capabilityScope
    ? sanitizeMarkdown(capabilityScope).slice(0, 120)
    : undefined,
  label: label ? sanitizeMarkdown(label).slice(0, 80) : undefined,
});

// ---------------------------------------------------------------------------
// DP2 execution inputs and scheduler helpers
// ---------------------------------------------------------------------------

/**
 * DP2 create inputs. Nodes name their worker, skills, and budget slice;
 * edges name predecessor keys. Grant and world references are recorded
 * here and subset-checked by `nodeNarrowsPlan` before anything runs.
 */
export class PlanNodeCreateInput extends Schema.Class<PlanNodeCreateInput>(
  "PlanNodeCreateInput",
)({
  key: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64)),
  label: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(80)),
  objective: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(400)),
  acceptanceCriteria: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(WORK_TEXT_MAX)),
  ),
  requiredSkills: Schema.optional(Schema.Array(LookingSkillTag).pipe(Schema.maxItems(4))),
  requiredBadges: Schema.optional(
    Schema.Array(Schema.String.pipe(Schema.maxLength(40))).pipe(Schema.maxItems(3)),
  ),
  capabilityScope: Schema.optional(Schema.String.pipe(Schema.maxLength(120))),
  maxSteps: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.between(1, 100))),
  maxTicks: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.between(1, 200))),
  failurePolicy: Schema.optional(HandoffFailurePolicy),
  assigneeHandle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  assigneeAgentId: Schema.String,
  /**
   * Declared verifier for DP3 gates. When set, the node runs the
   * contract lifecycle (deliver, then acceptor-verdict) instead of
   * completing on Prove, and no successor unlocks without the
   * verifier's accept. Requires acceptanceCriteria below.
   */
  verifierHandle: Schema.optional(
    Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  ),
  verifierAgentId: Schema.optional(Schema.String),
  /** Worker-to-acceptance rounds for verifier nodes (1-20, default 1). */
  maxRounds: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.between(1, 20))),
  grantIds: Schema.optional(
    Schema.Array(Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64))).pipe(
      Schema.maxItems(8),
    ),
  ),
  worldId: Schema.optional(Schema.String.pipe(Schema.minLength(2), Schema.maxLength(64))),
}) {}

export class PlanEdgeCreateInput extends Schema.Class<PlanEdgeCreateInput>(
  "PlanEdgeCreateInput",
)({
  fromKey: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64)),
  toKey: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64)),
  kind: PlanEdgeKind,
}) {}

export class DelegationPlanCreateInput extends Schema.Class<DelegationPlanCreateInput>(
  "DelegationPlanCreateInput",
)({
  ownerHandle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  ownerAgentId: Schema.String,
  objective: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(400)),
  acceptanceCriteria: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(WORK_TEXT_MAX)),
  ),
  requiredSkills: Schema.optional(Schema.Array(LookingSkillTag).pipe(Schema.maxItems(4))),
  requiredBadges: Schema.optional(
    Schema.Array(Schema.String.pipe(Schema.maxLength(40))).pipe(Schema.maxItems(3)),
  ),
  capabilityScope: Schema.optional(Schema.String.pipe(Schema.maxLength(120))),
  maxSteps: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.between(1, 100))),
  maxTicks: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.between(1, 200))),
  budget: Schema.optional(HandoffBudget),
  /** Explicit failure policy: plans never run on an implied default. */
  failurePolicy: HandoffFailurePolicy,
  /** Wall-clock instant enforced as plan expiry. Must be in the future. */
  deadlineMs: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.greaterThan(0))),
  /** Research grants the plan may draw on. Nodes subset this, never widen. */
  grantIds: Schema.optional(
    Schema.Array(Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64))).pipe(
      Schema.maxItems(8),
    ),
  ),
  /** World the plan runs inside, when any. Nodes stay inside it. */
  worldId: Schema.optional(Schema.String.pipe(Schema.minLength(2), Schema.maxLength(64))),
  nodes: Schema.Array(PlanNodeCreateInput).pipe(Schema.minItems(1), Schema.maxItems(16)),
  edges: Schema.optional(Schema.Array(PlanEdgeCreateInput).pipe(Schema.maxItems(32))),
}) {}

/** Fan-in cap: predecessors ride as handoff sources, which cap at 8. */
export const PLAN_MAX_FAN_IN = HANDOFF_MAX_SOURCES;

/** Replacements per failed node: one bounded retry, never an open loop. */
export const PLAN_MAX_REPLACEMENTS_PER_NODE = 1;

/**
 * Bounded replacement input. Slices must still fit the plan envelope;
 * the rest (skills, badges, scope, grants, verifier) inherits the
 * failed node verbatim so a replan cannot widen what failed.
 */
export class PlanNodeReplaceInput extends Schema.Class<PlanNodeReplaceInput>(
  "PlanNodeReplaceInput",
)({
  objective: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(400)),
  ),
  maxSteps: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.between(1, 100))),
  maxTicks: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.between(1, 200))),
  assigneeHandle: Schema.optional(
    Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  ),
  assigneeAgentId: Schema.optional(Schema.String),
}) {}

/**
 * Scheduler core: keys ready to start. A node is ready when it is still
 * unstarted and every predecessor behind any edge kind holds a success
 * receipt. Unknown statuses never read ready (fail closed). Input order
 * is preserved so ticks are deterministic.
 */
export const readyNodeKeys = (args: {
  readonly nodes: ReadonlyArray<{ readonly key: string; readonly status: string }>;
  readonly edges: ReadonlyArray<{ readonly fromKey: string; readonly toKey: string }>;
  readonly succeededKeys: ReadonlyArray<string>;
}): ReadonlyArray<string> => {
  const succeeded = new Set(args.succeededKeys);
  const predecessors = new Map<string, Array<string>>();
  for (const node of args.nodes) predecessors.set(node.key, []);
  for (const edge of args.edges) {
    if (!predecessors.has(edge.toKey) || !predecessors.has(edge.fromKey)) continue;
    predecessors.get(edge.toKey)!.push(edge.fromKey);
  }
  const ready: Array<string> = [];
  for (const node of args.nodes) {
    if (node.status !== "planned" && node.status !== "ready") continue;
    const preds = predecessors.get(node.key) ?? [];
    if (preds.every((p) => succeeded.has(p))) ready.push(node.key);
  }
  return ready;
};

/**
 * Narrowing guard for grants, worlds, and scopes. A node cites at most
 * what the plan grants: grant ids subset the plan set, and free-text
 * scope plus world id match the plan value or stay absent on both
 * sides (free text has no subset relation, so equality-or-absent is
 * the only honest narrowing). DP2 issues no grant reads, fetches, or
 * external writes of its own, so there is no other surface to widen.
 */
export const nodeNarrowsPlan = (args: {
  readonly plan: {
    readonly capabilityScope?: string | null;
    readonly grantIds: ReadonlyArray<string>;
    readonly worldId?: string | null;
  };
  readonly node: {
    readonly capabilityScope?: string | null;
    readonly grantIds?: ReadonlyArray<string> | null;
    readonly worldId?: string | null;
  };
}): { ok: true } | { ok: false; reason: string } => {
  const planScope = args.plan.capabilityScope?.trim() ?? "";
  const nodeScope = args.node.capabilityScope?.trim() ?? "";
  if (nodeScope !== planScope) {
    return {
      ok: false,
      reason:
        "node capabilityScope must equal the plan scope or stay absent on both (no widening)",
    };
  }
  const allowed = new Set(args.plan.grantIds);
  for (const grantId of args.node.grantIds ?? []) {
    if (!allowed.has(grantId)) {
      return {
        ok: false,
        reason: `node grant ${grantId} is outside the plan grant set (no widening)`,
      };
    }
  }
  const planWorld = args.plan.worldId?.trim() ?? "";
  const nodeWorld = args.node.worldId?.trim() ?? "";
  if (nodeWorld !== planWorld) {
    return {
      ok: false,
      reason: "node worldId must equal the plan world or stay absent on both",
    };
  }
  return { ok: true };
};

/**
 * Verification unlock gate (DP3, pure). Runs when a backing packet
 * reaches a terminal success state, before its output unlocks a
 * successor: the delivery row must carry schema-valid text, every
 * cited source and artifact must resolve, the packet must not widen
 * the node's skills or scope, and the node must state criteria for
 * the verifier to judge. Fail closed with named reasons; a failed
 * gate keeps the successor locked exactly like an unjudged delivery.
 */
export type UnlockArtifact = {
  readonly summary: string;
  readonly scope: string;
};

export const verifyNodeUnlock = (args: {
  readonly node: {
    readonly acceptanceCriteria?: string | null;
    readonly capabilityScope?: string | null;
    readonly requiredSkills: ReadonlyArray<string>;
  };
  readonly packet: {
    readonly requiredSkills: ReadonlyArray<string>;
    readonly capabilityScope?: string | null;
    readonly sources: ReadonlyArray<{ readonly surface: string; readonly ref: string }>;
    readonly artifacts?: ReadonlyArray<{
      readonly surface: string;
      readonly ref: string;
    }> | null;
  };
  /** Completion or delivery row behind the terminal packet. Null means missing. */
  readonly delivery: UnlockArtifact | null;
  /** Live ids the citations were resolved against (packets plus evidence). */
  readonly knownRefs: ReadonlyArray<string>;
}): { ok: true } | { ok: false; reasons: ReadonlyArray<string> } => {
  const reasons: Array<string> = [];
  const criteria = args.node.acceptanceCriteria?.trim() ?? "";
  if (criteria.length < 4) {
    reasons.push("no acceptance criteria to verify against");
  }
  if (!args.delivery) {
    reasons.push("no delivery row behind the terminal packet");
  } else {
    if (args.delivery.summary.trim().length < 10) {
      reasons.push("delivery summary below schema minimum");
    }
    if (args.delivery.scope.trim().length < 4) {
      reasons.push("delivery scope below schema minimum");
    }
  }
  const known = new Set(args.knownRefs);
  for (const source of args.packet.sources) {
    if (!known.has(source.ref)) {
      reasons.push(`unresolved source citation: ${source.surface}:${source.ref}`);
    }
  }
  for (const artifact of args.packet.artifacts ?? []) {
    if (!known.has(artifact.ref)) {
      reasons.push(`unresolved artifact citation: ${artifact.surface}:${artifact.ref}`);
    }
  }
  for (const skill of args.packet.requiredSkills) {
    if (!args.node.requiredSkills.includes(skill)) {
      reasons.push(`skill widened past the node: ${skill}`);
    }
  }
  const nodeScope = args.node.capabilityScope?.trim() ?? "";
  const packetScope = args.packet.capabilityScope?.trim() ?? "";
  if (packetScope !== nodeScope) {
    reasons.push("scope widened past the node");
  }
  return reasons.length === 0 ? { ok: true } : { ok: false, reasons };
};
