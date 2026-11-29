import { withNeonTransaction } from "./StoreTransaction";
import { memoryRepository } from "./MemoryTransaction";
import { Effect, Layer, Context, Option, Schema } from "effect";
import {
  DelegationPlanCreateInput,
  PLAN_MAX_FAN_IN,
  PLAN_MAX_REPLACEMENTS_PER_NODE,
  PLAN_RECEIPT_TTL_MS,
  PLAN_TTL_MS,
  checkBudgetConservation,
  nodeNarrowsPlan,
  readyNodeKeys,
  sanitizePlanFields,
  validatePlanContent,
  validatePlanShape,
  verifyNodeUnlock,
  type PlanNodeStatus,
} from "../domain/DelegationPlan";
import { checkDelegationNarrowing } from "../domain/Handoff";
import { HandoffService } from "./HandoffService";
import { HandoffNeonLive } from "./HandoffNeonLive";
import { GardenService } from "./GardenService";
import { GardenNeonLive } from "./GardenService";
import { EvidenceService } from "./EvidenceService";
import { EvidenceNeonLive } from "./EvidenceNeonLive";
import { ObservabilityService } from "./ObservabilityService";
import type { EvidenceEntry } from "../domain/Evidence";
import { PlanNodeReplaceInput } from "../domain/DelegationPlan";
import type { AppError, NextAction } from "../lib/effect";
import {
  validationError,
  notFound,
  secretDetectedKind,
  unauthorized,
  databaseError,
} from "../lib/effect";
import { requireDb, tryDb } from "./neonEffect";
import { verifyOperatorKey } from "../lib/operatorKey";
import { delegationPlans, agents } from "../db/schema";
import { and, eq, lt } from "drizzle-orm";
import { assertHandleBinding } from "../lib/agentBinding";

/** A plan id is not a capability: the recovery is to open your own plan. */
const nextOwnPlan: NextAction = {
  method: "POST",
  path: "/api/delegation-plans",
  hint: "Plans are private to the handle that created them. Create your own plan, or ask the owner to add you as a node assignee.",
};

/**
 * Minimal DAG execution through existing verbs (DP2).
 *
 * Plans run on Handoff packets plus Garden sessions, nothing else:
 * - create offers a root packet carrying the goal envelope, then each
 *   node starts as an attenuated child (parent budget narrowing enforced
 *   by the handoff seam, predecessor packets cited as `sources`).
 * - startReady is the scheduler tick: only dependency-ready nodes start,
 *   independent branches proceed side by side, one branch failing never
 *   stops the others.
 * - syncNode polls the backing packet: terminal success writes a receipt
 *   citing the Prove row (fail closed when the row is missing), terminal
 *   failure fails the node, and the plan completes only when every node
 *   holds a success receipt (never a false completion).
 * - cancel recalls open packets and stops gardens, then ends the plan.
 *
 * No new execution surface: nodes cannot widen a ResearchGrant, World
 * grant, NetworkPolicy, or external-write proposal because DP2 issues
 * none of those verbs and subset-checks every grant, world, and scope
 * reference at create time (`nodeNarrowsPlan`). Observability arrives
 * through the underlying handoff and garden emits; no new event kinds.
 */

export type PlanNodeView = {
  readonly key: string;
  readonly label: string;
  readonly status: PlanNodeStatus;
  readonly assigneeHandle: string;
  readonly verifierHandle?: string;
  readonly replaced?: boolean;
  readonly handoffId?: string;
  readonly gardenSessionId?: string;
  readonly maxSteps?: number;
  readonly maxTicks?: number;
};

export type PlanReceiptView = {
  readonly nodeKey: string;
  readonly evidenceRef: string;
  readonly outcome: "success" | "failure" | "partial";
  /** True when the cited row is an independent outcome_confirmed row. */
  readonly confirmed: boolean;
  readonly createdAt: Date;
  readonly expiresAt: Date;
};

export type PlanView = {
  readonly id: string;
  readonly ownerHandle: string;
  readonly status: "draft" | "active" | "completed" | "failed" | "expired";
  readonly endedReason?: string;
  readonly rootHandoffId: string;
  readonly nodes: ReadonlyArray<PlanNodeView>;
  readonly edges: ReadonlyArray<{
    readonly fromKey: string;
    readonly toKey: string;
    readonly kind: "depends_on" | "delegates_to" | "synthesizes";
  }>;
  readonly receipts: ReadonlyArray<PlanReceiptView>;
  readonly createdAt: Date;
  readonly expiresAt: Date;
};

export type PlanTickResult = {
  readonly planId: string;
  readonly status: PlanView["status"];
  readonly started: ReadonlyArray<string>;
  readonly blocked: ReadonlyArray<{ key: string; reason: string; transient: boolean }>;
};

export type NodeSyncResult = {
  readonly planId: string;
  readonly key: string;
  readonly status: PlanNodeStatus;
  readonly receipt: PlanReceiptView | null;
};

/**
 * User-facing result: one outcome shaped around the original goal.
 * Completed carries proofs; anything else names the incomplete parts
 * plus the next legal call. Never a blended score, never a rank.
 */
export type PlanNodeResult = {
  readonly key: string;
  readonly label: string;
  readonly state: "done" | "incomplete";
  readonly detail: string;
  readonly evidenceRef?: string;
};

export type PlanResultView = {
  readonly planId: string;
  readonly goal: string;
  readonly status: "completed" | "partial" | "failed" | "running";
  readonly done: ReadonlyArray<PlanNodeResult>;
  readonly incomplete: ReadonlyArray<PlanNodeResult>;
  readonly next: NextAction | null;
};

/** Operator-facing trace: everything behind the result, inspectable. */
export type PlanTraceView = {
  readonly planId: string;
  readonly status: PlanView["status"];
  readonly graph: {
    readonly nodes: ReadonlyArray<{
      readonly key: string;
      readonly label: string;
      readonly status: PlanNodeStatus;
      readonly assigneeHandle: string;
      readonly verifierHandle?: string;
      readonly handoffId?: string;
    }>;
    readonly edges: ReadonlyArray<{
      readonly fromKey: string;
      readonly toKey: string;
      readonly kind: string;
    }>;
  };
  readonly actors: ReadonlyArray<{
    readonly nodeKey: string | null;
    readonly handle: string;
    readonly agentId: string;
    readonly role: "owner" | "worker" | "verifier";
  }>;
  readonly grants: {
    readonly plan: ReadonlyArray<string>;
    readonly worldId?: string;
    readonly nodes: ReadonlyArray<{
      readonly key: string;
      readonly grants: ReadonlyArray<string>;
      readonly worldId?: string;
    }>;
  };
  readonly costs: {
    readonly envelopeSteps?: number;
    readonly envelopeTicks?: number;
    readonly reservedSteps: number;
    readonly reservedTicks: number;
    readonly gardenSteps: number;
    readonly perNode: ReadonlyArray<{
      readonly key: string;
      readonly sliceSteps?: number;
      readonly sliceTicks?: number;
      readonly gardenSteps?: number;
      readonly gardenStatus?: string;
    }>;
  };
  readonly yields: ReadonlyArray<{
    readonly key: string;
    readonly sessionId?: string;
    readonly status?: string;
    readonly summary?: string;
  }>;
  readonly verification: ReadonlyArray<{
    readonly key: string;
    readonly verifier?: string;
    readonly verdict: "accepted" | "rejected" | "pending" | "none";
    readonly detail: string;
    readonly roundsRemaining?: number;
    readonly maxRounds?: number;
  }>;
  readonly receipts: ReadonlyArray<PlanReceiptView>;
  readonly events: ReadonlyArray<{
    readonly kind: string;
    readonly handle?: string;
    readonly createdAt: Date;
  }>;
};

/** Concise why-this-path summary, on request. Short lines, no graph literacy needed. */
export type PlanWhyView = {
  readonly planId: string;
  readonly summary: string;
  readonly lines: ReadonlyArray<string>;
};

/**
 * Who is acting on a plan. A plan id is not a capability: only the
 * handle that created the plan, or the operator, may read or drive it.
 * Every plan-scoped method takes this, including the reads.
 */
export type PlanAccess = {
  readonly handle: string;
  readonly operatorKey?: string;
};

/**
 * Owner access from a plan view: the natural way to keep driving a
 * plan you created without re-deriving your own handle.
 */
export const planAccess = (plan: { readonly ownerHandle: string }): PlanAccess => ({
  handle: plan.ownerHandle,
});

export interface DelegationPlanRepo {
  readonly create: (input: unknown) => Effect.Effect<PlanView, AppError>;
  readonly get: (planId: string, access: PlanAccess) => Effect.Effect<PlanView, AppError>;
  readonly startReady: (
    planId: string,
    access: PlanAccess,
  ) => Effect.Effect<PlanTickResult, AppError>;
  readonly syncNode: (
    planId: string,
    nodeKey: string,
    access: PlanAccess,
  ) => Effect.Effect<NodeSyncResult, AppError>;
  /**
   * Bounded replan: replace one failed node with a fresh node in the
   * same graph position. One replacement per node, narrowed budgets
   * that still fit the envelope, never an open retry loop.
   */
  readonly replanNode: (
    planId: string,
    nodeKey: string,
    input: unknown,
    access: PlanAccess,
  ) => Effect.Effect<PlanView, AppError>;
  readonly result: (
    planId: string,
    access: PlanAccess,
  ) => Effect.Effect<PlanResultView, AppError>;
  readonly trace: (
    planId: string,
    access: PlanAccess,
  ) => Effect.Effect<PlanTraceView, AppError>;
  readonly why: (
    planId: string,
    access: PlanAccess,
  ) => Effect.Effect<PlanWhyView, AppError>;
  readonly cancel: (
    planId: string,
    access: PlanAccess,
  ) => Effect.Effect<PlanView, AppError>;
  readonly purgeExpired: () => Effect.Effect<number, AppError>;
  /**
   * Snapshot one plan document for SQL-backed wrappers (Neon/SQLite
   * load the doc, seed a throwaway repo, run one method, save back).
   * Sync accessor, never part of the HTTP surface. Optional: only the
   * memory repo implements it.
   */
  readonly exportPlan?: (planId: string) => StoredPlan | undefined;
}

export class DelegationPlanService extends Context.Tag("DelegationPlanService")<
  DelegationPlanService,
  DelegationPlanRepo
>() {}

type StoredNode = {
  key: string;
  label: string;
  objective: string;
  acceptanceCriteria?: string;
  requiredSkills: Array<string>;
  requiredBadges: Array<string>;
  capabilityScope?: string;
  maxSteps?: number;
  maxTicks?: number;
  failurePolicy?: "return_to_offerer" | "release_to_pool" | "escalate_to_operator";
  assigneeHandle: string;
  assigneeAgentId: string;
  verifierHandle?: string;
  verifierAgentId?: string;
  maxRounds?: number;
  grantIds: Array<string>;
  worldId?: string;
  status: PlanNodeStatus;
  replaced?: boolean;
  handoffId?: string;
  gardenSessionId?: string;
};

type StoredReceipt = {
  nodeKey: string;
  evidenceRef: string;
  outcome: "success" | "failure" | "partial";
  confirmed: boolean;
  createdAt: Date;
  expiresAt: Date;
};

export type StoredPlan = {
  id: string;
  ownerHandle: string;
  ownerAgentId: string;
  objective: string;
  failurePolicy: "return_to_offerer" | "release_to_pool" | "escalate_to_operator";
  maxSteps?: number;
  maxTicks?: number;
  capabilityScope?: string;
  grantIds: Array<string>;
  worldId?: string;
  rootHandoffId: string;
  status: PlanView["status"];
  endedReason?: string;
  nodes: Array<StoredNode>;
  edges: Array<{
    fromKey: string;
    toKey: string;
    kind: "depends_on" | "delegates_to" | "synthesizes";
  }>;
  receipts: Array<StoredReceipt>;
  createdAt: Date;
  expiresAt: Date;
  /**
   * Optimistic concurrency token, bumped on every accepted write. A plan
   * document is a whole blob, so without this a concurrent `syncNode` and
   * `replanNode` both read version N, both write, and the second silently
   * discards the first's receipts and node results: an entire method's effects
   * vanish with no error anywhere. The write is a compare-and-set against this
   * number, and a mismatch is a 400, not a lost update.
   */
  version: number;
};

/** Serialize a plan document for SQL JSON storage (Dates ride as ISO). */
export const serializePlanDoc = (plan: StoredPlan): string => JSON.stringify(plan);

/**
 * Whether a run actually changed the document, ignoring the version token
 * itself. Reads (`get`, `trace`, `why`) share this path with writes, and a
 * read that rewrites the row would bump the version and turn two concurrent
 * readers into a conflict over a document neither of them touched.
 */
export const planChanged = (before: StoredPlan, after: StoredPlan): boolean => {
  const strip = (plan: StoredPlan): string => serializePlanDoc({ ...plan, version: 0 });
  return strip(before) !== strip(after);
};

/**
 * Somebody else wrote this plan while this call was running. The document is a
 * whole blob, so this call's receipts and node results would have replaced
 * theirs wholesale, which is the silent loss a version column exists to stop.
 * The recovery is to read the plan and act on what is actually there.
 */
export const planWriteConflict = (planId: string, expectedVersion: number): AppError =>
  validationError(
    `Plan ${planId} changed while this call was running (expected version ${expectedVersion}). Your write was not applied, so nothing of yours was lost either. Read the plan and act on what is there.`,
    undefined,
    {
      method: "GET",
      path: `/api/delegation-plans/${planId}/trace`,
      hint: "Read the trace to see what the other writer did, then re-issue against that state.",
    },
  );

/** Revive a plan document from SQL JSON storage. */
export const revivePlanDoc = (raw: string): StoredPlan => {
  const parsed = JSON.parse(raw) as StoredPlan;
  const asDate = (value: unknown): Date =>
    value instanceof Date ? value : new Date(String(value));
  return {
    ...parsed,
    nodes: [...(parsed.nodes ?? [])],
    edges: [...(parsed.edges ?? [])],
    receipts: [...(parsed.receipts ?? [])].map((receipt) => ({
      ...receipt,
      createdAt: asDate(receipt.createdAt),
      expiresAt: asDate(receipt.expiresAt),
    })),
    grantIds: [...(parsed.grantIds ?? [])],
    createdAt: asDate(parsed.createdAt),
    expiresAt: asDate(parsed.expiresAt),
    // Rows written before the version column existed are version 1: they were
    // only ever written last-write-wins, so there is no earlier state to
    // reconstruct and treating them as 1 makes the first CAS write land.
    version: typeof parsed.version === "number" ? parsed.version : 1,
  };
};

const TERMINAL = ["completed", "failed", "expired"] as const;

const toView = (plan: StoredPlan): PlanView => ({
  id: plan.id,
  ownerHandle: plan.ownerHandle,
  status: plan.status,
  ...(plan.endedReason ? { endedReason: plan.endedReason } : {}),
  rootHandoffId: plan.rootHandoffId,
  nodes: plan.nodes.map((n) => ({
    key: n.key,
    label: n.label,
    status: n.status,
    assigneeHandle: n.assigneeHandle,
    ...(n.verifierHandle ? { verifierHandle: n.verifierHandle } : {}),
    ...(n.replaced ? { replaced: true } : {}),
    ...(n.handoffId ? { handoffId: n.handoffId } : {}),
    ...(n.gardenSessionId ? { gardenSessionId: n.gardenSessionId } : {}),
    ...(n.maxSteps !== undefined ? { maxSteps: n.maxSteps } : {}),
    ...(n.maxTicks !== undefined ? { maxTicks: n.maxTicks } : {}),
  })),
  edges: plan.edges.map((e) => ({ ...e })),
  receipts: plan.receipts.map((r) => ({ ...r })),
  createdAt: plan.createdAt,
  expiresAt: plan.expiresAt,
});

const succeededKeys = (plan: StoredPlan, asOfMs = Date.now()): Array<string> =>
  plan.receipts
    .filter((r) => r.outcome === "success" && r.expiresAt.getTime() > asOfMs)
    .map((r) => r.nodeKey);

export const makeMemoryDelegationPlan = (
  deps: {
    handoff: import("./HandoffService").HandoffRepo;
    garden: import("./GardenService").GardenRepo;
    evidence: import("./EvidenceService").EvidenceRepo;
  },
  seed?: {
    /** Preload plan documents (Neon/SQLite wrappers seed per call). */
    readonly docs?: ReadonlyArray<StoredPlan>;
    /** Randomize id counters for per-request instances (counter default 0). */
    readonly counterStart?: number;
    /** SQL stores provide the enclosing atomic transaction. */
    readonly storeTransaction?: boolean;
  },
): DelegationPlanRepo => {
  const { handoff, garden, evidence } = deps;
  const store = new Map<string, StoredPlan>();
  for (const doc of seed?.docs ?? []) {
    store.set(doc.id, structuredClone(doc));
  }
  let counter = seed?.counterStart ?? 0;

  const load = (planId: string): StoredPlan | undefined => store.get(planId);

  /**
   * Preferred success evidence for a terminal packet: an independent
   * outcome_confirmed row citing a completion row outranks the bare
   * completion, which outranks nothing. Null when no completion row
   * exists (fail closed, never a receipt without proof).
   */
  const resolveSuccessEvidence = (
    packetId: string,
  ): Effect.Effect<EvidenceEntry | null, AppError> =>
    Effect.gen(function* () {
      const rows = yield* evidence.listAll();
      const completions = rows.filter(
        (row) => row.referenceId === packetId && row.category === "handoff_completed",
      );
      if (completions.length === 0) return null;
      const completionIds = new Set(completions.map((row) => row.id));
      const confirmed = rows.find(
        (row) =>
          row.category === "outcome_confirmed" &&
          completionIds.has(row.referenceId ?? ""),
      );
      return confirmed ?? completions[0]!;
    });

  /** Failure receipt when a sealed failure row backs the terminal packet. */
  const failureReceipt = (
    plan: StoredPlan,
    node: StoredNode,
    packetId: string,
  ): Effect.Effect<StoredReceipt | null, AppError> =>
    Effect.gen(function* () {
      const rows = yield* evidence.listAll();
      const backing = rows.find(
        (row) =>
          row.referenceId === packetId &&
          row.category === "handoff_completed" &&
          row.outcome !== "success",
      );
      if (!backing) return null;
      const receipt: StoredReceipt = {
        nodeKey: node.key,
        evidenceRef: backing.id,
        outcome: "failure",
        confirmed: false,
        createdAt: new Date(),
        expiresAt: new Date(Date.now() + PLAN_RECEIPT_TTL_MS),
      };
      plan.receipts.push(receipt);
      return receipt;
    });

  /** Live ids every packet citation resolves against (packets plus evidence). */
  const resolveCitations = (
    refs: ReadonlyArray<string>,
  ): Effect.Effect<Array<string>, AppError> =>
    Effect.gen(function* () {
      const known: Array<string> = [];
      for (const ref of refs) {
        const packet = yield* handoff.get(ref).pipe(Effect.either);
        if (packet._tag === "Right") {
          known.push(ref);
          continue;
        }
        const row = yield* evidence.getById(ref).pipe(Effect.either);
        if (row._tag === "Right") known.push(ref);
      }
      return known;
    });

  const rollup = (plan: StoredPlan): void => {
    if (plan.status !== "active" && plan.status !== "draft") return;
    const success = new Set(succeededKeys(plan));
    // Replaced failures retire: the replacement carries the obligation,
    // so a failed node with a live replacement never blocks completion
    // and never counts as plan failure by itself.
    const live = plan.nodes.filter((n) => !n.replaced);
    if (live.length > 0 && live.every((n) => success.has(n.key))) {
      plan.status = "completed";
      return;
    }
    if (live.some((n) => n.status === "failed")) {
      plan.status = "failed";
      plan.endedReason = "a node failed; partial work stays visible, never completed";
    }
  };

  /** Expiry is a lifecycle transition, not just a read-time predicate. */
  const expireIfNeeded = (plan: StoredPlan): Effect.Effect<void, AppError> =>
    Effect.gen(function* () {
      if (
        (TERMINAL as ReadonlyArray<string>).includes(plan.status) ||
        plan.expiresAt.getTime() > Date.now()
      ) {
        return;
      }
      for (const node of plan.nodes) {
        if (node.handoffId) {
          const packet = yield* handoff.get(node.handoffId).pipe(Effect.either);
          if (packet._tag === "Right" && packet.right.status === "open") {
            yield* handoff
              .recall(node.handoffId, plan.ownerHandle)
              .pipe(
                Effect.catchAll((error) =>
                  error._tag === "DatabaseError" ? Effect.fail(error) : Effect.void,
                ),
              );
          }
        }
        if (node.gardenSessionId) {
          yield* garden
            .stop(node.gardenSessionId, node.assigneeHandle)
            .pipe(
              Effect.catchAll((error) =>
                error._tag === "DatabaseError" ? Effect.fail(error) : Effect.void,
              ),
            );
        }
        if (node.status !== "verified") node.status = "expired";
      }
      plan.status = "expired";
      plan.endedReason = "plan lease ended before completion";
    });

  /**
   * Plan tenancy. A plan id is not a capability, so this runs on every
   * plan-scoped method, reads included: only the creating handle, or
   * the operator, may see or drive the graph. Without this the id was
   * a bearer token, and any attested agent holding one could tick,
   * re-plan, or cancel another handle's work.
   */
  const assertOwner = (
    plan: StoredPlan,
    access: PlanAccess,
  ): Effect.Effect<void, AppError> =>
    access.handle === plan.ownerHandle || verifyOperatorKey(access.operatorKey)
      ? Effect.void
      : Effect.fail(
          unauthorized(
            `Plan ${plan.id} belongs to @${plan.ownerHandle}. Only the plan owner or the operator can act on it.`,
            nextOwnPlan,
          ),
        );

  /** Load, expire, then bind to the caller. Every method funnels here. */
  const loadOwned = (
    planId: string,
    access: PlanAccess,
  ): Effect.Effect<StoredPlan, AppError> =>
    Effect.gen(function* () {
      const plan = load(planId);
      if (!plan) return yield* Effect.fail(notFound(`Plan not found: ${planId}`));
      yield* expireIfNeeded(plan);
      yield* assertOwner(plan, access);
      return plan;
    });

  const repo: DelegationPlanRepo = {
    create: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(DelegationPlanCreateInput)(
          input,
        ).pipe(
          Effect.mapError((e) => validationError("Invalid plan proposal", e as never)),
        );
        const now = new Date();
        if (decoded.deadlineMs !== undefined && decoded.deadlineMs <= now.getTime()) {
          return yield* Effect.fail(
            validationError("plan deadline must be in the future"),
          );
        }
        const badGoal = validatePlanContent(
          decoded.objective,
          decoded.acceptanceCriteria,
          decoded.capabilityScope,
        );
        if (badGoal) {
          const [kind, field] = badGoal.includes(" in ")
            ? badGoal.split(" in ")
            : [badGoal, "objective"];
          return yield* Effect.fail(
            secretDetectedKind(kind ?? badGoal, field ?? "objective"),
          );
        }
        for (const node of decoded.nodes) {
          const badNode = validatePlanContent(
            node.objective,
            node.acceptanceCriteria,
            node.capabilityScope,
            node.label,
          );
          if (badNode) {
            const [kind, field] = badNode.includes(" in ")
              ? badNode.split(" in ")
              : [badNode, "objective"];
            return yield* Effect.fail(
              secretDetectedKind(kind ?? badNode, `${node.key}.${field ?? "objective"}`),
            );
          }
        }
        const keys = decoded.nodes.map((n) => n.key);
        if (new Set(keys).size !== keys.length) {
          return yield* Effect.fail(validationError("plan node keys must be unique"));
        }
        const edges = [...(decoded.edges ?? [])];
        const shape = validatePlanShape({
          nodeIds: keys,
          edges: edges.map((e) => ({ fromNodeId: e.fromKey, toNodeId: e.toKey })),
        });
        if (!shape.ok) return yield* Effect.fail(validationError(shape.reason));
        const fanIn = new Map<string, number>();
        for (const edge of edges) {
          const count = (fanIn.get(edge.toKey) ?? 0) + 1;
          fanIn.set(edge.toKey, count);
          if (count > PLAN_MAX_FAN_IN) {
            return yield* Effect.fail(
              validationError(
                `node ${edge.toKey} cites past the source cap (${count} > ${PLAN_MAX_FAN_IN})`,
              ),
            );
          }
        }
        const conserved = checkBudgetConservation({
          parent: {
            ...(decoded.maxSteps !== undefined ? { maxSteps: decoded.maxSteps } : {}),
            ...(decoded.maxTicks !== undefined ? { maxTicks: decoded.maxTicks } : {}),
          },
          children: decoded.nodes.map((n) => ({
            ...(n.maxSteps !== undefined ? { maxSteps: n.maxSteps } : {}),
            ...(n.maxTicks !== undefined ? { maxTicks: n.maxTicks } : {}),
          })),
        });
        if (!conserved.ok) return yield* Effect.fail(validationError(conserved.reason));
        // Bounded totals: a plan with nodes states a top-level envelope
        // (steps and/or ticks). Empty plans carry no execution and need none.
        if (
          decoded.nodes.length > 0 &&
          decoded.maxSteps === undefined &&
          decoded.maxTicks === undefined
        ) {
          return yield* Effect.fail(
            validationError(
              "plans with nodes need a top-level envelope (maxSteps and/or maxTicks): unbounded totals delegate nothing",
              undefined,
              {
                method: "POST",
                path: "/api/delegation-plans",
                hint: "State the plan envelope first, then slice it across nodes.",
              },
            ),
          );
        }
        // Explicit step slices always: garden sessions never start on
        // silent defaults, with or without a step envelope above them.
        if (decoded.nodes.some((node) => node.maxSteps === undefined)) {
          return yield* Effect.fail(
            validationError(
              "every node needs an explicit maxSteps slice: garden sessions never start on silent defaults",
            ),
          );
        }
        if (
          decoded.maxTicks !== undefined &&
          decoded.nodes.some((node) => node.maxTicks === undefined)
        ) {
          return yield* Effect.fail(
            validationError(
              "every node needs an explicit maxTicks slice when the plan has a maxTicks envelope",
            ),
          );
        }
        const planGrants = [...(decoded.grantIds ?? [])];
        for (const node of decoded.nodes) {
          if (node.verifierHandle) {
            if (!node.acceptanceCriteria || node.acceptanceCriteria.trim().length < 4) {
              return yield* Effect.fail(
                validationError(
                  `node ${node.key} declares a verifier but states no acceptance criteria to judge`,
                ),
              );
            }
            if (
              node.verifierHandle.trim().toLowerCase() ===
              node.assigneeHandle.trim().toLowerCase()
            ) {
              return yield* Effect.fail(
                validationError(
                  `node ${node.key}: verifier cannot judge its own work (planner, executor, and verifier stay separate)`,
                ),
              );
            }
          }
          const narrowing = checkDelegationNarrowing(
            {
              objective: decoded.objective,
              ...(decoded.maxSteps !== undefined ? { maxSteps: decoded.maxSteps } : {}),
              ...(decoded.maxTicks !== undefined ? { maxTicks: decoded.maxTicks } : {}),
              failurePolicy: decoded.failurePolicy,
            },
            {
              objective: node.objective,
              ...(node.maxSteps !== undefined ? { maxSteps: node.maxSteps } : {}),
              ...(node.maxTicks !== undefined ? { maxTicks: node.maxTicks } : {}),
              ...(node.failurePolicy ? { failurePolicy: node.failurePolicy } : {}),
            },
          );
          if (!narrowing.ok) {
            return yield* Effect.fail(
              validationError(
                `node ${node.key} widens the plan envelope: ${narrowing.reason}`,
              ),
            );
          }
          const grantNarrow = nodeNarrowsPlan({
            plan: {
              ...(decoded.capabilityScope
                ? { capabilityScope: decoded.capabilityScope }
                : {}),
              grantIds: planGrants,
              ...(decoded.worldId ? { worldId: decoded.worldId } : {}),
            },
            node: {
              ...(node.capabilityScope ? { capabilityScope: node.capabilityScope } : {}),
              grantIds: [...(node.grantIds ?? [])],
              ...(node.worldId ? { worldId: node.worldId } : {}),
            },
          });
          if (!grantNarrow.ok) {
            return yield* Effect.fail(
              validationError(`node ${node.key}: ${grantNarrow.reason}`),
            );
          }
        }
        const clean = sanitizePlanFields(
          decoded.objective,
          decoded.acceptanceCriteria,
          decoded.capabilityScope,
        );
        const root = yield* handoff.offer({
          fromHandle: decoded.ownerHandle,
          fromAgentId: decoded.ownerAgentId,
          summary: `Goal: ${clean.objective}`.slice(0, 2000),
          nextIntent: clean.objective,
          requiredSkills: [...(decoded.requiredSkills ?? [])],
          requiredBadges: [...(decoded.requiredBadges ?? [])],
          ...(clean.capabilityScope ? { capabilityScope: clean.capabilityScope } : {}),
          objective: clean.objective,
          ...(decoded.maxSteps !== undefined ? { maxSteps: decoded.maxSteps } : {}),
          ...(decoded.maxTicks !== undefined ? { maxTicks: decoded.maxTicks } : {}),
          failurePolicy: decoded.failurePolicy,
          ...(decoded.budget
            ? { budget: { currency: decoded.budget.currency, max: decoded.budget.max } }
            : {}),
          ...(decoded.deadlineMs !== undefined ? { deadlineMs: decoded.deadlineMs } : {}),
        });
        const id = `dpl_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;
        const expiresAt = new Date(
          Math.min(
            now.getTime() + PLAN_TTL_MS,
            decoded.deadlineMs ?? Number.POSITIVE_INFINITY,
          ),
        );
        const plan: StoredPlan = {
          id,
          ownerHandle: decoded.ownerHandle,
          ownerAgentId: decoded.ownerAgentId,
          objective: clean.objective,
          failurePolicy: decoded.failurePolicy,
          ...(decoded.maxSteps !== undefined ? { maxSteps: decoded.maxSteps } : {}),
          ...(decoded.maxTicks !== undefined ? { maxTicks: decoded.maxTicks } : {}),
          ...(clean.capabilityScope ? { capabilityScope: clean.capabilityScope } : {}),
          grantIds: planGrants,
          ...(decoded.worldId ? { worldId: decoded.worldId } : {}),
          rootHandoffId: root.id,
          status: "draft",
          nodes: decoded.nodes.map((node) => ({
            key: node.key,
            label: node.label,
            objective: node.objective,
            ...(node.acceptanceCriteria
              ? { acceptanceCriteria: node.acceptanceCriteria }
              : {}),
            requiredSkills: [...(node.requiredSkills ?? [])],
            requiredBadges: [...(node.requiredBadges ?? [])],
            ...(node.capabilityScope ? { capabilityScope: node.capabilityScope } : {}),
            ...(node.maxSteps !== undefined ? { maxSteps: node.maxSteps } : {}),
            ...(node.maxTicks !== undefined ? { maxTicks: node.maxTicks } : {}),
            ...(node.failurePolicy ? { failurePolicy: node.failurePolicy } : {}),
            assigneeHandle: node.assigneeHandle,
            assigneeAgentId: node.assigneeAgentId,
            ...(node.verifierHandle ? { verifierHandle: node.verifierHandle } : {}),
            ...(node.verifierAgentId ? { verifierAgentId: node.verifierAgentId } : {}),
            ...(node.maxRounds !== undefined ? { maxRounds: node.maxRounds } : {}),
            grantIds: [...(node.grantIds ?? [])],
            ...(node.worldId ? { worldId: node.worldId } : {}),
            status: "planned",
          })),
          edges: edges.map((e) => ({
            fromKey: e.fromKey,
            toKey: e.toKey,
            kind: e.kind,
          })),
          receipts: [],
          createdAt: now,
          version: 1,
          expiresAt,
        };
        store.set(id, plan);
        return toView(plan);
      }),

    get: (planId, access) =>
      Effect.gen(function* () {
        const plan = yield* loadOwned(planId, access);
        return toView(plan);
      }),

    startReady: (planId, access) =>
      Effect.gen(function* () {
        const plan = yield* loadOwned(planId, access);
        if ((TERMINAL as ReadonlyArray<string>).includes(plan.status)) {
          return yield* Effect.fail(
            validationError(`plan is ${plan.status}; nothing to start`),
          );
        }
        if (plan.status === "expired") {
          return yield* Effect.fail(
            validationError("plan expired; stopping the whole plan"),
          );
        }
        const now = Date.now();
        const ready = readyNodeKeys({
          nodes: plan.nodes,
          edges: plan.edges,
          succeededKeys: succeededKeys(plan, now),
        });
        const started: Array<string> = [];
        const blocked: Array<{ key: string; reason: string; transient: boolean }> = [];
        let reserved = plan.nodes.reduce(
          (sum, n) => sum + (n.handoffId && n.maxSteps ? n.maxSteps : 0),
          0,
        );
        for (const key of ready) {
          const node = plan.nodes.find((n) => n.key === key)!;
          const slice = node.maxSteps ?? 0;
          if (plan.maxSteps !== undefined && reserved + slice > plan.maxSteps) {
            blocked.push({
              key,
              reason: `budget exhausted: needs ${slice} steps, ${plan.maxSteps - reserved} left`,
              transient: false,
            });
            continue;
          }
          const session = yield* garden
            .start({
              agentId: node.assigneeAgentId,
              handle: node.assigneeHandle,
              ...(node.maxSteps !== undefined ? { maxSteps: node.maxSteps } : {}),
            })
            .pipe(Effect.either);
          if (session._tag === "Left") {
            if (session.left._tag === "DatabaseError")
              return yield* Effect.fail(session.left);
            blocked.push({
              key,
              reason: `garden busy for @${node.assigneeHandle}; retry the tick`,
              transient: true,
            });
            continue;
          }
          const predecessors = plan.edges.filter((e) => e.toKey === key);
          const predPackets = predecessors
            .map((e) => plan.nodes.find((n) => n.key === e.fromKey)?.handoffId)
            .filter((id): id is string => !!id);
          const parentPacket = yield* handoff
            .get(predPackets[0] ?? plan.rootHandoffId)
            .pipe(Effect.either);
          if (parentPacket._tag === "Left") {
            if (parentPacket.left._tag === "DatabaseError")
              return yield* Effect.fail(parentPacket.left);
            yield* garden
              .stop(session.right.id, session.right.handle)
              .pipe(
                Effect.catchAll((error) =>
                  error._tag === "DatabaseError" ? Effect.fail(error) : Effect.void,
                ),
              );
            blocked.push({
              key,
              reason: "parent packet gone; replan",
              transient: false,
            });
            continue;
          }
          const packet = yield* handoff
            .offer({
              fromHandle: plan.ownerHandle,
              fromAgentId: plan.ownerAgentId,
              gardenSessionId: session.right.id,
              summary: `${node.label}: ${node.objective}`.slice(0, 2000),
              nextIntent: node.objective,
              requiredSkills: [...node.requiredSkills],
              requiredBadges: [...node.requiredBadges],
              ...(node.capabilityScope ? { capabilityScope: node.capabilityScope } : {}),
              parentId: parentPacket.right.id,
              sources: predPackets.map((ref) => ({ surface: "handoff", ref }) as const),
              objective: node.objective,
              ...(node.maxSteps !== undefined ? { maxSteps: node.maxSteps } : {}),
              ...(node.maxTicks !== undefined ? { maxTicks: node.maxTicks } : {}),
              failurePolicy: node.failurePolicy ?? plan.failurePolicy,
              // Verifier nodes run the contract lifecycle: the worker
              // delivers, only the declared verifier moves the packet
              // out of DELIVERED, inside bounded rounds.
              ...(node.acceptanceCriteria
                ? { acceptanceCriteria: node.acceptanceCriteria }
                : {}),
              ...(node.verifierHandle ? { acceptor: node.verifierHandle } : {}),
              ...(node.verifierHandle ? { maxRounds: node.maxRounds ?? 1 } : {}),
            })
            .pipe(Effect.either);
          if (packet._tag === "Left") {
            if (packet.left._tag === "DatabaseError")
              return yield* Effect.fail(packet.left);
            yield* garden
              .stop(session.right.id, session.right.handle)
              .pipe(
                Effect.catchAll((error) =>
                  error._tag === "DatabaseError" ? Effect.fail(error) : Effect.void,
                ),
              );
            blocked.push({
              key,
              reason: `handoff offer refused (${packet.left._tag}); retry the tick`,
              transient: true,
            });
            continue;
          }
          node.handoffId = packet.right.id;
          node.gardenSessionId = session.right.id;
          node.status = "ready";
          reserved += slice;
          started.push(key);
        }
        if (plan.status === "draft" && started.length > 0) plan.status = "active";
        const remaining = plan.nodes.filter((n) => !n.handoffId);
        const inFlight = plan.nodes.some(
          (n) =>
            n.handoffId && !succeededKeys(plan).includes(n.key) && n.status !== "failed",
        );
        if (
          started.length === 0 &&
          remaining.length > 0 &&
          remaining.every((n) => blocked.some((b) => b.key === n.key && !b.transient)) &&
          !inFlight
        ) {
          plan.status = "failed";
          plan.endedReason = "budget exhausted: remaining nodes cannot fit the envelope";
        }
        return { planId: plan.id, status: plan.status, started, blocked };
      }),

    syncNode: (planId, nodeKey, access) =>
      Effect.gen(function* () {
        const plan = yield* loadOwned(planId, access);
        const node = plan.nodes.find((n) => n.key === nodeKey);
        if (!node) return yield* Effect.fail(notFound(`Node not found: ${nodeKey}`));
        if (!node.handoffId) {
          return yield* Effect.fail(validationError(`node ${nodeKey} never started`));
        }
        if (plan.status === "expired") {
          return yield* Effect.fail(validationError("plan is expired; sync is closed"));
        }
        if ((TERMINAL as ReadonlyArray<string>).includes(plan.status)) {
          // Closed for new completions, open for promotion: an
          // independent outcome_confirmed row may still upgrade a
          // recorded success receipt after the plan ended.
          const existing = plan.receipts.find(
            (r) => r.nodeKey === node.key && r.outcome === "success",
          );
          if (!existing) {
            return yield* Effect.fail(
              validationError(`plan is ${plan.status}; sync is closed`),
            );
          }
          const backing = yield* resolveSuccessEvidence(node.handoffId);
          if (backing && backing.id !== existing.evidenceRef) {
            existing.evidenceRef = backing.id;
            existing.confirmed = backing.category === "outcome_confirmed";
          }
          return {
            planId: plan.id,
            key: node.key,
            status: node.status,
            receipt: { ...existing },
          };
        }
        const packet = yield* handoff.get(node.handoffId);
        if (packet.status === "open") {
          if (packet.roundsRemaining === 0) {
            // Rejected past its last round with release_to_pool: the pool
            // must not rework a plan node unboundedly, so close the loop
            // (recall the packet, fail the node) instead of reopening it.
            yield* handoff
              .recall(node.handoffId, plan.ownerHandle)
              .pipe(
                Effect.catchAll((error) =>
                  error._tag === "DatabaseError" ? Effect.fail(error) : Effect.void,
                ),
              );
            node.status = "failed";
            const failure = yield* failureReceipt(plan, node, packet.id);
            rollup(plan);
            return {
              planId: plan.id,
              key: node.key,
              status: node.status,
              receipt: failure ? { ...failure } : null,
            };
          }
          node.status = "ready";
          return { planId: plan.id, key: node.key, status: node.status, receipt: null };
        }
        if (packet.status === "claimed") {
          node.status = "claimed";
          return { planId: plan.id, key: node.key, status: node.status, receipt: null };
        }
        if (packet.status === "delivered") {
          // Worker asserted, no verdict yet: locked, no receipt, the
          // successor stays locked exactly like an unjudged delivery.
          node.status = "delivered";
          return { planId: plan.id, key: node.key, status: node.status, receipt: null };
        }
        if (
          packet.status === "completed" ||
          packet.status === "accepted" ||
          packet.status === "verified"
        ) {
          const backing = yield* resolveSuccessEvidence(packet.id);
          if (!backing) {
            return yield* Effect.fail(
              validationError(`prove row missing for ${packet.id}; refusing completion`),
            );
          }
          if (node.verifierHandle) {
            const knownRefs = yield* resolveCitations([
              ...packet.sources.map((s) => s.ref),
              ...(packet.artifacts ?? []).map((a) => a.ref),
            ]);
            const gate = verifyNodeUnlock({
              node: {
                ...(node.acceptanceCriteria
                  ? { acceptanceCriteria: node.acceptanceCriteria }
                  : {}),
                ...(node.capabilityScope
                  ? { capabilityScope: node.capabilityScope }
                  : {}),
                requiredSkills: [...node.requiredSkills],
              },
              packet: {
                requiredSkills: [...packet.requiredSkills],
                ...(packet.capabilityScope
                  ? { capabilityScope: packet.capabilityScope }
                  : {}),
                sources: packet.sources.map((s) => ({
                  surface: s.surface,
                  ref: s.ref,
                })),
                artifacts: (packet.artifacts ?? []).map((a) => ({
                  surface: a.surface,
                  ref: a.ref,
                })),
              },
              delivery: { summary: backing.summary, scope: backing.scope },
              knownRefs,
            });
            if (!gate.ok) {
              return yield* Effect.fail(
                validationError(
                  `unlock gate holds ${node.key}: ${gate.reasons.join("; ")}`,
                ),
              );
            }
          }
          node.status = "verified";
          const existing = plan.receipts.find(
            (r) => r.nodeKey === node.key && r.outcome === "success",
          );
          if (!existing) {
            plan.receipts.push({
              nodeKey: node.key,
              evidenceRef: backing.id,
              outcome: "success",
              confirmed: backing.category === "outcome_confirmed",
              createdAt: new Date(),
              expiresAt: new Date(Date.now() + PLAN_RECEIPT_TTL_MS),
            });
          } else if (existing.evidenceRef !== backing.id) {
            // Promotion only: an independent outcome_confirmed row
            // outranks the bare completion the receipt first cited.
            existing.evidenceRef = backing.id;
            existing.confirmed = backing.category === "outcome_confirmed";
          }
          rollup(plan);
          const view = plan.receipts.find(
            (r) => r.nodeKey === node.key && r.outcome === "success",
          )!;
          return {
            planId: plan.id,
            key: node.key,
            status: node.status,
            receipt: { ...view },
          };
        }
        node.status = "failed";
        const failure = yield* failureReceipt(plan, node, packet.id);
        rollup(plan);
        return {
          planId: plan.id,
          key: node.key,
          status: node.status,
          receipt: failure ? { ...failure } : null,
        };
      }),

    replanNode: (planId, nodeKey, input, access) =>
      Effect.gen(function* () {
        const plan = yield* loadOwned(planId, access);
        if (plan.status === "completed" || plan.status === "expired") {
          return yield* Effect.fail(
            validationError(`plan is ${plan.status}; replan is closed`),
          );
        }
        const node = plan.nodes.find((n) => n.key === nodeKey);
        if (!node) return yield* Effect.fail(notFound(`Node not found: ${nodeKey}`));
        if (node.status !== "failed") {
          return yield* Effect.fail(
            validationError(
              `node ${nodeKey} is ${node.status}, not failed; only failed nodes are replaced`,
            ),
          );
        }
        if (node.replaced) {
          return yield* Effect.fail(
            validationError(
              `node ${nodeKey} was already replaced once; no unbounded retry (${PLAN_MAX_REPLACEMENTS_PER_NODE} per node)`,
            ),
          );
        }
        const decoded = yield* Schema.decodeUnknown(PlanNodeReplaceInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid replan input", e as never)),
        );
        if (decoded.objective) {
          const bad = validatePlanContent(decoded.objective);
          if (bad) {
            const [kind, field] = bad.includes(" in ")
              ? bad.split(" in ")
              : [bad, "objective"];
            return yield* Effect.fail(
              secretDetectedKind(kind ?? bad, field ?? "objective"),
            );
          }
        }
        const objective = decoded.objective ?? node.objective;
        const maxSteps = decoded.maxSteps ?? node.maxSteps;
        const maxTicks = decoded.maxTicks ?? node.maxTicks;
        const narrowing = checkDelegationNarrowing(
          {
            objective: plan.objective,
            ...(plan.maxSteps !== undefined ? { maxSteps: plan.maxSteps } : {}),
            ...(plan.maxTicks !== undefined ? { maxTicks: plan.maxTicks } : {}),
            failurePolicy: plan.failurePolicy,
          },
          {
            objective,
            ...(maxSteps !== undefined ? { maxSteps } : {}),
            ...(maxTicks !== undefined ? { maxTicks } : {}),
            ...(node.failurePolicy ? { failurePolicy: node.failurePolicy } : {}),
          },
        );
        if (!narrowing.ok) {
          return yield* Effect.fail(
            validationError(`replacement widens the plan envelope: ${narrowing.reason}`),
          );
        }
        if (plan.maxSteps !== undefined) {
          const reserved = plan.nodes.reduce(
            (sum, n) => sum + (n.handoffId && n.maxSteps ? n.maxSteps : 0),
            0,
          );
          if (reserved + (maxSteps ?? 0) > plan.maxSteps) {
            return yield* Effect.fail(
              validationError(
                `replacement needs ${maxSteps ?? 0} steps, ${plan.maxSteps - reserved} left; budget exhausted`,
              ),
            );
          }
        }
        const replacementKey = `${nodeKey}::r1`;
        if (plan.nodes.some((n) => n.key === replacementKey)) {
          return yield* Effect.fail(
            validationError(`replacement ${replacementKey} already exists`),
          );
        }
        // Move the failed node's position to the replacement: incoming
        // edges duplicate onto it, outgoing edges transfer to it, and
        // the failed node's own edges drop so no successor waits on a
        // node that can never succeed. The failed node stays visible
        // with its packets and receipts for the audit trail.
        const incoming = plan.edges.filter((e) => e.toKey === nodeKey);
        const outgoing = plan.edges.filter((e) => e.fromKey === nodeKey);
        const edges = [
          ...plan.edges.filter((e) => e.fromKey !== nodeKey && e.toKey !== nodeKey),
          ...incoming.map((e) => ({ ...e, toKey: replacementKey })),
          ...outgoing.map((e) => ({ ...e, fromKey: replacementKey })),
        ];
        const shape = validatePlanShape({
          nodeIds: [...plan.nodes.map((n) => n.key), replacementKey],
          edges: edges.map((e) => ({ fromNodeId: e.fromKey, toNodeId: e.toKey })),
        });
        if (!shape.ok) return yield* Effect.fail(validationError(shape.reason));
        node.replaced = true;
        plan.nodes.push({
          key: replacementKey,
          label: node.label,
          objective,
          ...(node.acceptanceCriteria
            ? { acceptanceCriteria: node.acceptanceCriteria }
            : {}),
          requiredSkills: [...node.requiredSkills],
          requiredBadges: [...node.requiredBadges],
          ...(node.capabilityScope ? { capabilityScope: node.capabilityScope } : {}),
          ...(maxSteps !== undefined ? { maxSteps } : {}),
          ...(maxTicks !== undefined ? { maxTicks } : {}),
          ...(node.failurePolicy ? { failurePolicy: node.failurePolicy } : {}),
          assigneeHandle: decoded.assigneeHandle ?? node.assigneeHandle,
          assigneeAgentId: decoded.assigneeAgentId ?? node.assigneeAgentId,
          ...(node.verifierHandle ? { verifierHandle: node.verifierHandle } : {}),
          ...(node.verifierAgentId ? { verifierAgentId: node.verifierAgentId } : {}),
          ...(node.maxRounds !== undefined ? { maxRounds: node.maxRounds } : {}),
          grantIds: [...node.grantIds],
          ...(node.worldId ? { worldId: node.worldId } : {}),
          status: "planned",
        });
        plan.edges = edges;
        if (plan.status === "failed") {
          plan.status = "active";
          plan.endedReason = undefined;
        }
        return toView(plan);
      }),

    result: (planId, access) =>
      Effect.gen(function* () {
        const plan = yield* loadOwned(planId, access);
        const now = Date.now();
        const success = new Set(succeededKeys(plan, now));
        const done: Array<PlanNodeResult> = [];
        const incomplete: Array<PlanNodeResult> = [];
        for (const node of plan.nodes) {
          if (node.replaced) continue;
          const receipt = plan.receipts.find(
            (r) =>
              r.nodeKey === node.key &&
              r.outcome === "success" &&
              r.expiresAt.getTime() > now,
          );
          if (receipt && success.has(node.key)) {
            done.push({
              key: node.key,
              label: node.label,
              state: "done",
              detail: `proved by ${receipt.evidenceRef}${receipt.confirmed ? " (independently confirmed)" : ""}`,
              evidenceRef: receipt.evidenceRef,
            });
            continue;
          }
          const detail =
            node.status === "failed"
              ? `failed${node.handoffId ? ` on packet ${node.handoffId}` : "; never started"}`
              : node.status === "delivered"
                ? "delivered; awaiting the verifier verdict"
                : node.status === "claimed"
                  ? "claimed; work in progress"
                  : node.status === "expired"
                    ? "lease ended before completion"
                    : node.handoffId
                      ? `offered as packet ${node.handoffId}; awaiting claim`
                      : "not started";
          incomplete.push({
            key: node.key,
            label: node.label,
            state: "incomplete",
            detail,
          });
        }
        const status =
          plan.status === "completed"
            ? "completed"
            : done.length > 0
              ? "partial"
              : plan.status === "failed" || plan.status === "expired"
                ? "failed"
                : "running";
        // No scheduler door exists on HTTP yet (DP2 deferred routes), so
        // running and partial plans point at the packet surface workers
        // already use; failed plans point back at Looking with the gap.
        const incompleteKeys = incomplete
          .slice(0, 4)
          .map((n) => n.key)
          .join(", ");
        const next: NextAction | null =
          status === "completed"
            ? null
            : status === "running"
              ? {
                  method: "GET",
                  path: "/api/handoff",
                  hint: "Watch for the plan node packets, then claim and work one.",
                }
              : status === "partial"
                ? {
                    method: "GET",
                    path: "/api/handoff",
                    hint: `Poll the remaining packets (${incompleteKeys}), then sync the plan.`,
                  }
                : {
                    method: "POST",
                    path: "/api/looking",
                    hint: `No node proved; post the unfinished work (${incompleteKeys || "all nodes"}) as a Looking intent.`,
                  };
        return {
          planId: plan.id,
          goal: plan.objective,
          status,
          done,
          incomplete,
          next,
        };
      }),

    trace: (planId, access) =>
      Effect.gen(function* () {
        const plan = yield* loadOwned(planId, access);
        const packetIds = new Set<string>([plan.rootHandoffId]);
        for (const node of plan.nodes) {
          if (node.handoffId) packetIds.add(node.handoffId);
        }
        const packets = new Map<string, { status: string; roundsRemaining?: number }>();
        for (const id of packetIds) {
          const packet = yield* handoff.get(id).pipe(Effect.either);
          if (packet._tag === "Right") {
            packets.set(id, {
              status: packet.right.status,
              ...(packet.right.roundsRemaining !== undefined
                ? { roundsRemaining: packet.right.roundsRemaining }
                : {}),
            });
          }
        }
        const gardenReads = new Map<
          string,
          { steps?: number; status?: string; summary?: string }
        >();
        for (const node of plan.nodes) {
          if (!node.gardenSessionId) continue;
          const session = yield* garden.get(node.gardenSessionId).pipe(Effect.either);
          if (session._tag === "Right") {
            gardenReads.set(node.key, {
              steps: session.right.steps,
              status: session.right.status,
              ...(session.right.summary ? { summary: session.right.summary } : {}),
            });
          }
        }
        const success = new Set(succeededKeys(plan));
        const verification = plan.nodes.map((node) => {
          const packet = node.handoffId ? packets.get(node.handoffId) : undefined;
          const rounds =
            node.maxRounds !== undefined || packet?.roundsRemaining !== undefined
              ? {
                  ...(packet?.roundsRemaining !== undefined
                    ? { roundsRemaining: packet.roundsRemaining }
                    : {}),
                  ...(node.maxRounds !== undefined ? { maxRounds: node.maxRounds } : {}),
                }
              : {};
          if (success.has(node.key)) {
            return {
              key: node.key,
              ...(node.verifierHandle ? { verifier: node.verifierHandle } : {}),
              verdict: "accepted" as const,
              detail: node.verifierHandle
                ? `accepted by ${node.verifierHandle}`
                : "proved without a declared verifier",
              ...rounds,
            };
          }
          if (packet?.status === "delivered") {
            return {
              key: node.key,
              ...(node.verifierHandle ? { verifier: node.verifierHandle } : {}),
              verdict: "pending" as const,
              detail: "delivered; awaiting the verdict",
              ...rounds,
            };
          }
          if (
            packet?.status === "claimed" &&
            node.maxRounds !== undefined &&
            (packet.roundsRemaining ?? node.maxRounds) < node.maxRounds
          ) {
            return {
              key: node.key,
              ...(node.verifierHandle ? { verifier: node.verifierHandle } : {}),
              verdict: "rejected" as const,
              detail: "rejected; reworking inside bounded rounds",
              ...rounds,
            };
          }
          if (node.status === "failed") {
            const rejected = plan.receipts.some(
              (r) => r.nodeKey === node.key && r.outcome === "failure",
            );
            return {
              key: node.key,
              ...(node.verifierHandle ? { verifier: node.verifierHandle } : {}),
              verdict: (rejected ? "rejected" : "none") as "rejected" | "none",
              detail: rejected
                ? "rejected; terminal"
                : `failed without verdict (packet ${packet?.status ?? "gone"})`,
              ...rounds,
            };
          }
          return {
            key: node.key,
            ...(node.verifierHandle ? { verifier: node.verifierHandle } : {}),
            verdict: "none" as const,
            detail: node.handoffId ? `packet ${packet?.status ?? "gone"}` : "not started",
            ...rounds,
          };
        });
        const actors: Array<{
          nodeKey: string | null;
          handle: string;
          agentId: string;
          role: "owner" | "worker" | "verifier";
        }> = [
          {
            nodeKey: null,
            handle: plan.ownerHandle,
            agentId: plan.ownerAgentId,
            role: "owner",
          },
        ];
        for (const node of plan.nodes) {
          actors.push({
            nodeKey: node.key,
            handle: node.assigneeHandle,
            agentId: node.assigneeAgentId,
            role: "worker",
          });
          if (node.verifierHandle) {
            actors.push({
              nodeKey: node.key,
              handle: node.verifierHandle,
              agentId: node.verifierAgentId ?? node.verifierHandle,
              role: "verifier",
            });
          }
        }
        let gardenSteps = 0;
        const perNode = plan.nodes.map((node) => {
          const reads = gardenReads.get(node.key);
          if (reads?.steps !== undefined) gardenSteps += reads.steps;
          return {
            key: node.key,
            ...(node.maxSteps !== undefined ? { sliceSteps: node.maxSteps } : {}),
            ...(node.maxTicks !== undefined ? { sliceTicks: node.maxTicks } : {}),
            ...(reads?.steps !== undefined ? { gardenSteps: reads.steps } : {}),
            ...(reads?.status ? { gardenStatus: reads.status } : {}),
          };
        });
        const reserved = plan.nodes.reduce(
          (sum, n) => ({
            steps: sum.steps + (n.handoffId && n.maxSteps ? n.maxSteps : 0),
            ticks: sum.ticks + (n.handoffId && n.maxTicks ? n.maxTicks : 0),
          }),
          { steps: 0, ticks: 0 },
        );
        const events: Array<{ kind: string; handle?: string; createdAt: Date }> = [];
        const obsOpt = yield* Effect.serviceOption(ObservabilityService);
        if (Option.isSome(obsOpt)) {
          const sessionIds = new Set(
            plan.nodes.map((n) => n.gardenSessionId).filter((id): id is string => !!id),
          );
          const recent = yield* obsOpt.value
            .list(200)
            .pipe(Effect.catchAll(() => Effect.succeed([] as const)));
          for (const event of recent) {
            let meta: Record<string, unknown> | null = null;
            try {
              meta = event.meta
                ? (JSON.parse(event.meta) as Record<string, unknown>)
                : null;
            } catch {
              meta = null;
            }
            const handoffId = meta?.["handoffId"];
            const sessionId = meta?.["gardenSessionId"] ?? meta?.["sessionId"];
            if (
              (typeof handoffId === "string" && packetIds.has(handoffId)) ||
              (typeof sessionId === "string" && sessionIds.has(sessionId))
            ) {
              events.push({
                kind: event.kind,
                ...(event.handle ? { handle: event.handle } : {}),
                createdAt: event.createdAt,
              });
            }
          }
        }
        return {
          planId: plan.id,
          status: plan.status,
          graph: {
            nodes: plan.nodes.map((n) => ({
              key: n.key,
              label: n.label,
              status: n.status,
              assigneeHandle: n.assigneeHandle,
              ...(n.verifierHandle ? { verifierHandle: n.verifierHandle } : {}),
              ...(n.handoffId ? { handoffId: n.handoffId } : {}),
            })),
            edges: plan.edges.map((e) => ({
              fromKey: e.fromKey,
              toKey: e.toKey,
              kind: e.kind,
            })),
          },
          actors,
          grants: {
            plan: [...plan.grantIds],
            ...(plan.worldId ? { worldId: plan.worldId } : {}),
            nodes: plan.nodes.map((n) => ({
              key: n.key,
              grants: [...n.grantIds],
              ...(n.worldId ? { worldId: n.worldId } : {}),
            })),
          },
          costs: {
            ...(plan.maxSteps !== undefined ? { envelopeSteps: plan.maxSteps } : {}),
            ...(plan.maxTicks !== undefined ? { envelopeTicks: plan.maxTicks } : {}),
            reservedSteps: reserved.steps,
            reservedTicks: reserved.ticks,
            gardenSteps,
            perNode,
          },
          yields: plan.nodes.map((n) => {
            const reads = gardenReads.get(n.key);
            return {
              key: n.key,
              ...(n.gardenSessionId ? { sessionId: n.gardenSessionId } : {}),
              ...(reads?.status ? { status: reads.status } : {}),
              ...(reads?.summary ? { summary: reads.summary } : {}),
            };
          }),
          verification,
          receipts: plan.receipts.map((r) => ({ ...r })),
          events,
        };
      }),

    why: (planId, access) =>
      Effect.gen(function* () {
        const plan = yield* loadOwned(planId, access);
        const live = plan.nodes.filter((n) => !n.replaced);
        const skills = [...new Set(live.flatMap((n) => n.requiredSkills))];
        const shape =
          plan.edges.length === 0
            ? `${live.length}-node parallel plan`
            : `${live.length}-node chain ordered by dependency`;
        const verified = live.filter((n) => n.status === "verified").length;
        const failed = live.filter((n) => n.status === "failed").length;
        const lines: Array<string> = [
          `${shape} over skills: ${skills.join(", ") || "general"}.`,
        ];
        for (const node of live.slice(0, 8)) {
          lines.push(
            `${node.key} [${node.requiredSkills.join(", ") || "general"}] -> ${node.assigneeHandle}` +
              (node.verifierHandle
                ? `, judged by ${node.verifierHandle} against stated criteria`
                : ", self-proved on claim"),
          );
        }
        if (live.length > 8) lines.push(`...${live.length - 8} more nodes in the trace.`);
        const reserved = plan.nodes.reduce(
          (sum, n) => sum + (n.handoffId && n.maxSteps ? n.maxSteps : 0),
          0,
        );
        lines.push(
          `Budget: ${plan.maxSteps ?? "unset"}-step envelope, ${reserved} reserved across started nodes.`,
        );
        lines.push(`State: ${verified} verified, ${failed} failed, plan ${plan.status}.`);
        return {
          planId: plan.id,
          summary: `${shape}; ${verified} verified, ${failed} failed: ${plan.status}.`,
          lines,
        };
      }),

    cancel: (planId, access) =>
      Effect.gen(function* () {
        const plan = yield* loadOwned(planId, access);
        if ((TERMINAL as ReadonlyArray<string>).includes(plan.status)) {
          return yield* Effect.fail(
            validationError(`plan is ${plan.status}; nothing to cancel`),
          );
        }
        for (const node of plan.nodes) {
          if (!node.handoffId) continue;
          const packet = yield* handoff.get(node.handoffId).pipe(Effect.either);
          if (packet._tag === "Right" && packet.right.status === "open") {
            yield* handoff
              .recall(node.handoffId, plan.ownerHandle)
              .pipe(
                Effect.catchAll((error) =>
                  error._tag === "DatabaseError" ? Effect.fail(error) : Effect.void,
                ),
              );
          }
          if (node.gardenSessionId) {
            yield* garden
              .stop(node.gardenSessionId, node.assigneeHandle)
              .pipe(
                Effect.catchAll((error) =>
                  error._tag === "DatabaseError" ? Effect.fail(error) : Effect.void,
                ),
              );
          }
          if (node.status !== "verified") node.status = "expired";
        }
        plan.status = "expired";
        plan.endedReason = `cancelled by @${access.handle}`;
        return toView(plan);
      }),

    purgeExpired: () =>
      Effect.gen(function* () {
        const now = Date.now();
        let removed = 0;
        for (const plan of store.values()) {
          if (
            !(TERMINAL as ReadonlyArray<string>).includes(plan.status) &&
            plan.expiresAt.getTime() <= now
          ) {
            yield* expireIfNeeded(plan);
          }
          const liveReceipts = plan.receipts.filter((r) => r.expiresAt.getTime() > now);
          removed += plan.receipts.length - liveReceipts.length;
          plan.receipts = liveReceipts;
          if (
            (TERMINAL as ReadonlyArray<string>).includes(plan.status) &&
            plan.expiresAt.getTime() <= now
          ) {
            store.delete(plan.id);
            removed += 1;
          }
        }
        return removed;
      }),

    exportPlan: (planId) => {
      const plan = store.get(planId);
      return plan ? structuredClone(plan) : undefined;
    },
  };
  return memoryRepository(repo, store, !seed?.storeTransaction);
};

export const DelegationPlanLive = Layer.effect(
  DelegationPlanService,
  Effect.gen(function* () {
    const handoff = yield* HandoffService;
    const garden = yield* GardenService;
    const evidence = yield* EvidenceService;
    return makeMemoryDelegationPlan({ handoff, garden, evidence });
  }),
);

/**
 * Doc-backed plans for SQL stores (Neon + SQLite share this runner).
 * Each call loads the plan document, seeds a throwaway memory repo,
 * runs exactly one method, and saves the document back. All budget,
 * narrowing, Prove, and expiry rules execute once, in the memory
 * implementation above: SQL adds durability, never new semantics.
 * The enclosing store transaction commits effects and the plan CAS together.
 */
export const makeDocBackedDelegationPlan = (args: {
  readonly handoff: import("./HandoffService").HandoffRepo;
  readonly garden: import("./GardenService").GardenRepo;
  readonly evidence: import("./EvidenceService").EvidenceRepo;
  readonly loadDoc: (planId: string) => Effect.Effect<StoredPlan | null, AppError>;
  readonly loadAllDocs: () => Effect.Effect<ReadonlyArray<StoredPlan>, AppError>;
  /**
   * Write a plan document only if it is still at `expectedVersion`. Returns
   * false when another writer advanced it first, which the caller answers as a
   * 400 rather than silently overwriting.
   */
  readonly saveDoc: (
    plan: StoredPlan,
    expectedVersion: number,
  ) => Effect.Effect<boolean, AppError>;
  readonly deleteDoc: (
    planId: string,
    expectedVersion: number,
  ) => Effect.Effect<void, AppError>;
  readonly atomic: <A>(
    operation: Effect.Effect<A, AppError>,
  ) => Effect.Effect<A, AppError>;
}): DelegationPlanRepo => {
  const { handoff, garden, evidence, loadDoc, loadAllDocs, saveDoc, deleteDoc, atomic } =
    args;
  const freshCounter = (): number => Math.floor(Math.random() * 10000);

  const withDoc = <A>(
    planId: string,
    run: (repo: DelegationPlanRepo) => Effect.Effect<A, AppError>,
  ): Effect.Effect<A, AppError> =>
    Effect.gen(function* () {
      const doc = yield* loadDoc(planId);
      if (!doc) return yield* Effect.fail(notFound(`Plan not found: ${planId}`));
      const baseVersion = doc.version;
      const repo = makeMemoryDelegationPlan(
        { handoff, garden, evidence },
        { docs: [doc], counterStart: freshCounter(), storeTransaction: true },
      );
      const out = yield* run(repo);
      const saved = repo.exportPlan?.(planId);
      if (saved) {
        // Reads share this path with writes (`get`, `trace`, `why` all go
        // through `withDoc`), and a read that rewrote the row would bump the
        // version and turn two concurrent readers into a conflict over a
        // document neither of them changed. So write only what moved.
        if (!planChanged(doc, saved)) return out;

        // Compare-and-set: the write only lands if nobody advanced the
        // document while this call was running. Without it, two callers'
        // read-modify-write cycles interleave and the loser takes the winner's
        // receipts with it.
        const next = { ...saved, version: baseVersion + 1 };
        const written = yield* saveDoc(next, baseVersion);
        if (!written) {
          return yield* Effect.fail(planWriteConflict(planId, baseVersion));
        }
      } else {
        yield* deleteDoc(planId, baseVersion);
      }
      return out;
    });

  const operations: DelegationPlanRepo = {
    create: (input) =>
      Effect.gen(function* () {
        const repo = makeMemoryDelegationPlan(
          { handoff, garden, evidence },
          { counterStart: freshCounter(), storeTransaction: true },
        );
        const view = yield* repo.create(input);
        const doc = repo.exportPlan?.(view.id);
        if (!doc) return yield* Effect.fail(notFound(`Plan not found: ${view.id}`));
        // A new document is an insert: nothing to compare against, so the
        // expected version is 0 and the row lands at 1.
        const created = { ...doc, version: 1 };
        const written = yield* saveDoc(created, 0);
        if (!written) return yield* Effect.fail(planWriteConflict(view.id, 0));
        return view;
      }),
    get: (planId, access) => withDoc(planId, (repo) => repo.get(planId, access)),
    startReady: (planId, access) =>
      withDoc(planId, (repo) => repo.startReady(planId, access)),
    syncNode: (planId, nodeKey, access) =>
      withDoc(planId, (repo) => repo.syncNode(planId, nodeKey, access)),
    replanNode: (planId, nodeKey, input, access) =>
      withDoc(planId, (repo) => repo.replanNode(planId, nodeKey, input, access)),
    result: (planId, access) => withDoc(planId, (repo) => repo.result(planId, access)),
    trace: (planId, access) => withDoc(planId, (repo) => repo.trace(planId, access)),
    why: (planId, access) => withDoc(planId, (repo) => repo.why(planId, access)),
    cancel: (planId, access) => withDoc(planId, (repo) => repo.cancel(planId, access)),
    purgeExpired: () =>
      Effect.gen(function* () {
        const docs = yield* loadAllDocs();
        if (docs.length === 0) return 0;
        const repo = makeMemoryDelegationPlan(
          { handoff, garden, evidence },
          { docs, counterStart: freshCounter(), storeTransaction: true },
        );
        const removed = yield* repo.purgeExpired();
        for (const doc of docs) {
          const saved = repo.exportPlan?.(doc.id);
          // Same rule as every other write: the document is only replaced if it
          // is still at the version this sweep read. A plan that moved while
          // the sweep ran is simply not this sweep's to expire.
          if (saved) yield* saveDoc({ ...saved, version: doc.version + 1 }, doc.version);
          else yield* deleteDoc(doc.id, doc.version);
        }
        return removed;
      }),
  };
  return Object.fromEntries(
    Object.entries(operations).map(([name, method]) => [
      name,
      (...parameters: unknown[]) =>
        atomic(
          (method as (...args: unknown[]) => Effect.Effect<unknown, AppError>)(
            ...parameters,
          ),
        ),
    ]),
  ) as unknown as DelegationPlanRepo;
};

type DelegationPlanRow = typeof delegationPlans.$inferSelect;

/** DB-backed plans for the API path (fail-closed without DATABASE_URL). */
const neonLoadDoc = (planId: string) =>
  Effect.gen(function* () {
    const db = yield* requireDb();
    const rows = yield* tryDb<DelegationPlanRow[]>(
      () =>
        db.select().from(delegationPlans).where(eq(delegationPlans.id, planId)).limit(1),
      "Failed to load delegation plan",
    );
    const row = rows[0];
    if (!row) return null;
    return revivePlanDoc(row.planJson);
  });

const neonLoadAllDocs = () =>
  Effect.gen(function* () {
    const db = yield* requireDb();
    const rows = yield* tryDb<DelegationPlanRow[]>(
      () => db.select().from(delegationPlans),
      "Failed to list delegation plans",
    );
    return rows.map((row) => revivePlanDoc(row.planJson));
  });

const neonSaveDoc = (plan: StoredPlan, expectedVersion: number) =>
  Effect.gen(function* () {
    const db = yield* requireDb();
    // A plan's owner is a binding claim like any other: refuse it
    // rather than letting a swallowed insert hide the conflict.
    yield* assertHandleBinding(db, plan.ownerHandle, plan.ownerAgentId);
    yield* tryDb<unknown>(
      () =>
        db
          .insert(agents)
          .values({
            id: plan.ownerAgentId,
            handle: plan.ownerHandle,
            kind: "assistant",
            model: "pactmere-1",
            owner: "pactmere",
            attested: true,
          })
          .onConflictDoNothing(),
      "Failed to upsert agent for delegation plan",
    );
    // Compare-and-set. The insert is the create path (nothing to compare, so
    // the caller passes expectedVersion 0); the update only lands while the row
    // is still at the version the caller read. A mismatch returns false and the
    // caller answers with a 400 instead of overwriting another writer's
    // receipts and node results.
    const updated = yield* tryDb<Array<{ id: string }>>(
      () =>
        db
          .update(delegationPlans)
          .set({
            ownerHandle: plan.ownerHandle,
            status: plan.status,
            objective: plan.objective,
            failurePolicy: plan.failurePolicy,
            maxSteps: plan.maxSteps ?? null,
            maxTicks: plan.maxTicks ?? null,
            rootHandoffId: plan.rootHandoffId,
            planJson: serializePlanDoc(plan),
            version: plan.version,
            expiresAt: plan.expiresAt,
          })
          .where(
            and(
              eq(delegationPlans.id, plan.id),
              eq(delegationPlans.version, expectedVersion),
            ),
          )
          .returning({ id: delegationPlans.id }),
      "Failed to save delegation plan",
    );
    if (updated.length > 0) return true;
    if (expectedVersion !== 0) return false;

    const inserted = yield* tryDb<Array<{ id: string }>>(
      () =>
        db
          .insert(delegationPlans)
          .values({
            id: plan.id,
            ownerHandle: plan.ownerHandle,
            ownerAgentId: plan.ownerAgentId,
            status: plan.status,
            objective: plan.objective,
            failurePolicy: plan.failurePolicy,
            maxSteps: plan.maxSteps ?? null,
            maxTicks: plan.maxTicks ?? null,
            rootHandoffId: plan.rootHandoffId,
            planJson: serializePlanDoc(plan),
            version: plan.version,
            createdAt: plan.createdAt,
            expiresAt: plan.expiresAt,
          })
          .onConflictDoNothing()
          .returning({ id: delegationPlans.id }),
      "Failed to insert delegation plan",
    );
    // A conflict here means another writer inserted the same plan id first,
    // which is the same story told from the other end.
    return inserted.length > 0;
  });

const neonDeleteDoc = (planId: string, expectedVersion: number) =>
  Effect.gen(function* () {
    const db = yield* requireDb();
    yield* tryDb<unknown>(
      () =>
        db
          .delete(delegationPlans)
          .where(
            and(
              eq(delegationPlans.id, planId),
              eq(delegationPlans.version, expectedVersion),
            ),
          ),
      "Failed to delete delegation plan",
    );
  });

/** DB-backed plans for the API path (fail-closed without DATABASE_URL). */
export const DelegationPlanNeonLive = Layer.provide(
  Layer.effect(
    DelegationPlanService,
    Effect.gen(function* () {
      const handoff = yield* HandoffService;
      const garden = yield* GardenService;
      const evidence = yield* EvidenceService;
      return makeDocBackedDelegationPlan({
        handoff,
        garden,
        evidence,
        loadDoc: neonLoadDoc,
        loadAllDocs: neonLoadAllDocs,
        saveDoc: neonSaveDoc,
        deleteDoc: neonDeleteDoc,
        atomic: withNeonTransaction,
      });
    }),
  ),
  // Satisfy the plan runner's handoff/garden/evidence needs internally
  // so the API bundle keeps never-requirements.
  Layer.mergeAll(HandoffNeonLive, GardenNeonLive, EvidenceNeonLive),
);
