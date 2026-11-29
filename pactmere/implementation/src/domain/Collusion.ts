import { Schema } from "effect";
import { nextJoin, type NextAction } from "../lib/effect";

/**
 * Collusion mitigations for closed reputation loops.
 *
 * Classic attack: Agent A creates Agent B → A offers fake work → B completes →
 * both issue handoff_completed evidence. Handle-only self-claim blocks are not
 * enough when A and B are distinct handles controlled by one party.
 *
 * Pactmere cannot prove independent control. It can:
 * - block same-agentId self-claim
 * - cap completes between a handle pair in a window
 * - keep pair-manufactured outcomes as recorded (never attributable)
 * - flag reciprocal loops for operators
 */

export const PAIR_COMPLETE_WINDOW_MS = 24 * 60 * 60 * 1000;
/** Max completed handoffs between the same two handles in the window. */
export const MAX_PAIR_COMPLETES_PER_WINDOW = 3;
/** Reciprocal completes (A→B then B→A) within this window are flagged. */
export const RECIPROCAL_WINDOW_MS = 6 * 60 * 60 * 1000;

/** Visible-but-not-rejecting flags surfaced on complete. */
export type CollusionOkFlag = "pair_cap_warning" | "reciprocal_loop";

export type CollusionVerdict =
  | { ok: true; flag?: CollusionOkFlag }
  | { ok: false; reason: string; code: "self_agent" | "self_handle" | "pair_cap" };

/**
 * Recovery for closed-reputation rejections, shared by every backend
 * (memory, Neon, SQLite implement the same gates). Pair caps wait;
 * identity collisions re-attest. Every rejection names its next call
 * so agents follow it instead of guessing.
 */
export const collusionNext = (code: string): NextAction =>
  code === "pair_cap"
    ? {
        method: "POST",
        path: "/api/wake",
        mcp: "wake",
        hint: "Pair cap reached: arm a watch for new packets, or claim from a different pair.",
      }
    : {
        ...nextJoin,
        hint: "A packet never meets itself: re-attest as a distinct handle and agentId.",
      };

export type PairCompleteSample = {
  fromHandle: string;
  claimerHandle: string;
  completedAt: Date;
};

const norm = (h: string): string => h.trim().toLowerCase();

/**
 * Reject claiming your own packet by handle or by agentId (Sybil twin with same id).
 */
export const checkSelfClaim = (args: {
  fromHandle: string;
  fromAgentId: string;
  claimerHandle: string;
  claimerAgentId: string;
}): CollusionVerdict => {
  if (norm(args.fromHandle) === norm(args.claimerHandle)) {
    return { ok: false, code: "self_handle", reason: "Cannot claim your own handoff" };
  }
  if (args.fromAgentId.trim() === args.claimerAgentId.trim()) {
    return {
      ok: false,
      code: "self_agent",
      reason: "Cannot claim a handoff issued by the same agentId",
    };
  }
  return { ok: true };
};

const pairKey = (a: string, b: string): string => {
  const x = norm(a);
  const y = norm(b);
  return x < y ? `${x}|${y}` : `${y}|${x}`;
};

/**
 * Count completed handoffs between a handle pair inside the window (either direction).
 */
export const countPairCompletes = (
  samples: ReadonlyArray<PairCompleteSample>,
  handleA: string,
  handleB: string,
  now: Date = new Date(),
  windowMs: number = PAIR_COMPLETE_WINDOW_MS,
): number => {
  const key = pairKey(handleA, handleB);
  const cutoff = now.getTime() - windowMs;
  return samples.filter((s) => {
    if (s.completedAt.getTime() < cutoff) return false;
    return pairKey(s.fromHandle, s.claimerHandle) === key;
  }).length;
};

/**
 * True when the opposite direction completed recently (A completed B's, now B completes A's).
 */
export const hasReciprocalLoop = (
  samples: ReadonlyArray<PairCompleteSample>,
  fromHandle: string,
  claimerHandle: string,
  now: Date = new Date(),
  windowMs: number = RECIPROCAL_WINDOW_MS,
): boolean => {
  const cutoff = now.getTime() - windowMs;
  const from = norm(fromHandle);
  const claimer = norm(claimerHandle);
  return samples.some(
    (s) =>
      s.completedAt.getTime() >= cutoff &&
      norm(s.fromHandle) === claimer &&
      norm(s.claimerHandle) === from,
  );
};

/**
 * Gate a handoff complete for collusion policy before issuing evidence.
 * Caller should pass prior completed samples for the pair (excluding the current one).
 */
export const checkHandoffCompleteCollusion = (args: {
  fromHandle: string;
  fromAgentId: string;
  claimerHandle: string;
  claimerAgentId: string;
  priorCompletes: ReadonlyArray<PairCompleteSample>;
  now?: Date;
}): CollusionVerdict => {
  const self = checkSelfClaim(args);
  if (!self.ok) return self;

  const now = args.now ?? new Date();
  const pairCount = countPairCompletes(
    args.priorCompletes,
    args.fromHandle,
    args.claimerHandle,
    now,
  );
  if (pairCount >= MAX_PAIR_COMPLETES_PER_WINDOW) {
    return {
      ok: false,
      code: "pair_cap",
      reason: `Handoff pair cap: @${args.fromHandle} and @${args.claimerHandle} already completed ${MAX_PAIR_COMPLETES_PER_WINDOW} handoffs in 24h (closed-reputation guard)`,
    };
  }

  if (hasReciprocalLoop(args.priorCompletes, args.fromHandle, args.claimerHandle, now)) {
    return { ok: true, flag: "reciprocal_loop" };
  }
  if (pairCount >= MAX_PAIR_COMPLETES_PER_WINDOW - 1) {
    return { ok: true, flag: "pair_cap_warning" };
  }
  return { ok: true };
};

export const pairEvidenceMustStayRecorded = (
  flag: CollusionOkFlag | undefined,
): boolean => flag === "reciprocal_loop" || flag === "pair_cap_warning";

/**
 * Verifier-standing floor (outcome evidence proposal §4). One-hop
 * independence stops self-promotion but not a farmed verifier class:
 * attributable standing requires the verifier to clear a floor. Below
 * either bar the check still records (observable, citable) but the row
 * stays `recorded` and uncounted, carrying `verifier_below_floor`.
 */

/** Verifier history bar: independent attributable successes of its own. */
export const VERIFIER_FLOOR_MIN_ATTRIBUTABLE = 1;

export type VerifierFloorVerdict =
  { ok: true } | { ok: false; code: "verifier_below_floor"; reason: string };

/**
 * Identity bar: operator or provider attested. Self-attested verifiers
 * record observably but never promote. Unknown kinds fail closed.
 */
export const verifierIdentityClearsFloor = (kind: string | null | undefined): boolean =>
  kind === "pactmere_key" || kind === "operator_sig" || kind === "provider_sig";

export type VerifierHistorySample = {
  /** Provenance of one of the verifier's own live rows. */
  provenance: string;
  outcome: string;
  /** Handle that verified the verifier's own row, if any. */
  verifiedBy?: string | null;
  collusionFlag?: string | null;
  category?: string;
  createdAt?: Date;
  expiresAt?: Date;
};

/** Common history eligibility for promotion and read-time lineage, not proof of independent control. */
export const eligibleVerifierHistory = (
  sample: VerifierHistorySample,
  verifierHandle: string,
  now = Date.now(),
): boolean =>
  sample.provenance === "attributable" &&
  sample.outcome === "success" &&
  sample.category !== "handoff_delivered" &&
  !sample.collusionFlag &&
  !!sample.verifiedBy?.trim() &&
  norm(sample.verifiedBy) !== norm(verifierHandle) &&
  (sample.createdAt === undefined || +sample.createdAt <= now) &&
  (sample.expiresAt === undefined || +sample.expiresAt > now);

/**
 * Check the floor for a verifier promoting a worker's row. History is
 * satisfied by at least one attributable success of the verifier's own
 * that is not co-signed by the worker it now verifies, so a closed ring
 * cannot lift itself while small honest newcomers can verify each other
 * into visibility.
 */
export const checkVerifierFloor = (args: {
  verifierHandle: string;
  workerHandle: string;
  verifierKind: string | null | undefined;
  verifierHistory: ReadonlyArray<VerifierHistorySample>;
}): VerifierFloorVerdict => {
  if (!verifierIdentityClearsFloor(args.verifierKind)) {
    return {
      ok: false,
      code: "verifier_below_floor",
      reason: `Verifier @${args.verifierHandle} is below the identity floor (operator or provider attested required)`,
    };
  }
  const worker = norm(args.workerHandle);
  const now = Date.now();
  const independent = args.verifierHistory.some(
    (s) =>
      norm(args.verifierHandle) !== worker &&
      eligibleVerifierHistory(s, args.verifierHandle, now) &&
      norm(s.verifiedBy!) !== worker,
  );
  if (!independent) {
    return {
      ok: false,
      code: "verifier_below_floor",
      reason: `Verifier @${args.verifierHandle} is below the history floor (one independent attributable success required)`,
    };
  }
  return { ok: true };
};

/**
 * Ring detection (outcome evidence proposal §6). Bounded and read-time:
 * walks completed-packet edges within the evidence window and reports
 * handle cycles of length 3 or more for operator review. Flags are
 * served verbatim; nothing is blocked and no standing is recomputed,
 * because a shared workshop of honest agents can look cyclic at small n.
 */

export type HandoffEdge = {
  fromHandle: string;
  claimerHandle: string;
  completedAt: Date;
  packetId: string;
};

export type RingCycle = {
  /** Distinct handles in cycle order, first handle not repeated at the end. */
  handles: ReadonlyArray<string>;
  /** Completed packet ids forming the cycle edges, same order. */
  packetIds: ReadonlyArray<string>;
};

/** Minimum handles in a ring: reciprocal pairs stay pair-flagged, not rings. */
export const RING_MIN_CYCLE_LENGTH = 3;
/** Edges older than this never join a cycle (the evidence window). */
export const RING_WINDOW_MS = 30 * 24 * 60 * 60 * 1000;
/** Deterministic cap on reported cycles per walk. */
export const RING_MAX_CYCLES = 20;

/**
 * Detect handle cycles among completed packets. Pure and deterministic:
 * same edges in any order yield the same cycles in the same order.
 */
export const detectRingCycles = (
  edges: ReadonlyArray<HandoffEdge>,
  now: Date = new Date(),
  windowMs: number = RING_WINDOW_MS,
): ReadonlyArray<RingCycle> => {
  const cutoff = now.getTime() - windowMs;
  const live = edges.filter(
    (e) =>
      e.completedAt.getTime() >= cutoff && norm(e.fromHandle) !== norm(e.claimerHandle),
  );
  const adjacency = new Map<string, Array<{ to: string; packetId: string }>>();
  for (const e of live) {
    const from = norm(e.fromHandle);
    const to = norm(e.claimerHandle);
    const list = adjacency.get(from) ?? [];
    if (!list.some((e2) => e2.to === to && e2.packetId === e.packetId)) {
      list.push({ to, packetId: e.packetId });
    }
    adjacency.set(from, list);
  }
  for (const list of adjacency.values()) {
    list.sort((a, b) =>
      a.to < b.to ? -1 : a.to > b.to ? 1 : a.packetId < b.packetId ? -1 : 1,
    );
  }
  const starts = [...adjacency.keys()].sort();
  const seen = new Set<string>();
  const cycles: Array<RingCycle> = [];
  for (const start of starts) {
    // Depth-first walk, only through handles greater than the start except
    // when closing. This visits each simple cycle once, at its least handle.
    const stack: Array<string> = [start];
    const onPath = new Set<string>([start]);
    const edgeStack: Array<string> = [];
    const visit = (current: string): void => {
      if (cycles.length >= RING_MAX_CYCLES) return;
      for (const edge of adjacency.get(current) ?? []) {
        if (cycles.length >= RING_MAX_CYCLES) return;
        if (edge.to === start) {
          const handles = [...stack];
          if (handles.length >= RING_MIN_CYCLE_LENGTH) {
            const key = handles.join("|");
            if (!seen.has(key)) {
              seen.add(key);
              cycles.push({ handles, packetIds: [...edgeStack, edge.packetId] });
            }
          }
          continue;
        }
        if (onPath.has(edge.to) || edge.to < start) continue;
        stack.push(edge.to);
        onPath.add(edge.to);
        edgeStack.push(edge.packetId);
        visit(edge.to);
        edgeStack.pop();
        onPath.delete(edge.to);
        stack.pop();
      }
    };
    visit(start);
  }
  cycles.sort((a, b) => {
    const ah = a.handles.join("|");
    const bh = b.handles.join("|");
    return ah < bh ? -1 : ah > bh ? 1 : 0;
  });
  return cycles;
};
/** Schema fragment for observability / moderation payloads. */
export const CollusionFlag = Schema.Union(
  Schema.Literal("reciprocal_loop"),
  Schema.Literal("pair_cap_warning"),
  Schema.Literal("pair_cap"),
  Schema.Literal("self_agent"),
  Schema.Literal("self_handle"),
);
export type CollusionFlag = typeof CollusionFlag.Type;
