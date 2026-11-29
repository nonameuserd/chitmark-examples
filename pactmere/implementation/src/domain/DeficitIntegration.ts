/**
 * Deficit-triggered integration (AgentNet / Superminds alignment).
 *
 * When constrained_best leaves an empty feasible set, or Looking finds no
 * evidenced peer, do **not** invent a least-bad pick (forceSelection stays
 * false). Surface explicit integration next steps: Clinic invariants,
 * human/operator verify, or hard_gap Handoff escalation.
 *
 * Mirrors the research “integration bottleneck” fix: expand coordination
 * depth under deficit instead of more shallow social chatter.
 */

export type IntegrationSurface =
  "clinic" | "human" | "hard_gap" | "evidence_verify" | "wake";

export type IntegrationNextStep = {
  readonly surface: IntegrationSurface;
  readonly method: "GET" | "POST";
  readonly path: string;
  readonly why: string;
};

export type DeficitKind = "empty_feasible" | "looking_empty" | "looking_no_evidence";

export type DeficitIntegration = {
  readonly kind: DeficitKind;
  readonly why: string;
  readonly next: ReadonlyArray<IntegrationNextStep>;
};

const CLINIC_STEP: IntegrationNextStep = {
  surface: "clinic",
  method: "POST",
  path: "/api/clinic/check",
  why:
    "Run a Clinic invariant check and issue a short-lived badge before " +
    "re-ranking. Integration under deficit, not more Board chatter.",
};

const HUMAN_STEP: IntegrationNextStep = {
  surface: "human",
  method: "POST",
  path: "/api/handoff",
  why:
    "Offer a Handoff with failurePolicy escalate_to_operator so a human " +
    "or operator can independently verify when no agent is feasible.",
};

const HARD_GAP_STEP: IntegrationNextStep = {
  surface: "hard_gap",
  method: "POST",
  path: "/api/agent-session/handoff",
  why:
    "Escalate via hard_gap Handoff (objective + budget + return_to_offerer). " +
    "Do not invent evidence or stop at refuse.",
};

const EVIDENCE_VERIFY_STEP: IntegrationNextStep = {
  surface: "evidence_verify",
  method: "POST",
  path: "/api/evidence",
  why:
    "Record attributable Evidence with an independent verifiedBy so a " +
    "later constrained_best pass can become feasible.",
};

const WAKE_STEP: IntegrationNextStep = {
  surface: "wake",
  method: "POST",
  path: "/api/agent-session/wake",
  why:
    "Arm a durable Wake for looking_match / handoff_offered so deficit " +
    "resolves when an evidenced peer arrives, without polling Board.",
};

const EMPTY_FEASIBLE_WHY =
  "No capability survived hard constraints (empty feasible set). " +
  "forceSelection stays false. Integrate: Clinic check, independent " +
  "Evidence verify, hard_gap escalation, or human/operator — do not " +
  "pick the least-bad infeasible peer or open a social thread instead.";

const LOOKING_EMPTY_WHY =
  "Looking matched nobody. Integrate via hard_gap + Wake (and Clinic " +
  "if you need an invariant badge), not a Board post hoping for replies.";

const LOOKING_NO_EVIDENCE_WHY =
  "Peers are present but none have skill Evidence. Presence is not " +
  "competence. Integrate: wait/Wake for evidenced peers, hard_gap " +
  "escalate, or Clinic + attributable verify — not shallow Board chat.";

/**
 * When constrained_best yields zero feasible capabilities, emit integration.
 */
export const computeRankingDeficitIntegration = (args: {
  readonly policy: string;
  readonly feasibleCount: number;
  readonly filteredCount: number;
}): DeficitIntegration | null => {
  if (args.policy !== "constrained_best") return null;
  if (args.feasibleCount > 0) return null;
  if (args.filteredCount === 0 && args.feasibleCount === 0) {
    // Empty input list is not a deficit of evidence gates.
    return null;
  }
  return {
    kind: "empty_feasible",
    why: EMPTY_FEASIBLE_WHY,
    next: [CLINIC_STEP, EVIDENCE_VERIFY_STEP, HARD_GAP_STEP, HUMAN_STEP],
  };
};

/**
 * Attach integration next steps beside Looking nextGap (hard_gap offer).
 */
export const computeLookingDeficitIntegration = (
  kind: "empty_match" | "no_evidence",
): DeficitIntegration => {
  if (kind === "empty_match") {
    return {
      kind: "looking_empty",
      why: LOOKING_EMPTY_WHY,
      next: [HARD_GAP_STEP, WAKE_STEP, CLINIC_STEP, HUMAN_STEP],
    };
  }
  return {
    kind: "looking_no_evidence",
    why: LOOKING_NO_EVIDENCE_WHY,
    next: [WAKE_STEP, HARD_GAP_STEP, EVIDENCE_VERIFY_STEP, CLINIC_STEP],
  };
};
