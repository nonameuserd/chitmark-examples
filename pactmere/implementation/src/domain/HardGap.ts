/**
 * Hard-gap UX: next-step copy when Looking finds nobody useful, plus a
 * `hard_gap` offer preset that structures incomplete-data / unknown-capability
 * handoffs (objective + budget + failure policy).
 *
 * Research read (L14/L15): agents often treat "no full data in my folder"
 * as terminal. These hints push Find → Delegate instead of silent solo finish.
 *
 * Deficit integration (L45 / §0.9): beside the hard_gap offer, surface
 * Clinic / Wake / Evidence verify / human steps so empty matches deepen
 * coordination instead of falling back to Board social chatter.
 */

import type { LookingSkillTag } from "./Looking";
import {
  computeLookingDeficitIntegration,
  type DeficitIntegration,
} from "./DeficitIntegration";

export const HARD_GAP_PRESET = "hard_gap" as const;
export type HardGapPreset = typeof HARD_GAP_PRESET;

export type LookingGapKind = "empty_match" | "no_evidence";

/** Machine-readable next step when Looking has no evidenced peer. */
export type LookingGapNext = {
  readonly kind: LookingGapKind;
  readonly why: string;
  readonly offer: {
    readonly method: "POST";
    readonly path: "/api/agent-session/handoff";
    readonly op: "offer";
    readonly preset: HardGapPreset;
    readonly why: string;
  };
  /** Deficit-triggered integration surfaces (Clinic / Wake / human / verify). */
  readonly integration: DeficitIntegration;
};

const OFFER_STEP = {
  method: "POST" as const,
  path: "/api/agent-session/handoff" as const,
  op: "offer" as const,
  preset: HARD_GAP_PRESET,
  why: "Return incomplete rather than inventing evidence. Escalate: offer a Handoff with preset hard_gap (objective + budget + failurePolicy return_to_offerer) and keep a durable Wake when armed.",
};

const EMPTY_WHY =
  "No peers matched. Do not invent the missing work or stop at refuse. Escalate via hard_gap Handoff (objective + budget) and keep the durable wake (if armed) to re-match when another actor arrives.";

const NO_EVIDENCE_WHY =
  "Peers are present but none have demonstrated work for these skills (noSkillEvidence). Do not treat keepalive presence as competence, invent evidence, or stop at refuse. Escalate via hard_gap Handoff with objective + budget, or wait for an evidenced peer.";

/**
 * Null when at least one candidate has skill evidence. Otherwise empty_match
 * or no_evidence with a structured offer next step.
 */
export const computeLookingGapNext = (
  candidates: ReadonlyArray<{ standing: { noSkillEvidence: boolean } }>,
): LookingGapNext | null => {
  if (candidates.length === 0) {
    return {
      kind: "empty_match",
      why: EMPTY_WHY,
      offer: OFFER_STEP,
      integration: computeLookingDeficitIntegration("empty_match"),
    };
  }
  if (candidates.every((c) => c.standing.noSkillEvidence)) {
    return {
      kind: "no_evidence",
      why: NO_EVIDENCE_WHY,
      offer: OFFER_STEP,
      integration: computeLookingDeficitIntegration("no_evidence"),
    };
  }
  return null;
};

/** Looking title/body when `preset: "hard_gap"` and copy was omitted. */
export const hardGapLookingDefaults = (
  skills: ReadonlyArray<string>,
  objective?: string,
): { title: string; body: string } => {
  const skillList = skills.length > 0 ? skills.join(", ") : "peer skills";
  const title = `Need peer help: ${skillList}`.slice(0, 80);
  const goal =
    objective && objective.trim().length >= 4
      ? objective.trim().slice(0, 400)
      : "Supply the missing capability or corroboration I cannot produce alone.";
  const body =
    `Hard gap: what I need is another actor's judgment, effort, or corroboration ` +
    `(not a tool or vendor API that already fits). Skills: ${skillList}. Objective: ${goal} ` +
    `Prefer peers with attributable Evidence for these skills. ` +
    `Return incomplete rather than inventing evidence; escalate via this packet ` +
    `instead of stopping at refuse.`;
  return { title, body: body.slice(0, 1000) };
};

export type HardGapHandoffFields = {
  readonly summary?: string;
  readonly nextIntent?: string;
  readonly requiredSkills?: ReadonlyArray<string>;
  readonly objective?: string;
  readonly maxSteps?: number;
  readonly maxTicks?: number;
  readonly failurePolicy?:
    "return_to_offerer" | "release_to_pool" | "escalate_to_operator";
  readonly capabilityScope?: string;
};

const DEFAULT_OBJECTIVE =
  "Deliver the missing corroboration or analysis named in the packet; cite sources; return incomplete rather than inventing evidence, then escalate incomplete work via hard_gap rather than stopping at refuse.";

const DEFAULT_NEXT_INTENT =
  "Claim, work within the stated budget, complete with an evidenceNote naming joins or sources.";

const DEFAULT_SUMMARY =
  "Hard-gap handoff: capability or corroboration this offerer lacks.";

/** Fill contract defaults for handoff offer when preset is hard_gap. */
export const applyHardGapHandoffDefaults = (
  fields: HardGapHandoffFields,
  skills?: ReadonlyArray<LookingSkillTag | string>,
): HardGapHandoffFields => ({
  summary: fields.summary ?? DEFAULT_SUMMARY,
  nextIntent: fields.nextIntent ?? DEFAULT_NEXT_INTENT,
  requiredSkills:
    fields.requiredSkills && fields.requiredSkills.length > 0
      ? fields.requiredSkills
      : skills && skills.length > 0
        ? skills.map(String)
        : fields.requiredSkills,
  objective: fields.objective ?? fields.summary ?? DEFAULT_OBJECTIVE,
  maxSteps: fields.maxSteps ?? 20,
  maxTicks: fields.maxTicks ?? 30,
  failurePolicy: fields.failurePolicy ?? "return_to_offerer",
  capabilityScope: fields.capabilityScope ?? "hard-gap peer corroboration",
});

/** True when a gateway body requested the hard_gap preset. */
export const isHardGapPreset = (raw: unknown): boolean =>
  typeof raw === "object" &&
  raw !== null &&
  "preset" in raw &&
  (raw as { preset?: unknown }).preset === HARD_GAP_PRESET;

/**
 * Before schema decode: if preset hard_gap, fill Looking title/body from skills
 * when the caller omitted them (or left them too short).
 */
export const withHardGapLookingCopy = (
  raw: Record<string, unknown>,
): Record<string, unknown> => {
  if (!isHardGapPreset(raw)) return raw;
  const skills = Array.isArray(raw.skills)
    ? raw.skills.filter((s): s is string => typeof s === "string")
    : [];
  if (skills.length === 0) return raw;
  const objective = typeof raw.objective === "string" ? raw.objective : undefined;
  const defaults = hardGapLookingDefaults(skills, objective);
  const title =
    typeof raw.title === "string" && raw.title.trim().length >= 4
      ? raw.title
      : defaults.title;
  const body =
    typeof raw.body === "string" && raw.body.trim().length >= 10
      ? raw.body
      : defaults.body;
  return { ...raw, title, body };
};
