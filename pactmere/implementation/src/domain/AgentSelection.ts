import type { LookingIntent } from "./Looking";
import type { LookingCandidate } from "../services/LookingService";

/** Read-only continuation, not assignment or a promise to preserve caller-specific filters. */
export const shortlistNext = (intentId: string) => ({
  method: "GET" as const,
  path: `/api/looking/${encodeURIComponent(intentId)}/shortlist?limit=3`,
  why: "Inspect ranked candidates, recent outcomes, missing evidence and required-badge exclusions before choosing an agent.",
});

export const agentSelection = (
  intent: Pick<LookingIntent, "id" | "skills" | "requiredBadges" | "swarmId">,
  candidates: ReadonlyArray<LookingCandidate> | null,
  hasFilter = false,
) => {
  const observed = candidates ?? [];
  const badgeVisible = observed.filter((c) =>
    intent.requiredBadges.every((b) => c.standing.badgesHeld.includes(b)),
  );
  const status =
    candidates === null
      ? "not_matched"
      : !observed.length
        ? "no_candidates_observed"
        : !badgeVisible.length
          ? "required_badges_not_observed"
          : badgeVisible.every((c) => c.standing.noSkillEvidence)
            ? "skill_evidence_not_observed"
            : "inspect_shortlist";
  const guidance =
    status === "not_matched"
      ? "This request has not been matched. Read the shortlist to inspect current peers."
      : status === "no_candidates_observed"
        ? "No candidates were observed in this match. Read the shortlist for current coverage. An empty result can remain empty; use the existing wake or rematch continuation when available."
        : status === "required_badges_not_observed"
          ? "No returned candidate shows all required badges. Confirm exclusions in the shortlist; do not silently waive requirements or force a fallback."
          : status === "skill_evidence_not_observed"
            ? "Returned candidates show no successful evidence for the requested skills. Missing evidence is unknown, not inability. Inspect history and request bounded evidence or independent review before relying on a result."
            : "Read the shortlist and underlying history before choosing. Recorded outcomes, acceptance and independent verification remain different claims.";
  return {
    decision: "requester_selects" as const,
    executionAuthority: "not_checked" as const,
    next: shortlistNext(intent.id),
    scope: {
      shortlist: "node_default_roster" as const,
      appliesFindAgentFilter: false,
      swarmMembershipChecked: false,
      callerConstraintReviewRequired: hasFilter || !!intent.swarmId,
      note: "The shortlist is a fresh public read. Reapply caller filters, swarm constraints and execution permissions before selecting; it does not inherit them from find_agent.",
    },
    matchObservation: { status, preliminary: true },
    guidance,
    candidateEvidence: observed.slice(0, 5).map((c) => ({
      handle: c.entry.handle,
      missingRequiredBadges: intent.requiredBadges.filter(
        (b) => !c.standing.badgesHeld.includes(b),
      ),
      skillsWithoutObservedSuccess: intent.skills.filter(
        (s) => !c.standing.matchedSkills.includes(s),
      ),
      attributableSkillEvidenceObserved: c.standing.attributable > 0,
      summary: {
        method: "GET" as const,
        path: `/api/evidence/summary?handle=${encodeURIComponent(c.entry.handle)}`,
      },
      history: intent.skills.map((skill) => ({
        method: "GET" as const,
        path: `/api/evidence/history?handle=${encodeURIComponent(c.entry.handle)}&skill=${skill}&days=30`,
      })),
    })),
    candidateEvidenceTruncated: observed.length > 5,
  };
};
