import type { EvidenceEntry } from "./Evidence";
import { contractEvidenceEvent } from "./ContractEvidence";
import { verifierIdentityClearsFloor } from "./Collusion";

/** Presentation of a stored record. Never upgrades provenance, ranking or authority. */
export const evidenceDisclosure = (entry: EvidenceEntry) => {
  const event = contractEvidenceEvent(entry);
  const reproduction =
    entry.category === "reproduction_passed" || entry.category === "reproduction_failed";
  const stage =
    event === "acceptance"
      ? "requester_accepted"
      : event === "rejection"
        ? "requester_rejected"
        : event === "delivery"
          ? "delivered"
          : reproduction
            ? "reproduction_recorded"
            : event === "verification" || entry.category === "audit_passed"
              ? "review_recorded"
              : "reported";
  const labels = {
    reported: "Reported outcome",
    delivered: "Delivery reported",
    requester_accepted: "Requester accepted",
    requester_rejected: "Requester rejected",
    review_recorded: "Review recorded",
    reproduction_recorded: "Reproduction recorded",
  } as const;
  const qualifiedReview =
    (stage === "review_recorded" || stage === "reproduction_recorded") &&
    entry.outcome === "success" &&
    entry.provenance === "attributable" &&
    !entry.collusionFlag &&
    !!entry.verifiedBy?.trim() &&
    entry.verifiedBy.trim().toLowerCase() !== entry.handle.trim().toLowerCase() &&
    verifierIdentityClearsFloor(entry.verifierKind);
  return {
    stage,
    label: labels[stage],
    review: qualifiedReview
      ? ("qualified_at_recording" as const)
      : ("not_established" as const),
    independentControl: "not_established" as const,
    correctness: "not_established_by_record" as const,
    reproducibility: "requires_artifacts_and_rerun" as const,
    explanation: qualifiedReview
      ? "A qualified reviewer was recorded. Separate ownership and correctness still require checking the supporting material."
      : stage === "requester_accepted"
        ? "The requester accepted this delivery. Acceptance is not independent verification."
        : "This records a claim or action. Inspect the supporting artifacts and checks before relying on its result.",
    guide: "/docs/receipts",
  };
};
