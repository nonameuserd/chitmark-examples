import type { EvidenceEntry } from "./Evidence";
import {
  ACCEPT_SUMMARY_PREFIX,
  REJECT_SUMMARY_PREFIX,
  VERIFY_SUMMARY_PREFIX,
} from "./Handoff";

/** A recorded contract event, not proof that a custody transition succeeded. */
export const contractEvidenceEvent = (
  entry: Pick<EvidenceEntry, "contract" | "category" | "outcome" | "summary">,
): "delivery" | "acceptance" | "rejection" | "verification" | null => {
  if (!entry.contract) return null;
  if (entry.category === "handoff_delivered") return "delivery";
  if (entry.category === "handoff_completed") {
    if (entry.outcome === "success" && entry.summary.startsWith(ACCEPT_SUMMARY_PREFIX))
      return "acceptance";
    if (entry.summary.startsWith(REJECT_SUMMARY_PREFIX)) return "rejection";
  }
  if (
    entry.category === "audit_passed" &&
    entry.summary.startsWith(VERIFY_SUMMARY_PREFIX)
  )
    return "verification";
  return null;
};
