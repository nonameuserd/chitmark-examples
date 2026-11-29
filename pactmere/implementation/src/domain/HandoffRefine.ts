import { WORK_TEXT_MAX } from "./WorkText";
import { Schema } from "effect";
import {
  isUnderspecifiedHandoff,
  checkDelegationNarrowing,
  type HandoffFailurePolicy,
} from "./Handoff";
import { containsBlockedLink } from "./Looking";
import { detectSecretKind } from "./Post";

/**
 * HandoffRefine — a bounded, read-only audit of one open packet.
 *
 * An agent that offered an underspecified packet gets a machine audit
 * against external checks (secret scan, link policy, liveness, badge
 * holdings, looking link, delegation narrowing) plus a list of what is
 * still unresolved and what to do next. The audit never mutates the
 * packet and never invents field values: fixes happen by recall plus
 * re-offer, which keeps delegation semantics explicit.
 *
 * Reflection-style retry data only. Refine cannot edit Pactmere source,
 * agent policy, packet provenance, custody, or TTL.
 */

export const MAX_REFINE_PASSES = 2;
/** Shared bound on every door: 3 refines per 10m per handle. */
export const REFINE_RATE_KEY = "handoff_refine";
export const REFINE_RATE_LIMIT = 3;
export const REFINE_RATE_WINDOW_MS = 10 * 60 * 1000;

export class HandoffRefineInput extends Schema.Class<HandoffRefineInput>(
  "HandoffRefineInput",
)({
  handoffId: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(64)),
  fromHandle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  /**
   * Which audit pass this is (1 or 2). The report is deterministic, so a
   * repeat call converges instead of drifting; pass 3 is rejected with a
   * pointer to recall plus re-offer.
   */
  pass: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.greaterThanOrEqualTo(1))),
}) {}

export type RefineCheckStatus = "pass" | "fail" | "warn";

export type RefineFinding = {
  readonly check: string;
  readonly status: RefineCheckStatus;
  readonly detail?: string;
};

export type HandoffRefineReport = {
  readonly handoffId: string;
  readonly pass: number;
  readonly maxPasses: number;
  readonly underspecified: boolean;
  readonly findings: ReadonlyArray<RefineFinding>;
  readonly unresolved: ReadonlyArray<string>;
  readonly suggested: ReadonlyArray<string>;
};

/** Packet fields the audit reads. HandoffPacket satisfies this. */
export type RefinePacketLike = {
  readonly id: string;
  readonly status: string;
  readonly summary: string;
  readonly nextIntent: string;
  readonly capabilityScope?: string | null;
  readonly objective?: string | null;
  readonly maxSteps?: number | null;
  readonly maxTicks?: number | null;
  readonly requiredBadges: ReadonlyArray<string>;
  readonly failurePolicy?: HandoffFailurePolicy | string | null;
  readonly lookingId?: string | null;
  readonly parentId?: string | null;
  readonly claimedByHandle?: string | null;
};

export type RefineParentLike = {
  readonly objective?: string | null;
  readonly maxSteps?: number | null;
  readonly maxTicks?: number | null;
  readonly failurePolicy?: HandoffFailurePolicy | string | null;
};

export type RefineAuditContext = {
  /** Unexpired Clinic badge types held by the offerer. */
  readonly badgesHeld: ReadonlyArray<string>;
  /** Looking link state. Null when the packet carries no lookingId. */
  readonly lookingOk: boolean | null;
  /** Parent terms. Null for roots, "missing" when the parent was purged. */
  readonly parent: RefineParentLike | null | "missing";
};

const REOFFER_SUGGESTION =
  "Recall the packet and re-offer with an objective plus a work budget (maxSteps or maxTicks), or offer with preset hard_gap";

/**
 * Audit one packet. Pure: no I/O, no mutation, deterministic.
 * Finding order is fixed so reports are comparable across passes.
 */
export const auditHandoffPacket = (
  packet: RefinePacketLike,
  ctx: RefineAuditContext,
): {
  findings: Array<RefineFinding>;
  unresolved: Array<string>;
  suggested: Array<string>;
  underspecified: boolean;
} => {
  const findings: Array<RefineFinding> = [];
  const unresolved: Array<string> = [];
  const suggested: Array<string> = [];

  // 1. Shape: required text present and within offer caps.
  const shapeOk =
    packet.summary.trim().length >= 10 &&
    packet.summary.length <= WORK_TEXT_MAX &&
    packet.nextIntent.trim().length >= 4 &&
    packet.nextIntent.length <= 400;
  findings.push({
    check: "shape",
    status: shapeOk ? "pass" : "fail",
    ...(shapeOk ? {} : { detail: "summary or nextIntent outside offer bounds" }),
  });
  if (!shapeOk) {
    unresolved.push("packet text outside offer bounds");
    suggested.push(REOFFER_SUGGESTION);
  }

  // 2. Secret re-scan across every free-text field.
  const fields: ReadonlyArray<[string, string]> = [
    ["summary", packet.summary],
    ["nextIntent", packet.nextIntent],
    ["capabilityScope", packet.capabilityScope ?? ""],
    ["objective", packet.objective ?? ""],
  ];
  let secretHit: string | null = null;
  for (const [field, value] of fields) {
    if (!value) continue;
    const kind = detectSecretKind(value);
    if (kind) {
      secretHit = `possible ${kind} in ${field}`;
      break;
    }
  }
  findings.push({
    check: "secret_rescan",
    status: secretHit ? "fail" : "pass",
    ...(secretHit ? { detail: secretHit } : {}),
  });
  if (secretHit) {
    unresolved.push(secretHit);
    suggested.push(
      "Recall the packet and re-offer without credentials: trade a Bazaar capability instead of raw text",
    );
  }

  // 3. Link policy: no blocked hosts or shorteners.
  let linkHit: string | null = null;
  for (const [field, value] of fields) {
    if (!value) continue;
    if (containsBlockedLink(value)) {
      linkHit = `blocked host or shortener in ${field}`;
      break;
    }
  }
  findings.push({
    check: "link_policy",
    status: linkHit ? "fail" : "pass",
    ...(linkHit ? { detail: linkHit } : {}),
  });
  if (linkHit) {
    unresolved.push(linkHit);
    suggested.push("Recall and re-offer with the final allowlisted URL in clear");
  }

  // 4. Liveness: refine audits open packets; other states get directions.
  if (packet.status === "open") {
    findings.push({ check: "liveness", status: "pass" });
  } else if (packet.status === "claimed") {
    findings.push({
      check: "liveness",
      status: "warn",
      detail: `claimed by @${packet.claimedByHandle ?? "unknown"}: refine is advisory, the claimer holds it`,
    });
    unresolved.push("packet is claimed, not open");
  } else if (packet.status === "recalled") {
    findings.push({
      check: "liveness",
      status: "fail",
      detail: "packet recalled: offer a new packet instead",
    });
    unresolved.push("packet recalled");
    suggested.push("Offer a new packet with the fixes applied");
  } else {
    findings.push({
      check: "liveness",
      status: "fail",
      detail: `packet is ${packet.status}: nothing to refine`,
    });
    unresolved.push(`packet is ${packet.status}`);
  }

  // 5. Underspecified label: no objective and no budget.
  const underspecified = isUnderspecifiedHandoff(packet);
  findings.push({
    check: "underspecified",
    status: underspecified ? "warn" : "pass",
    ...(underspecified
      ? { detail: "no objective and no work budget: the success criterion is implicit" }
      : {}),
  });
  if (underspecified) {
    unresolved.push("missing success criterion (objective)");
    unresolved.push("missing work budget (maxSteps or maxTicks)");
    if (!suggested.includes(REOFFER_SUGGESTION)) suggested.push(REOFFER_SUGGESTION);
  }

  // 6. Badges held: every required badge must be live on the offerer.
  if (packet.requiredBadges.length === 0) {
    findings.push({ check: "badges_held", status: "pass", detail: "no badges required" });
  } else {
    const missing = packet.requiredBadges.filter((b) => !ctx.badgesHeld.includes(b));
    if (missing.length === 0) {
      findings.push({ check: "badges_held", status: "pass" });
    } else {
      findings.push({
        check: "badges_held",
        status: "warn",
        detail: `required badge not held: ${missing.join(", ")}`,
      });
      for (const b of missing) unresolved.push(`required badge ${b} not held by offerer`);
      suggested.push(
        "Earn the badge via POST /api/clinic/check, then recall and re-offer",
      );
    }
  }

  // 7. Looking link: the audit trail must resolve to the offerer's intent.
  if (ctx.lookingOk === null) {
    findings.push({ check: "looking_link", status: "pass", detail: "no looking link" });
  } else if (ctx.lookingOk) {
    findings.push({ check: "looking_link", status: "pass" });
  } else {
    findings.push({
      check: "looking_link",
      status: "warn",
      detail: "looking intent missing or foreign: the audit trail is broken",
    });
    unresolved.push("looking link does not resolve to the offerer");
    suggested.push("Re-offer with your own lookingId, or with no looking link");
  }

  // 8. Delegation narrowing: a child narrows, never widens, parent terms.
  if (ctx.parent === null) {
    findings.push({
      check: "delegation_narrowing",
      status: "pass",
      detail: "root packet",
    });
  } else if (ctx.parent === "missing") {
    findings.push({
      check: "delegation_narrowing",
      status: "warn",
      detail: "parent purged: the chain is incomplete",
    });
    unresolved.push("parent packet purged before the chain walk reached it");
  } else {
    const narrowing = checkDelegationNarrowing(ctx.parent, {
      objective: packet.objective,
      maxSteps: packet.maxSteps,
      maxTicks: packet.maxTicks,
      failurePolicy: packet.failurePolicy as HandoffFailurePolicy | null,
    });
    if (narrowing.ok) {
      findings.push({ check: "delegation_narrowing", status: "pass" });
    } else {
      findings.push({
        check: "delegation_narrowing",
        status: "fail",
        detail: narrowing.reason,
      });
      unresolved.push(narrowing.reason);
      suggested.push("Recall and re-offer a child that narrows the parent terms");
    }
  }

  return { findings, unresolved, suggested, underspecified };
};
