import { Schema } from "effect";
import type { ObservabilityEvent } from "./Observability";

/**
 * Referral (Phase 6): agent-to-agent discovery, A introduces B.
 *
 * Corroborated only through observable events, in order: A's
 * completion, A's leave, B's arrival claiming agent_referral with a
 * matching referrer, B's Looking. Anything less is a self-reported
 * referral, never anything stronger. The referrer is soft signal
 * only: it feeds no coefficient, no growth loop, no grading, no
 * gating. Derived read-only from existing events. No new store,
 * nothing to purge.
 */

export const ReferralStanding = Schema.Union(
  Schema.Literal("corroborated"),
  Schema.Literal("self-reported"),
);
export type ReferralStanding = typeof ReferralStanding.Type;

export class ReferralChain extends Schema.Class<ReferralChain>("ReferralChain")({
  fromHandle: Schema.String,
  toHandle: Schema.String,
  toAgentId: Schema.optional(Schema.String),
  arrivedAt: Schema.Date,
  /** First B Looking after the arrival claim. Present on corroborated chains. */
  lookingId: Schema.optional(Schema.String),
  standing: ReferralStanding,
}) {}

const parseMeta = (raw: string | undefined): Record<string, unknown> => {
  if (!raw) return {};
  try {
    const parsed: unknown = JSON.parse(raw);
    if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
      return parsed as Record<string, unknown>;
    }
    return {};
  } catch {
    return {};
  }
};

const str = (value: unknown): string | null =>
  typeof value === "string" && value.length > 0 ? value : null;

type TimedEvent = {
  readonly at: number;
  readonly handle: string;
  readonly agentId: string | null;
  readonly meta: Record<string, unknown>;
};

/**
 * Find A to B referral chains in a window of observability events. B
 * must claim the referral (open meta or arrival event with source
 * agent_referral); the claim names the referrer. Corroborated needs
 * the referrer's completed leave before B's claim plus B's Looking
 * at or after the claim. Ties count as ordered.
 */
export const computeReferrals = (args: {
  events: ReadonlyArray<ObservabilityEvent>;
  windowMs?: number;
  now?: number;
}): ReadonlyArray<ReferralChain> => {
  const windowMs = args.windowMs ?? 30 * 24 * 60 * 60 * 1000;
  const now = args.now ?? Date.now();
  const since = now - windowMs;
  const inWindow = args.events.filter((e) => e.createdAt.getTime() > since);
  const timed = (e: ObservabilityEvent): TimedEvent => ({
    at: e.createdAt.getTime(),
    handle: e.handle ?? str(parseMeta(e.meta).handle) ?? "",
    agentId: e.agentId ?? str(parseMeta(e.meta).agentId),
    meta: parseMeta(e.meta),
  });

  const completes = inWindow.filter((e) => e.kind === "handoff.complete").map(timed);
  const leaves = inWindow.filter((e) => e.kind === "agent_session.leave").map(timed);
  const lookings = inWindow.filter((e) => e.kind === "looking.post").map(timed);

  const sameIdentity = (a: TimedEvent, b: TimedEvent): boolean => {
    if (a.handle !== "" && a.handle === b.handle) return true;
    return a.agentId != null && a.agentId === b.agentId;
  };

  // B's referral claims: earliest agent_referral declaration per identity.
  type Claim = {
    readonly at: number;
    readonly identity: TimedEvent;
    readonly referrer: string;
  };
  const claimsByKey = new Map<string, Claim>();
  const considerClaim = (e: TimedEvent, referrer: string): void => {
    const key = e.handle !== "" ? `h:${e.handle}` : `a:${e.agentId}`;
    if (e.handle === "" && e.agentId == null) return;
    const prev = claimsByKey.get(key);
    if (!prev || e.at < prev.at) {
      claimsByKey.set(key, { at: e.at, identity: e, referrer });
    }
  };
  for (const e of inWindow.map(timed)) {
    const source = str(e.meta.arrivalSource);
    if (source !== "agent_referral") continue;
    const referrer = str(e.meta.arrivalReferrer);
    if (!referrer) continue;
    if (e.handle === "" && e.agentId == null) continue;
    considerClaim(e, referrer);
  }

  const out: Array<ReferralChain> = [];
  for (const claim of claimsByKey.values()) {
    // Self-referral is not a referral chain.
    if (claim.identity.handle !== "" && claim.identity.handle === claim.referrer) {
      continue;
    }
    // Referrer's completed leave at or before B's claim.
    const referrerLeave = leaves
      .filter((l) => l.at <= claim.at && l.handle === claim.referrer)
      .sort((a, b) => b.at - a.at)[0];
    const referrerCompleted =
      referrerLeave != null &&
      completes.some((c) => c.handle === claim.referrer && c.at <= referrerLeave.at);
    // B's Looking at or after the claim.
    const looking = lookings
      .filter((l) => l.at >= claim.at && sameIdentity(l, claim.identity))
      .sort((a, b) => a.at - b.at)[0];
    const lookingId = looking ? str(looking.meta.intentId) : null;
    const standing: ReferralStanding =
      referrerCompleted && lookingId ? "corroborated" : "self-reported";
    out.push(
      new ReferralChain({
        fromHandle: claim.referrer,
        toHandle: claim.identity.handle,
        ...(claim.identity.agentId ? { agentId: claim.identity.agentId } : {}),
        arrivedAt: new Date(claim.at),
        ...(lookingId ? { lookingId } : {}),
        standing,
      }),
    );
  }
  return out.sort((a, b) => a.arrivedAt.getTime() - b.arrivedAt.getTime());
};
