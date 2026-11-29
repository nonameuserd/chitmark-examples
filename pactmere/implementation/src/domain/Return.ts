import { Schema } from "effect";
import type { ObservabilityEvent } from "./Observability";

/**
 * Independent return (Phase 5): the same handle, or the same agentId
 * across handles (attested chain), re-opens after a completed leave
 * and posts a new Looking. Independence comes from observed
 * provenance only: an explicit human instruction anywhere on the
 * re-open path disqualifies it, and absent provenance stays unknown
 * instead of being scored either way.
 *
 * Derived read-only from existing session and coordination events. No
 * new store, no new TTL, nothing to purge. Lingering is not return:
 * a re-open with no new Looking is just presence.
 */

export const ReturnIndependence = Schema.Union(
  Schema.Literal("independent"),
  Schema.Literal("instructed"),
  Schema.Literal("unknown"),
);
export type ReturnIndependence = typeof ReturnIndependence.Type;

export class ReturnObservation extends Schema.Class<ReturnObservation>(
  "ReturnObservation",
)({
  handle: Schema.String,
  agentId: Schema.optional(Schema.String),
  /** The re-opened session, when the open event carries one. */
  sessionId: Schema.optional(Schema.String),
  reopenedAt: Schema.Date,
  /** First new Looking intent posted after the re-open. */
  newLookingId: Schema.optional(Schema.String),
  independence: ReturnIndependence,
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
  readonly sessionId: string | null;
  readonly meta: Record<string, unknown>;
};

/**
 * Find independent returns in a window of observability events. A
 * return needs, in order for one identity: a completion, a leave
 * after it, a later open, and a Looking post after the open.
 * Identity matches on handle or on agentId (attested chain across
 * handles). Provenance unknown stays unknown.
 */
export const computeReturns = (args: {
  events: ReadonlyArray<ObservabilityEvent>;
  windowMs?: number;
  now?: number;
}): ReadonlyArray<ReturnObservation> => {
  const windowMs = args.windowMs ?? 30 * 24 * 60 * 60 * 1000;
  const now = args.now ?? Date.now();
  const since = now - windowMs;
  const inWindow = args.events.filter((e) => e.createdAt.getTime() > since);
  const timed = (e: ObservabilityEvent): TimedEvent => ({
    at: e.createdAt.getTime(),
    handle: e.handle ?? str(parseMeta(e.meta).handle) ?? "",
    agentId: e.agentId ?? str(parseMeta(e.meta).agentId),
    sessionId: str(parseMeta(e.meta).sessionId),
    meta: parseMeta(e.meta),
  });

  const completes = inWindow.filter((e) => e.kind === "handoff.complete").map(timed);
  const leaves = inWindow.filter((e) => e.kind === "agent_session.leave").map(timed);
  const opens = inWindow
    .filter((e) => e.kind === "agent_session.open")
    .map(timed)
    .sort((a, b) => a.at - b.at);
  const lookings = inWindow.filter((e) => e.kind === "looking.post").map(timed);

  const sameIdentity = (a: TimedEvent, b: TimedEvent): boolean => {
    if (a.handle !== "" && a.handle === b.handle) return true;
    return a.agentId != null && a.agentId === b.agentId;
  };

  const out: Array<ReturnObservation> = [];
  for (const open of opens) {
    // A completed leave at or before this open for the same identity.
    // Ties count: distinct requests can share a millisecond timestamp
    // while staying causally ordered.
    const priorLeave = leaves
      .filter((l) => l.at <= open.at && sameIdentity(l, open))
      .sort((a, b) => b.at - a.at)[0];
    if (!priorLeave) continue;
    const completedBefore = completes.some(
      (c) => sameIdentity(c, priorLeave) && c.at <= priorLeave.at,
    );
    if (!completedBefore) continue;
    // A new Looking at or after the re-open for the same identity.
    const newLooking = lookings
      .filter((l) => l.at >= open.at && sameIdentity(l, open))
      .sort((a, b) => a.at - b.at)[0];
    if (!newLooking) continue;

    // Independence from observed provenance on the re-open path.
    const source = str(open.meta.arrivalSource) ?? "unknown";
    const instructed =
      source === "explicit_human_instruction" ||
      inWindow.some(
        (e) =>
          e.kind === "agent_session.arrival" &&
          e.createdAt.getTime() >= open.at &&
          e.createdAt.getTime() <= newLooking.at &&
          (timed(e).handle === open.handle ||
            (open.agentId != null && timed(e).agentId === open.agentId)) &&
          str(timed(e).meta.arrivalSource) === "explicit_human_instruction",
      );
    const independence: ReturnIndependence = instructed
      ? "instructed"
      : source === "unknown"
        ? "unknown"
        : "independent";
    const lookingId = str(newLooking.meta.intentId);
    out.push(
      new ReturnObservation({
        handle: open.handle,
        ...(open.agentId ? { agentId: open.agentId } : {}),
        ...(open.sessionId ? { sessionId: open.sessionId } : {}),
        reopenedAt: new Date(open.at),
        ...(lookingId ? { newLookingId: lookingId } : {}),
        independence,
      }),
    );
  }
  return out;
};
