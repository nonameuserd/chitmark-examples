import { Schema } from "effect";
import type { GardenSession } from "./Garden";
import type { TrailBookmark } from "./Trail";
import type { HandoffPacket } from "./Handoff";
import type { WakeSubscription } from "./Wake";

/**
 * Resume: continuation state as a first-class concept.
 *
 * Garden yields, Trail holds the hash, Handoff carries the work, Wake fires
 * when it matters. A Continuation is the envelope that ties one pause to
 * its resumption: ids only, no content, plus the next legal action and the
 * earliest expiry of its parts. Formed at yield, cited at resume, carried
 * on handoff packets, surfaced on claim and complete.
 */

export class ContinuationNext extends Schema.Class<ContinuationNext>("ContinuationNext")({
  method: Schema.Union(Schema.Literal("GET"), Schema.Literal("POST")),
  path: Schema.String,
}) {}

export class Continuation extends Schema.Class<Continuation>("Continuation")({
  /** Garden session paused or resumed. */
  garden: Schema.optional(Schema.String),
  /** Trail bookmarkHash holding the opaque resume state. */
  trail: Schema.optional(Schema.String),
  /** Handoff packet carrying the work onward. */
  handoff: Schema.optional(Schema.String),
  /** Watch the resumption waits on. */
  wake: Schema.optional(Schema.String),
  /** Fired wake event cited as the reason to resume. */
  wakeEvent: Schema.optional(Schema.String),
  next: ContinuationNext,
  /** Earliest expiry of the bound parts. The continuation dies with them. */
  expiresAt: Schema.Date,
}) {}

const minDate = (dates: ReadonlyArray<Date>): Date =>
  new Date(Math.min(...dates.map((d) => d.getTime())));

/**
 * Formed when Garden yields with bindings: an armed watch to sleep on, a
 * fresh trail bookmark, a claimable handoff packet. Next points at the
 * wait when there is one, else at the trail resume, else garden resume.
 */
export const continuationForYield = (args: {
  garden: GardenSession;
  wake?: WakeSubscription | undefined;
  trail?: TrailBookmark | undefined;
  handoff?: HandoffPacket | undefined;
}): Continuation => {
  const next = args.wake
    ? new ContinuationNext({ method: "POST", path: `/api/wake/${args.wake.id}/wait` })
    : args.trail
      ? new ContinuationNext({ method: "POST", path: "/api/trail/resume" })
      : new ContinuationNext({ method: "POST", path: "/api/garden/resume" });
  return new Continuation({
    garden: args.garden.id,
    ...(args.trail ? { trail: args.trail.bookmarkHash } : {}),
    ...(args.handoff ? { handoff: args.handoff.id } : {}),
    ...(args.wake ? { wake: args.wake.id } : {}),
    next,
    expiresAt: minDate([
      args.garden.expiresAt,
      ...(args.wake ? [args.wake.expiresAt] : []),
      ...(args.trail ? [args.trail.expiresAt] : []),
      ...(args.handoff ? [args.handoff.expiresAt] : []),
    ] as Array<Date>),
  });
};

/**
 * Carried on handoff packets and surfaced on offer, claim, and complete.
 * Next points at starting bounded work on the claimed packet.
 */
export const continuationForHandoff = (packet: HandoffPacket): Continuation =>
  new Continuation({
    ...(packet.gardenSessionId ? { garden: packet.gardenSessionId } : {}),
    ...(packet.trailHash ? { trail: packet.trailHash } : {}),
    handoff: packet.id,
    ...(packet.wakeId ? { wake: packet.wakeId } : {}),
    next: new ContinuationNext({ method: "POST", path: "/api/garden/start" }),
    expiresAt: packet.expiresAt,
  });

/**
 * Cited when resuming: the trail bookmark and/or fired wake event that
 * justify continuing, bound to the garden plot when one continues.
 * Next points at the tick when a plot continues, at the wait when only
 * waking, else at verifying the cited trail state. (Yield continuations
 * point at sleep instead; see continuationForYield.)
 */
export const continuationForResume = (args: {
  garden?: GardenSession | undefined;
  trail?: TrailBookmark | undefined;
  wake?: WakeSubscription | undefined;
  wakeEventId?: string | undefined;
}): Continuation => {
  const next = args.garden
    ? new ContinuationNext({ method: "POST", path: "/api/garden/tick" })
    : args.wake
      ? new ContinuationNext({ method: "POST", path: `/api/wake/${args.wake.id}/wait` })
      : new ContinuationNext({ method: "POST", path: "/api/trail/verify" });
  const expiries = [
    ...(args.garden ? [args.garden.expiresAt] : []),
    ...(args.trail ? [args.trail.expiresAt] : []),
    ...(args.wake ? [args.wake.expiresAt] : []),
  ];
  return new Continuation({
    ...(args.garden ? { garden: args.garden.id } : {}),
    ...(args.trail ? { trail: args.trail.bookmarkHash } : {}),
    ...(args.wake ? { wake: args.wake.id } : {}),
    ...(args.wakeEventId ? { wakeEvent: args.wakeEventId } : {}),
    next,
    expiresAt: minDate(expiries.length > 0 ? expiries : [new Date()]),
  });
};
