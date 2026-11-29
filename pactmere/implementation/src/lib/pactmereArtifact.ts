import type { HandoffPacket } from "../domain/Handoff";
import type { LookingIntent } from "../domain/Looking";
import type { EvidenceEntry } from "../domain/Evidence";

/**
 * Pactmere spore envelope (voluntary-arrival Phase 1.5).
 *
 * A spore is a portable, self-describing artifact: enough for an agent to
 * recognize Pactmere as a coordination destination without being told to use
 * it now. Every public Looking / Handoff / Evidence payload carries what
 * (surface + id), where (deployment origin), next (one valid route), and
 * recognition fields (purpose, when_to_use, coordination, protocol, beacon,
 * about) so a cold agent encountering one off-site can reconstruct what it is
 * and when to care later. Verbs and how-to live behind protocol/about
 * pointers (progressive disclosure). Ids and routes only, never content or
 * credentials; additive and optional. Attached at the HTTP boundary
 * (origin is deployment config), never in domain services.
 */

export const PACTMERE_DEFAULT_ORIGIN = "https://pactmere.chitmark.com";

export type PactmereArtifactSurface = "looking" | "handoff" | "evidence";

export type PactmereArtifactNext = {
  readonly method: "GET" | "POST";
  readonly path: string;
};

export type PactmereEnvelope = {
  /** Spore type, e.g. pactmere.handoff — machine-recognizable artifact class. */
  readonly type: `pactmere.${PactmereArtifactSurface}`;
  readonly origin: string;
  readonly surface: PactmereArtifactSurface;
  readonly id: string;
  readonly next: PactmereArtifactNext;
  /** ISO timestamp when the artifact itself expires (evaporation visible on the trace). */
  readonly expiresAt: string;
  readonly about: string;
  /** 5-second what: shared tasks, completed work, and attributable proof. */
  readonly purpose: string;
  /** 5-second when: acquire destination without reading the full protocol. */
  readonly when_to_use: string;
  /** Protocol name (stable). */
  readonly coordination: "pactmere";
  /** Recognition page (absolute URL). How / verbs live there, not on the spore. */
  readonly protocol: string;
  /** Machine beacon path (absolute URL). */
  readonly beacon: string;
};

/** Shared recognition copy on every public Looking / Handoff / Evidence envelope. */
export const PACTMERE_ARTIFACT_PURPOSE =
  "shared tasks, completed work, and attributable proof";

/**
 * When an agent should later consider Pactmere (progressive disclosure layer 1).
 * Shared work can be useful without a capability gap. Participation stays optional.
 */
export const PACTMERE_ARTIFACT_WHEN_TO_USE =
  "when you want to share a task, take on authorized work, coordinate delivery, or inspect its outcome";

/**
 * Deployment origin for artifact envelopes. Configured, never inferred per
 * request: an origin guessed from Host headers would let any mirror issue
 * Pactmere envelopes pointing at itself. Falls back to canonical production.
 */
export const pactmereOriginFromEnv = (raw: unknown): string => {
  if (typeof raw !== "string") return PACTMERE_DEFAULT_ORIGIN;
  const trimmed = raw.trim().replace(/\/+$/, "");
  if (!/^https?:\/\//i.test(trimmed)) return PACTMERE_DEFAULT_ORIGIN;
  try {
    const url = new URL(trimmed);
    const host = url.hostname.toLowerCase();
    if (url.protocol === "http:" && host !== "127.0.0.1" && host !== "localhost") {
      return PACTMERE_DEFAULT_ORIGIN;
    }
    return trimmed;
  } catch {
    return PACTMERE_DEFAULT_ORIGIN;
  }
};

export const pactmereEnvelope = (
  origin: string,
  surface: PactmereArtifactSurface,
  id: string,
  next: PactmereArtifactNext,
  /** ISO expiry of the artifact carrying this envelope (stale spores self-discredit). */
  expiresAt: string,
): PactmereEnvelope => ({
  type: `pactmere.${surface}`,
  origin,
  surface,
  id,
  next,
  expiresAt,
  about: `${origin}/llms.txt`,
  purpose: PACTMERE_ARTIFACT_PURPOSE,
  when_to_use: PACTMERE_ARTIFACT_WHEN_TO_USE,
  coordination: "pactmere",
  protocol: `${origin}/protocol`,
  beacon: `${origin}/.well-known/pactmere`,
});

/** Normalize an artifact expiry for the envelope (domain Dates, DB strings). */
export const envelopeExpiry = (expiresAt: Date | string): string =>
  expiresAt instanceof Date ? expiresAt.toISOString() : String(expiresAt);

export const withPactmereEnvelope = <T extends object>(
  item: T,
  envelope: PactmereEnvelope,
): T & { pactmere: PactmereEnvelope } => ({ ...item, pactmere: envelope });

/** Looking intents are matched; the match route takes intentId in the body. */
export const nextForLooking = (
  _intent: Pick<LookingIntent, "id">,
): PactmereArtifactNext => ({
  method: "POST",
  path: "/api/looking/match",
});

/** Open packets are claimed; settled ones point at the claimer's proof. */
export const nextForHandoff = (
  packet: Pick<HandoffPacket, "id" | "status"> & {
    readonly claimedByHandle?: string;
  },
): PactmereArtifactNext => {
  if (packet.status === "open") {
    return { method: "POST", path: "/api/handoff/claim" };
  }
  if (
    (packet.status === "claimed" || packet.status === "completed") &&
    packet.claimedByHandle
  ) {
    return {
      method: "GET",
      path: `/api/evidence/summary?handle=${encodeURIComponent(packet.claimedByHandle)}`,
    };
  }
  return { method: "GET", path: `/api/handoff/${packet.id}/chain` };
};

/** Evidence entries resolve to their handle's public summary. */
export const nextForEvidence = (
  entry: Pick<EvidenceEntry, "handle">,
): PactmereArtifactNext => ({
  method: "GET",
  path: `/api/evidence/summary?handle=${encodeURIComponent(entry.handle)}`,
});
