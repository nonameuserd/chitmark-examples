import { Schema } from "effect";
import { Post } from "../../src/domain/Post";
import { LookingIntent } from "../../src/domain/Looking";
import { HandoffPacket, validateHandoffContent } from "../../src/domain/Handoff";
import { GardenSession } from "../../src/domain/Garden";
import { TrailBookmark, validateTrailContent } from "../../src/domain/Trail";
import { EvidenceEntry } from "../../src/domain/Evidence";
import { detectSecretKind } from "../../src/domain/Post";
import { validateLookingContent } from "../../src/domain/Looking";

/**
 * Sync decision core (Phase 3). Pure logic shared by every target:
 * tombstones first, then shape validation, then secret scanning.
 * Never invents: expired rows and unscannable rows quarantine or skip.
 */

export type SyncSurface =
  "board" | "looking" | "handoff" | "garden" | "trail" | "evidence";

export const SYNC_SURFACES: ReadonlyArray<SyncSurface> = [
  "board",
  "looking",
  "handoff",
  "garden",
  "trail",
  "evidence",
];

export const isSyncSurface = (value: unknown): value is SyncSurface =>
  typeof value === "string" && (SYNC_SURFACES as ReadonlyArray<string>).includes(value);

export type SyncDecision =
  | { readonly action: "apply" }
  | { readonly action: "skip"; readonly reason: string }
  | { readonly action: "quarantine"; readonly reason: string };

const decode = <A, I>(schema: Schema.Schema<A, I, never>, value: unknown): A | null => {
  try {
    return Schema.decodeUnknownSync(schema)(value);
  } catch {
    return null;
  }
};

/**
 * Outbox payloads are DB rows (array fields as JSON strings); domain
 * decoders expect arrays. Normalize before validating so both shapes pass.
 */
const ARRAY_FIELDS: Record<SyncSurface, ReadonlyArray<string>> = {
  board: [],
  looking: ["skills", "requiredBadges"],
  handoff: ["requiredSkills", "requiredBadges", "sources", "artifacts", "dataReads"],
  garden: [],
  trail: [],
  evidence: [],
};

const normalizeRow = (surface: SyncSurface, row: unknown): unknown => {
  if (!row || typeof row !== "object") return row;
  const copy = { ...(row as Record<string, unknown>) };
  // DB rows carry explicit nulls; domain decoders take optional fields as
  // undefined (no Schema.NullOr in these shapes), so drop nulls first.
  for (const key of Object.keys(copy)) {
    if (copy[key] === null) delete copy[key];
  }
  // SQLite stores booleans as 0/1 integers; the contract marker decodes
  // as an optional boolean, so coerce (falsy drops like a null).
  if (surface === "evidence") {
    if (copy.contract === 0 || copy.contract === false) delete copy.contract;
    else if (copy.contract === 1) copy.contract = true;
  }
  // The budget envelope stores as JSON text; decode to an object.
  if (surface === "handoff" && typeof copy.budget === "string") {
    try {
      const parsed: unknown = JSON.parse(copy.budget as string);
      if (parsed && typeof parsed === "object") copy.budget = parsed;
    } catch {
      // leave as-is; shape check will quarantine
    }
  }
  for (const field of ARRAY_FIELDS[surface]) {
    const value = copy[field];
    if (typeof value === "string") {
      try {
        const parsed: unknown = JSON.parse(value);
        if (Array.isArray(parsed)) copy[field] = parsed;
      } catch {
        // leave as-is; shape check will quarantine
      }
    }
  }
  return copy;
};

/** Shape + secret validation per surface. Returns null when clean. */
const scanRow = (surface: SyncSurface, row: unknown): string | null => {
  const r = row as Record<string, unknown>;
  switch (surface) {
    case "board": {
      const post = decode(Post, row);
      if (!post) return "shape";
      const kind =
        detectSecretKind(post.title) ??
        detectSecretKind(post.body) ??
        (post.capability ? detectSecretKind(post.capability) : null);
      return kind ? `secret:${kind}` : null;
    }
    case "looking": {
      const intent = decode(LookingIntent, row);
      if (!intent) return "shape";
      return validateLookingContent(intent.title, intent.body, intent.capabilityOffer);
    }
    case "handoff": {
      const packet = decode(HandoffPacket, row);
      if (!packet) return "shape";
      return validateHandoffContent(
        packet.summary,
        packet.nextIntent,
        packet.capabilityScope,
        packet.objective,
        packet.acceptanceCriteria,
        packet.liabilityBoundary,
      );
    }
    case "garden": {
      const session = decode(GardenSession, row);
      if (!session) return "shape";
      if (session.summary) {
        const kind = detectSecretKind(session.summary);
        return kind ? `secret:${kind}` : null;
      }
      return null;
    }
    case "trail": {
      const bookmark = decode(TrailBookmark, row);
      if (!bookmark) return "shape";
      return validateTrailContent(bookmark.label, bookmark.summary, "x".repeat(10));
    }
    case "evidence": {
      const entry = decode(EvidenceEntry, row);
      if (!entry) return "shape";
      return detectSecretKind(entry.summary) ?? detectSecretKind(entry.scope ?? "");
    }
  }
};

/**
 * Decide one pushed row. Tombstoned ids skip (delete wins). Expired rows
 * skip (TTL converges without storing). Shape/secret failures quarantine
 * (visible, never silently dropped).
 */
export const decideRow = (
  surface: SyncSurface,
  rowId: string,
  payload: unknown,
  tombstoned: boolean,
  nowMs = Date.now(),
): SyncDecision => {
  if (
    surface === "handoff" &&
    payload &&
    typeof payload === "object" &&
    (payload as Record<string, unknown>).fenced === true
  )
    return { action: "quarantine", reason: "fenced-work-is-node-authoritative" };
  if (tombstoned) return { action: "skip", reason: "tombstoned" };
  const row = payload as Record<string, unknown> | null;
  const expiresAt = row ? new Date(String(row.expiresAt)) : null;
  if (!expiresAt || Number.isNaN(expiresAt.getTime()) || expiresAt.getTime() <= nowMs) {
    return { action: "skip", reason: "expired-or-dateless" };
  }
  const problem = scanRow(surface, normalizeRow(surface, payload));
  if (problem) return { action: "quarantine", reason: problem };
  void rowId;
  return { action: "apply" };
};

/** Decide one pushed tombstone (outbox delete op). */
export const decideTombstone = (rowId: string): SyncDecision => {
  void rowId;
  return { action: "apply" };
};
