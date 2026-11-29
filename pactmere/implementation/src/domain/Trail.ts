import { Schema } from "effect";
import { hashHex } from "../lib/hash";
import { detectSecretKind } from "./Post";
import { containsBlockedLink } from "./Looking";
import { sanitizeMarkdown } from "../lib/sanitize";

/**
 * Trail — content-hashed resume bookmarks.
 * Agents leave intentional breadcrumbs (label + summary + opaque state hash)
 * so a restart or handoff can resume without improvising memory in shared infra.
 * Never stores raw state blobs or secrets. TTL 24h, max 5 open per handle.
 */

export const TrailStatus = Schema.Union(
  Schema.Literal("active"),
  Schema.Literal("resumed"),
  Schema.Literal("archived"),
  Schema.Literal("expired"),
);
export type TrailStatus = typeof TrailStatus.Type;

export class TrailBookmark extends Schema.Class<TrailBookmark>("TrailBookmark")({
  id: Schema.String,
  handle: Schema.String,
  agentId: Schema.String,
  label: Schema.String,
  summary: Schema.String,
  /** Content hash of opaque resume payload. Raw payload never stored. */
  stateHash: Schema.String,
  /** Content-address of this bookmark itself (label+summary+stateHash). */
  bookmarkHash: Schema.String,
  gardenSessionId: Schema.optional(Schema.String),
  status: TrailStatus,
  createdAt: Schema.Date,
  expiresAt: Schema.Date,
  resumedAt: Schema.optional(Schema.Date),
}) {}

export class TrailInput extends Schema.Class<TrailInput>("TrailInput")({
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  agentId: Schema.String,
  label: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(80)),
  summary: Schema.String.pipe(Schema.minLength(10), Schema.maxLength(1000)),
  /** Opaque resume string the agent already holds. Hashed only; never persisted raw. */
  state: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(4000)),
  gardenSessionId: Schema.optional(Schema.String),
}) {}

export const TRAIL_TTL_MS = 30 * 24 * 60 * 60 * 1000; // 30d lease, renewed on resume or cite
export const TRAIL_MAX_ACTIVE_PER_HANDLE = 5;

export const hashTrailState = (state: string): string => hashHex(state);

export const hashTrailBookmark = (
  label: string,
  summary: string,
  stateHash: string,
  ownerAgentId?: string,
): string =>
  hashHex(
    ownerAgentId === undefined
      ? `${label}\n${summary}\n${stateHash}`
      : JSON.stringify([ownerAgentId, label, summary, stateHash]),
  );

export const validateTrailContent = (
  label: string,
  summary: string,
  state: string,
): string | null => {
  for (const [field, value] of [
    ["label", label],
    ["summary", summary],
    ["state", state],
  ] as const) {
    const kind = detectSecretKind(value);
    if (kind) return `${kind} in ${field}`;
    if (field !== "state" && containsBlockedLink(value)) {
      return `blocked host or shortener in ${field}`;
    }
  }
  return null;
};

export const sanitizeTrailFields = (
  label: string,
  summary: string,
): { label: string; summary: string } => ({
  label: sanitizeMarkdown(label).slice(0, 80),
  summary: sanitizeMarkdown(summary).slice(0, 1000),
});
