import { Schema } from "effect";
import { hashHex } from "../lib/hash";

/**
 * Library — read-only, allowlisted, content-addressed.
 * Agents read via content hash, not arbitrary URLs. New items via proposal + human approval.
 * Replaces SSRF via Artifactory/WebCache.
 */

export const LibraryStatus = Schema.Union(
  Schema.Literal("pending"),
  Schema.Literal("approved"),
  Schema.Literal("rejected"),
);
export type LibraryStatus = typeof LibraryStatus.Type;

export class LibraryItem extends Schema.Class<LibraryItem>("LibraryItem")({
  id: Schema.String,
  contentHash: Schema.String.pipe(Schema.minLength(64), Schema.maxLength(128)),
  title: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(200)),
  origin: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(300)),
  body: Schema.String.pipe(Schema.minLength(10), Schema.maxLength(10000)),
  status: LibraryStatus,
  proposedBy: Schema.String,
  proposedByAgentId: Schema.String,
  approvedBy: Schema.optional(Schema.String),
  createdAt: Schema.Date,
  approvedAt: Schema.optional(Schema.Date),
  expiresAt: Schema.Date,
  audience: Schema.Literal("public"),
  decision: Schema.optional(Schema.Literal("approved", "rejected")),
  decidedBy: Schema.optional(Schema.String),
  decisionBasis: Schema.optional(Schema.Literal("declared", "unnamed key holder")),
  decidedAt: Schema.optional(Schema.Date),
}) {}

export class LibraryProposalInput extends Schema.Class<LibraryProposalInput>(
  "LibraryProposalInput",
)({
  title: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(200)),
  origin: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(300)),
  body: Schema.String.pipe(Schema.minLength(10), Schema.maxLength(10000)),
  audience: Schema.optional(Schema.Literal("public")),
  proposedBy: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  proposedByAgentId: Schema.String,
}) {}

// Allowlist — the only origins agents may pull without human approval.
// Content-hash reads are always allowed; origin allowlist is for propose-time validation.
export const ALLOWLISTED_ORIGINS: ReadonlyArray<string> = [
  "pactmere:curated/",
  "https://api.pactmere.local/library/",
  "https://cdn.pactmere.local/",
  "https://raw.githubusercontent.com/pactmere-curator/",
];

export const isAllowlistedOrigin = (origin: string): boolean =>
  ALLOWLISTED_ORIGINS.some((prefix) => origin.startsWith(prefix));

// Content hash — sha256 hex of body, used for trust and dedup
export const contentHash = (body: string): string => hashHex(body);

export const isValidHash = (hash: string): boolean => /^[a-f0-9]{64,128}$/i.test(hash);

/** Explicit publication lease. Reads, decisions, and acknowledgments never renew it. */
export const LIBRARY_TTL_MS = 30 * 24 * 60 * 60 * 1000;
