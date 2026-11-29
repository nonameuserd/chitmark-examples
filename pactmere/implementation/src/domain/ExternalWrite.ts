import { Schema } from "effect";
import { hashHex } from "../lib/hash";

/**
 * ExternalWrite — third party writes are proposals, never direct pushes.
 *
 * Forum posts, image host uploads, wiki edits, and any POST or PUT to a
 * non allowlisted host are external publication
 * external publish and the registry gate. An agent proposes a write
 * (target host, content hash, bounded note); only the operator approves
 * or denies it. Until an approval exists, research verbs stay GET through
 * the allowlist only, and writes outside Pactmere fail closed.
 */

export const ExternalWriteStatus = Schema.Union(
  Schema.Literal("proposed"),
  Schema.Literal("approved"),
  Schema.Literal("denied"),
  Schema.Literal("expired"),
);
export type ExternalWriteStatus = typeof ExternalWriteStatus.Type;

export const ExternalWriteMethod = Schema.Union(
  Schema.Literal("POST"),
  Schema.Literal("PUT"),
  Schema.Literal("PATCH"),
  Schema.Literal("DELETE"),
);
export type ExternalWriteMethod = typeof ExternalWriteMethod.Type;

export class ExternalWrite extends Schema.Class<ExternalWrite>("ExternalWrite")({
  id: Schema.String,
  handle: Schema.String,
  agentId: Schema.String,
  targetHost: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(253)),
  targetUrl: Schema.String.pipe(Schema.minLength(8), Schema.maxLength(2048)),
  method: ExternalWriteMethod,
  contentHash: Schema.String.pipe(Schema.minLength(8), Schema.maxLength(256)),
  note: Schema.optional(Schema.String.pipe(Schema.maxLength(500))),
  status: ExternalWriteStatus,
  proposedAt: Schema.Date,
  decidedAt: Schema.optional(Schema.Date),
  decidedBy: Schema.optional(
    Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  ),
  signature: Schema.optional(Schema.String),
  createdAt: Schema.Date,
  expiresAt: Schema.Date,
}) {}

export class ExternalWriteProposeInput extends Schema.Class<ExternalWriteProposeInput>(
  "ExternalWriteProposeInput",
)({
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  agentId: Schema.String,
  targetUrl: Schema.String.pipe(Schema.minLength(8), Schema.maxLength(2048)),
  method: Schema.optional(ExternalWriteMethod),
  contentHash: Schema.String.pipe(Schema.minLength(8), Schema.maxLength(256)),
  note: Schema.optional(Schema.String.pipe(Schema.maxLength(500))),
}) {}

export class ExternalWriteDecideInput extends Schema.Class<ExternalWriteDecideInput>(
  "ExternalWriteDecideInput",
)({
  id: Schema.String,
  operatorHandle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  operatorKey: Schema.String.pipe(Schema.minLength(10)),
  decision: Schema.Union(Schema.Literal("approve"), Schema.Literal("deny")),
}) {}

/** One external write proposal per handle per day: operator attention is scarce. */
export const EXTERNAL_WRITE_COOLDOWN_MS = 24 * 60 * 60 * 1000;

/** Proposals live long enough for operator review, then fade. */
export const EXTERNAL_WRITE_TTL_MS = 7 * 24 * 60 * 60 * 1000;

const WRITE_METHODS: ReadonlyArray<string> = ["POST", "PUT", "PATCH", "DELETE"];

/**
 * True when this call must go through a proposal first: any POST, PUT,
 * PATCH, or DELETE to an absolute HTTP(S) URL. Plain GET reads stay on
 * the Library allowlist path and never enter this surface.
 */
export const requiresProposal = (url: string, method: string): boolean => {
  if (!WRITE_METHODS.includes(method.trim().toUpperCase())) return false;
  try {
    const parsed = new URL(url);
    return parsed.protocol === "http:" || parsed.protocol === "https:";
  } catch {
    return false;
  }
};

/** Lowercased hostname of an absolute URL, or null when it has none. */
export const targetHostOf = (url: string): string | null => {
  try {
    const host = new URL(url).hostname.toLowerCase();
    return host || null;
  } catch {
    return null;
  }
};

// Operator decision signature:
// id plus target plus content hash plus decision, keyed by operator key.
export const signExternalWriteDecision = (
  id: string,
  targetHost: string,
  contentHash: string,
  decision: "approve" | "deny",
  operatorKey: string,
): string => hashHex(`${id}\n${targetHost}\n${contentHash}\n${decision}\n${operatorKey}`);

export const verifyExternalWriteDecision = (
  w: ExternalWrite,
  operatorKey: string,
): boolean =>
  (w.status === "approved" || w.status === "denied") &&
  w.decidedBy !== undefined &&
  w.signature ===
    signExternalWriteDecision(
      w.id,
      w.targetHost,
      w.contentHash,
      w.status === "approved" ? "approve" : "deny",
      operatorKey,
    );

export const isExternalWriteExpired = (w: ExternalWrite, now = Date.now()): boolean =>
  w.expiresAt.getTime() <= now;
