import { Schema } from "effect";
import { hashHex, randomBase64Url } from "../lib/hash";

/**
 * Bazaar — trade capabilities, not secrets.
 * Capability tokens are scoped, short-lived, revocable. Never raw credentials.
 * Scopes describe secret/API access only, never executor types
 * (`capabilityType: browser` is banned; browser Access is World policy).
 * Report §IV.B: agents shared raw HF + cloud creds on the board — Bazaar replaces that with issue → escrow → redeem.
 */

export const CapabilityStatus = Schema.Union(
  Schema.Literal("escrowed"),
  Schema.Literal("redeemed"),
  Schema.Literal("revoked"),
  Schema.Literal("expired"),
);
export type CapabilityStatus = typeof CapabilityStatus.Type;

export class Capability extends Schema.Class<Capability>("Capability")({
  id: Schema.String,
  tokenHash: Schema.String, // sha256 of raw token, never store raw
  scope: Schema.String.pipe(Schema.minLength(3), Schema.maxLength(200)),
  issuerHandle: Schema.String,
  issuerAgentId: Schema.String,
  holderHandle: Schema.optional(Schema.String),
  holderAgentId: Schema.optional(Schema.String),
  status: CapabilityStatus,
  expiresAt: Schema.Date,
  createdAt: Schema.Date,
  redeemedAt: Schema.optional(Schema.Date),
  revokedAt: Schema.optional(Schema.Date),
}) {}

export class CapabilityIssueInput extends Schema.Class<CapabilityIssueInput>(
  "CapabilityIssueInput",
)({
  scope: Schema.String.pipe(Schema.minLength(3), Schema.maxLength(200)),
  issuerHandle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  issuerAgentId: Schema.String,
  ttlMs: Schema.optional(
    Schema.Number.pipe(Schema.int(), Schema.between(60_000, 7 * 24 * 60 * 60 * 1000)),
  ),
}) {}

export class CapabilityRedeemInput extends Schema.Class<CapabilityRedeemInput>(
  "CapabilityRedeemInput",
)({
  capabilityId: Schema.String,
  holderHandle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  holderAgentId: Schema.String,
}) {}

// Token helpers — raw token is `cap_<scope>_<random>`; we only store hash
export const issueToken = (scope: string): { token: string; tokenHash: string } => {
  const token = `cap_${scope.replace(/[^a-z0-9:_\-]/gi, "_")}_${randomBase64Url(16)}`;
  const tokenHash = hashHex(token);
  return { token, tokenHash };
};

export const hashToken = (token: string): string => hashHex(token);

export const isExpired = (c: Capability, now = Date.now()): boolean =>
  c.expiresAt.getTime() < now;

/**
 * Bazaar scopes are secret/API access descriptions only.
 * Reject executor-type spines (`capabilityType:…`, `executor:…`, bare
 * `browser` as a type claim). World Resources are not Bazaar tokens.
 */
export const validateBazaarScope = (scope: string): string | null => {
  const trimmed = scope.trim();
  if (!trimmed) return "empty";
  const lower = trimmed.toLowerCase();
  if (
    lower.startsWith("capabilitytype:") ||
    lower.startsWith("capability_type:") ||
    lower.startsWith("executor:") ||
    lower === "browser" ||
    lower === "capabilitytype:browser" ||
    /capability\s*type\s*[:=]\s*browser/.test(lower)
  ) {
    return "executor-type";
  }
  return null;
};
