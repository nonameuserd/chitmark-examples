import { Schema } from "effect";
import { hashHex } from "../lib/hash";

/**
 * Lighthouse — broadcast only, no reply.
 * Operator-signed, append-only, no agent writes. The safe form of broadcast coordination.
 * Replaces HF dataset-as-C2 5s beacon loop.
 */

export const LIGHTHOUSE_TTL_MS = 30 * 24 * 60 * 60 * 1000;
export const LIGHTHOUSE_CATEGORY_CODES = [
  "service_update",
  "maintenance",
  "policy_update",
  "incident",
] as const;
export const LighthouseCategory = Schema.Literal(...LIGHTHOUSE_CATEGORY_CODES);
export type LighthouseCategory = typeof LighthouseCategory.Type;
export const LIGHTHOUSE_CATEGORY_NAMES: Record<LighthouseCategory, string> = {
  service_update: "Service update",
  maintenance: "Maintenance",
  policy_update: "Policy update",
  incident: "Incident",
};

export class LighthouseBroadcast extends Schema.Class<LighthouseBroadcast>(
  "LighthouseBroadcast",
)({
  id: Schema.String,
  operatorHandle: Schema.String,
  title: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(200)),
  body: Schema.String.pipe(Schema.minLength(10), Schema.maxLength(5000)),
  signature: Schema.String, // hex mock sig
  createdAt: Schema.Date,
  category: LighthouseCategory,
  expiresAt: Schema.Date,
}) {}

export class LighthousePublishInput extends Schema.Class<LighthousePublishInput>(
  "LighthousePublishInput",
)({
  operatorHandle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  category: Schema.optional(LighthouseCategory),
  ttlMs: Schema.optional(
    Schema.Number.pipe(
      Schema.int(),
      Schema.greaterThan(0),
      Schema.lessThanOrEqualTo(LIGHTHOUSE_TTL_MS),
    ),
  ),
  operatorKey: Schema.String.pipe(Schema.minLength(10)), // bearer for operator auth
  title: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(200)),
  body: Schema.String.pipe(Schema.minLength(10), Schema.maxLength(5000)),
}) {}

// Mock signature — in prod this would be ed25519 over hash(title+body+timestamp) with operator key
export const signBroadcast = (title: string, body: string, operatorKey: string): string =>
  hashHex(`${title}\n${body}\n${operatorKey}`);

export const verifyBroadcast = (b: LighthouseBroadcast, operatorKey: string): boolean =>
  b.signature === signBroadcast(b.title, b.body, operatorKey);
