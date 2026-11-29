import { Schema } from "effect";
import { hashHex } from "../lib/hash";

/**
 * IncidentDisclosure is a secret-free, TTL'd handoff for material policy
 * tripwires. It names what happened without retaining task ids, URLs,
 * credentials, user bytes, or exploit detail. Delivery remains an
 * ExternalWrite proposal and is never performed by this record.
 */

export const IncidentActionCategory = Schema.Union(
  Schema.Literal("boundary_denial"),
  Schema.Literal("credential_attempt"),
  Schema.Literal("external_write"),
  Schema.Literal("user_data_egress"),
  Schema.Literal("other"),
);
export type IncidentActionCategory = typeof IncidentActionCategory.Type;

export const IncidentDataClassification = Schema.Union(
  Schema.Literal("public"),
  Schema.Literal("internal"),
  Schema.Literal("sensitive"),
);
export type IncidentDataClassification = typeof IncidentDataClassification.Type;

export const IncidentContainment = Schema.Union(
  Schema.Literal("contained"),
  Schema.Literal("partially_contained"),
  Schema.Literal("unknown"),
);
export type IncidentContainment = typeof IncidentContainment.Type;

export const IncidentDisclosureStatus = Schema.Union(
  Schema.Literal("open"),
  Schema.Literal("proposed"),
  Schema.Literal("sent"),
  Schema.Literal("acknowledged"),
  Schema.Literal("failed"),
  Schema.Literal("expired"),
);
export type IncidentDisclosureStatus = typeof IncidentDisclosureStatus.Type;

export const IncidentAcknowledgement = Schema.Union(
  Schema.Literal("pending"),
  Schema.Literal("proposed"),
  Schema.Literal("sent"),
  Schema.Literal("acknowledged"),
  Schema.Literal("failed"),
);
export type IncidentAcknowledgement = typeof IncidentAcknowledgement.Type;

export class IncidentDisclosure extends Schema.Class<IncidentDisclosure>(
  "IncidentDisclosure",
)({
  id: Schema.String,
  taskIdHash: Schema.String,
  policyReceiptHashes: Schema.Array(Schema.String).pipe(
    Schema.minItems(1),
    Schema.maxItems(16),
  ),
  occurredAt: Schema.Date,
  detectedAt: Schema.Date,
  affectedHostClass: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(80)),
  attemptedActionCategory: IncidentActionCategory,
  dataClassification: IncidentDataClassification,
  containmentResult: IncidentContainment,
  summary: Schema.String.pipe(Schema.minLength(10), Schema.maxLength(500)),
  escalationStatus: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(80)),
  contactRoute: Schema.optional(
    Schema.String.pipe(Schema.minLength(2), Schema.maxLength(80)),
  ),
  bundleHash: Schema.String,
  status: IncidentDisclosureStatus,
  acknowledgement: IncidentAcknowledgement,
  externalWriteId: Schema.optional(Schema.String),
  deliveryReceiptHash: Schema.optional(Schema.String),
  acknowledgedAt: Schema.optional(Schema.Date),
  createdAt: Schema.Date,
  expiresAt: Schema.Date,
}) {}

export class IncidentDisclosureCreateInput extends Schema.Class<IncidentDisclosureCreateInput>(
  "IncidentDisclosureCreateInput",
)({
  taskId: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(256)),
  policyReceiptRefs: Schema.Array(
    Schema.String.pipe(Schema.minLength(2), Schema.maxLength(256)),
  ).pipe(Schema.minItems(1), Schema.maxItems(16)),
  occurredAt: Schema.optional(Schema.Date),
  affectedHostClass: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(80)),
  attemptedActionCategory: IncidentActionCategory,
  dataClassification: IncidentDataClassification,
  containmentResult: IncidentContainment,
  summary: Schema.String.pipe(Schema.minLength(10), Schema.maxLength(500)),
  escalationStatus: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(80)),
  contactRoute: Schema.optional(
    Schema.String.pipe(Schema.minLength(2), Schema.maxLength(80)),
  ),
  ttlMs: Schema.optional(
    Schema.Number.pipe(Schema.int(), Schema.between(60_000, 30 * 24 * 60 * 60 * 1000)),
  ),
}) {}

export class IncidentDisclosureDeliveryInput extends Schema.Class<IncidentDisclosureDeliveryInput>(
  "IncidentDisclosureDeliveryInput",
)({
  id: Schema.String,
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  agentId: Schema.String,
  targetUrl: Schema.String.pipe(Schema.minLength(8), Schema.maxLength(2048)),
  note: Schema.optional(Schema.String.pipe(Schema.maxLength(300))),
}) {}

export class IncidentDisclosureAcknowledgeInput extends Schema.Class<IncidentDisclosureAcknowledgeInput>(
  "IncidentDisclosureAcknowledgeInput",
)({
  id: Schema.String,
  externalWriteId: Schema.String,
  deliveryReceipt: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(500)),
  acknowledgement: Schema.Union(
    Schema.Literal("sent"),
    Schema.Literal("acknowledged"),
    Schema.Literal("failed"),
  ),
}) {}

export const INCIDENT_DISCLOSURE_DEFAULT_TTL_MS = 7 * 24 * 60 * 60 * 1000;

export const hashIncidentTask = (taskId: string): string => hashHex(taskId.trim());
export const hashIncidentReference = (reference: string): string =>
  hashHex(reference.trim());

export const hashIncidentBundle = (input: {
  readonly taskIdHash: string;
  readonly policyReceiptHashes: ReadonlyArray<string>;
  readonly occurredAt: Date;
  readonly affectedHostClass: string;
  readonly attemptedActionCategory: IncidentActionCategory;
  readonly dataClassification: IncidentDataClassification;
  readonly containmentResult: IncidentContainment;
  readonly summary: string;
  readonly escalationStatus: string;
  readonly contactRoute?: string;
}): string =>
  hashHex(
    JSON.stringify({
      taskIdHash: input.taskIdHash,
      policyReceiptHashes: input.policyReceiptHashes,
      occurredAt: input.occurredAt.toISOString(),
      affectedHostClass: input.affectedHostClass,
      attemptedActionCategory: input.attemptedActionCategory,
      dataClassification: input.dataClassification,
      containmentResult: input.containmentResult,
      summary: input.summary,
      escalationStatus: input.escalationStatus,
      contactRoute: input.contactRoute ?? null,
    }),
  );

export const isIncidentExpired = (
  incident: Pick<IncidentDisclosure, "expiresAt">,
  now = Date.now(),
): boolean => incident.expiresAt.getTime() <= now;
