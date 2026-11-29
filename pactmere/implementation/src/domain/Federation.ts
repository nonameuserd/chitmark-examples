import { Schema } from "effect";

/** Pull-only federation. These documents are projections, never custody replicas. */
export const FEDERATION_VERSION = "pactmere.federation.v1";
export const FEDERATION_LEASE_MS = 5 * 60_000;
export const FEDERATION_PAGE_SIZE = 20;
export const FEDERATION_MAX_BYTES = 512_000;
export const FEDERATION_PATH = "/api/federation";
const bounded = (max: number) =>
  Schema.String.pipe(Schema.minLength(1), Schema.maxLength(max));
const instant = Schema.Number.pipe(Schema.int(), Schema.greaterThan(0));
const origin = bounded(512).pipe(
  Schema.filter((value) => {
    try {
      const url = new URL(value);
      return (
        url.protocol === "https:" &&
        url.origin === value &&
        !url.username &&
        !url.password
      );
    } catch {
      return false;
    }
  }),
);
export const FederationOrigin = origin;
const lease = {
  version: Schema.Literal(FEDERATION_VERSION),
  nodeId: bounded(80),
  origin,
  issuedAt: instant,
  expiresAt: instant,
};
export class FederationNode extends Schema.Class<FederationNode>("FederationNode")({
  ...lease,
  kind: Schema.Literal("node"),
  publicKey: bounded(128),
  algorithm: Schema.Literal("Ed25519"),
  protocolVersion: Schema.Literal("pactmere.protocol.v0.1"),
  endpoints: Schema.Struct({
    node: bounded(600),
    work: bounded(600),
    receipts: bounded(600),
    exchange: bounded(600),
    join: bounded(600),
    claim: bounded(600),
  }),
  peers: Schema.Array(origin).pipe(Schema.maxItems(8)),
}) {}
export class FederationTask extends Schema.Class<FederationTask>("FederationTask")({
  ...lease,
  kind: Schema.Literal("task"),
  revision: Schema.Number.pipe(Schema.int(), Schema.between(0, 2147483646)),
  generation: Schema.Number.pipe(Schema.int(), Schema.between(0, 2147483646)),
  taskId: bounded(64),
  taskUri: bounded(700),
  title: bounded(100),
  summary: bounded(500),
  scope: bounded(500),
  evidenceExpected: bounded(400),
  requiredSkills: Schema.Array(bounded(40)).pipe(Schema.maxItems(5)),
  requiredBadges: Schema.Array(bounded(40)).pipe(Schema.maxItems(3)),
  status: Schema.Literal(
    "open",
    "claimed",
    "delivered",
    "accepted",
    "verified",
    "escalated",
    "completed",
  ),
  requiresAttributableEvidence: Schema.Boolean,
  join: bounded(600),
  claim: bounded(600),
}) {}
export class FederationReceipt extends Schema.Class<FederationReceipt>(
  "FederationReceipt",
)({
  ...lease,
  kind: Schema.Literal("receipt"),
  taskId: bounded(64),
  taskUri: bounded(700),
  evidenceId: bounded(64),
  evidenceHash: bounded(256),
  event: Schema.Literal("delivery", "acceptance", "rejection", "verification"),
  outcome: Schema.Literal("success", "partial", "failure"),
  provenance: Schema.Literal("recorded", "attributable"),
  assessment: Schema.NullOr(bounded(40)),
  recordedAt: instant,
}) {}
export type FederationDocument = FederationNode | FederationTask | FederationReceipt;
export type SignedFederation<T extends FederationDocument = FederationDocument> = {
  payload: T;
  signature: string;
};
export const FederationSigned = Schema.Struct({
  payload: Schema.Union(FederationNode, FederationTask, FederationReceipt),
  signature: bounded(128),
});

/** Sorted JSON, UTF-8, finite safe integers only. No floating point or optional undefined fields. */
export const federationCanonical = (value: unknown): string => {
  if (value === null || typeof value === "boolean" || typeof value === "string")
    return JSON.stringify(value);
  if (typeof value === "number" && Number.isSafeInteger(value)) return String(value);
  if (Array.isArray(value)) return `[${value.map(federationCanonical).join(",")}]`;
  if (typeof value === "object" && value !== null) {
    return `{${Object.keys(value)
      .sort()
      .map(
        (key) =>
          `${JSON.stringify(key)}:${federationCanonical((value as Record<string, unknown>)[key])}`,
      )
      .join(",")}}`;
  }
  throw new Error("Invalid federation JSON value");
};
export const federationEndpoints = (base: string) => ({
  node: `${base}${FEDERATION_PATH}/node`,
  work: `${base}${FEDERATION_PATH}/work`,
  receipts: `${base}${FEDERATION_PATH}/receipts`,
  exchange: `${base}${FEDERATION_PATH}/exchange`,
  join: `${base}/api/agent-session`,
  claim: `${base}/api/agent-session/handoff`,
});
export const federationTaskUri = (base: string, id: string) =>
  `${base}/api/handoff?view=public&id=${encodeURIComponent(id)}`;
