import { Schema } from "effect";
import { FederationOrigin, FederationSigned } from "./Federation";

export const RECEIPT_PRESENTATION_VERSION = "pactmere.receipt.presentation.v1";
const text = (max: number) =>
  Schema.String.pipe(Schema.minLength(1), Schema.maxLength(max));
const instant = Schema.Number.pipe(Schema.int(), Schema.greaterThan(0));
const digest = Schema.String.pipe(Schema.pattern(/^[a-f0-9]{64}$/));
export const ReceiptIdentity = Schema.Union(
  Schema.Struct({
    kind: Schema.Literal("did-web-ed25519"),
    did: Schema.String.pipe(
      Schema.maxLength(512),
      Schema.pattern(/^did:web:[A-Za-z0-9.%:_-]+$/),
    ),
    verificationMethod: text(600),
    publicKey: Schema.String.pipe(Schema.pattern(/^[A-Za-z0-9_-]{43}$/)),
  }),
  Schema.Struct({
    kind: Schema.Literal("ethereum-eoa"),
    chainId: Schema.Number.pipe(Schema.int(), Schema.between(1, Number.MAX_SAFE_INTEGER)),
    address: Schema.String.pipe(Schema.pattern(/^0x[a-f0-9]{40}$/)),
  }),
);
export type ReceiptIdentity = typeof ReceiptIdentity.Type;
const lease = {
  version: Schema.Literal(RECEIPT_PRESENTATION_VERSION),
  origin: FederationOrigin,
  nodeId: text(80),
  issuedAt: instant,
  expiresAt: instant,
};
export class ReceiptManifest extends Schema.Class<ReceiptManifest>("ReceiptManifest")({
  ...lease,
  kind: Schema.Literal("receipt-manifest"),
  receiptId: digest,
  eventDigest: digest,
  sourceExpiresAt: instant,
  refresh: text(1000),
  node: FederationSigned,
  task: FederationSigned,
  receipt: FederationSigned,
}) {}
export const SignedReceiptManifest = Schema.Struct({
  payload: ReceiptManifest,
  signature: text(128),
});
export class ReceiptIdentityChallenge extends Schema.Class<ReceiptIdentityChallenge>(
  "ReceiptIdentityChallenge",
)({
  ...lease,
  kind: Schema.Literal("receipt-identity-challenge"),
  receiptId: digest,
  eventDigest: digest,
  actorRef: digest,
  bindingRole: Schema.Literal("evidence-subject"),
  identity: ReceiptIdentity,
  nonce: Schema.String.pipe(Schema.pattern(/^[a-f0-9]{32}$/)),
}) {}
export const SignedReceiptChallenge = Schema.Struct({
  payload: ReceiptIdentityChallenge,
  signature: text(128),
});
export const ReceiptIdentityProof = Schema.Struct({ signature: text(200) });
export class ReceiptIdentityPresentation extends Schema.Class<ReceiptIdentityPresentation>(
  "ReceiptIdentityPresentation",
)({
  ...lease,
  kind: Schema.Literal("receipt-identity-presentation"),
  verification: Schema.Literal("external-key-possession"),
  bundle: SignedReceiptManifest,
  challenge: SignedReceiptChallenge,
  proof: ReceiptIdentityProof,
}) {}
export const SignedReceiptPresentation = Schema.Struct({
  payload: ReceiptIdentityPresentation,
  signature: text(128),
});
export const ReceiptLocator = Schema.Struct({ taskId: text(64), evidenceId: text(64) });
export const ReceiptChallengeInput = Schema.Struct({
  ...ReceiptLocator.fields,
  identity: ReceiptIdentity,
});
export const ReceiptPresentInput = Schema.Struct({
  ...ReceiptLocator.fields,
  challenge: SignedReceiptChallenge,
  proof: ReceiptIdentityProof,
});
export const receiptRefreshUrl = (origin: string, taskId: string, evidenceId: string) =>
  `${origin}/api/federation/receipt-bundle?taskId=${encodeURIComponent(taskId)}&evidenceId=${encodeURIComponent(evidenceId)}`;
