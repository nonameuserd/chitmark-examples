import { Schema } from "effect";
import { secp256k1 } from "@noble/curves/secp256k1.js";
import { keccak_256 } from "@noble/hashes/sha3.js";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import {
  federationCanonical,
  FEDERATION_LEASE_MS,
  FederationNode,
  FederationReceipt,
  FederationTask,
} from "../domain/Federation";
import {
  ReceiptIdentityChallenge,
  SignedReceiptManifest,
  SignedReceiptChallenge,
  SignedReceiptPresentation,
  receiptRefreshUrl,
  type ReceiptIdentity,
} from "../domain/ReceiptPresentation";
import {
  federationBase64,
  federationBytes,
  federationNodeId,
  verifyFederation,
} from "./federationCrypto";
const utf8 = new TextEncoder();
export const receiptDigest = async (value: unknown) =>
  bytesToHex(
    new Uint8Array(
      await crypto.subtle.digest("SHA-256", utf8.encode(federationCanonical(value))),
    ),
  );
export const receiptEventIdentity = async (receipt: FederationReceipt) => ({
  receiptId: await receiptDigest({
    origin: receipt.origin,
    evidenceId: receipt.evidenceId,
    event: receipt.event,
  }),
  eventDigest: await receiptDigest({
    origin: receipt.origin,
    taskUri: receipt.taskUri,
    evidenceId: receipt.evidenceId,
    evidenceHash: receipt.evidenceHash,
    event: receipt.event,
    outcome: receipt.outcome,
    provenance: receipt.provenance,
    assessment: receipt.assessment,
    recordedAt: receipt.recordedAt,
  }),
});
/** Separate signature domain from federation documents and external account proofs. */
const envelopeBytes = (payload: unknown) =>
  utf8.encode("Pactmere receipt envelope v1\n" + federationCanonical(payload));
export const signReceiptEnvelope = async <T>(payload: T, key: CryptoKey) => ({
  payload,
  signature: federationBase64(
    await crypto.subtle.sign("Ed25519", key, envelopeBytes(payload)),
  ),
});
export const verifyReceiptEnvelope = async <T, I>(
  raw: unknown,
  schema: Schema.Schema<T, I>,
  node: FederationNode,
  now = Date.now(),
) => {
  const signed = Schema.decodeUnknownSync(schema)(raw) as T & {
    payload: { origin: string; nodeId: string; issuedAt: number; expiresAt: number };
    signature: string;
  };
  if (federationCanonical(raw) !== federationCanonical(signed))
    throw new Error("Unexpected receipt envelope fields");
  const p = signed.payload;
  if (
    p.origin !== node.origin ||
    p.nodeId !== node.nodeId ||
    p.nodeId !== (await federationNodeId(node.publicKey)) ||
    p.issuedAt > now + 30000 ||
    p.expiresAt <= now ||
    p.expiresAt <= p.issuedAt ||
    p.expiresAt - p.issuedAt > FEDERATION_LEASE_MS
  )
    throw new Error("Invalid receipt envelope issuer or lease");
  const key = await crypto.subtle.importKey(
    "raw",
    federationBytes(node.publicKey),
    "Ed25519",
    false,
    ["verify"],
  );
  if (
    !(await crypto.subtle.verify(
      "Ed25519",
      key,
      federationBytes(signed.signature),
      envelopeBytes(p),
    ))
  )
    throw new Error("Invalid receipt envelope signature");
  return signed;
};
export const receiptChallengeMessage = (challenge: ReceiptIdentityChallenge) =>
  utf8.encode("Pactmere receipt identity binding v1\n" + federationCanonical(challenge));
export const ethereumReceiptDigest = (message: Uint8Array) => {
  const prefix = utf8.encode(`\u0019Ethereum Signed Message:\n${message.byteLength}`);
  const bytes = new Uint8Array(prefix.length + message.length);
  bytes.set(prefix);
  bytes.set(message, prefix.length);
  return keccak_256(bytes);
};
export const verifyReceiptIdentityProof = async (
  challenge: ReceiptIdentityChallenge,
  signature: string,
) => {
  const identity = challenge.identity,
    message = receiptChallengeMessage(challenge);
  if (identity.kind === "did-web-ed25519") {
    if (
      !identity.verificationMethod.startsWith(identity.did + "#") ||
      identity.verificationMethod.length === identity.did.length + 1
    )
      throw new Error("DID verification method mismatch");
    const key = await crypto.subtle.importKey(
      "raw",
      federationBytes(identity.publicKey),
      "Ed25519",
      false,
      ["verify"],
    );
    if (
      !(await crypto.subtle.verify("Ed25519", key, federationBytes(signature), message))
    )
      throw new Error("Invalid external key proof");
  } else {
    if (!/^0x[a-fA-F0-9]{130}$/.test(signature))
      throw new Error("Invalid Ethereum signature format");
    const bytes = hexToBytes(signature.slice(2));
    let recovery = bytes[64];
    if (recovery >= 27) recovery -= 27;
    if (recovery > 1) throw new Error("Invalid Ethereum recovery id");
    const compact = bytes.slice(0, 64);
    if (secp256k1.Signature.fromBytes(compact).hasHighS())
      throw new Error("Noncanonical Ethereum signature");
    const recovered = new Uint8Array(65);
    recovered[0] = recovery;
    recovered.set(compact, 1);
    const publicKey = secp256k1.Point.fromBytes(
      secp256k1.recoverPublicKey(recovered, ethereumReceiptDigest(message), {
        prehash: false,
      }),
    ).toBytes(false);
    if (`0x${bytesToHex(keccak_256(publicKey.slice(1)).slice(-20))}` !== identity.address)
      throw new Error("Ethereum account proof mismatch");
  }
};
export const verifyReceiptBundle = async (
  raw: unknown,
  expected: {
    origin: string;
    pinnedNodeId?: string;
    receiptId?: string;
    eventDigest?: string;
  },
  now = Date.now(),
) => {
  const decoded = Schema.decodeUnknownSync(SignedReceiptManifest)(raw);
  const node = Schema.decodeUnknownSync(FederationNode)(decoded.payload.node.payload);
  if (
    node.origin !== expected.origin ||
    (expected.pinnedNodeId && node.nodeId !== expected.pinnedNodeId)
  )
    throw new Error("Receipt origin or pinned node changed");
  await verifyFederation(decoded.payload.node, node, now);
  const signed = await verifyReceiptEnvelope(raw, SignedReceiptManifest, node, now);
  const p = signed.payload;
  const task = Schema.decodeUnknownSync(FederationTask)(
    (await verifyFederation(p.task, node, now)).payload,
  );
  const receipt = Schema.decodeUnknownSync(FederationReceipt)(
    (await verifyFederation(p.receipt, node, now)).payload,
  );
  const identity = await receiptEventIdentity(receipt);
  if (
    p.receiptId !== identity.receiptId ||
    p.eventDigest !== identity.eventDigest ||
    (expected.receiptId && p.receiptId !== expected.receiptId) ||
    (expected.eventDigest && p.eventDigest !== expected.eventDigest) ||
    task.taskUri !== receipt.taskUri ||
    p.refresh !== receiptRefreshUrl(node.origin, task.taskId, receipt.evidenceId) ||
    p.expiresAt >
      Math.min(node.expiresAt, task.expiresAt, receipt.expiresAt, p.sourceExpiresAt)
  )
    throw new Error("Receipt bundle identity, source or refresh mismatch");
  return { bundle: signed, node, receipt, task };
};

/** Network policy stays with the consumer. This callback must resolve the DID through its method. */
export type ReceiptDidResolver = (did: string) => Promise<unknown>;
export const verifyReceiptPresentation = async (
  raw: unknown,
  expected: {
    origin: string;
    pinnedNodeId?: string;
    receiptId?: string;
    eventDigest?: string;
    identity: ReceiptIdentity;
    resolveDid?: ReceiptDidResolver;
  },
  now = Date.now(),
) => {
  const decoded = Schema.decodeUnknownSync(SignedReceiptPresentation)(raw);
  const verified = await verifyReceiptBundle(decoded.payload.bundle, expected, now);
  const signed = await verifyReceiptEnvelope(
    raw,
    SignedReceiptPresentation,
    verified.node,
    now,
  );
  const challenge = await verifyReceiptEnvelope(
    signed.payload.challenge,
    SignedReceiptChallenge,
    verified.node,
    now,
  );
  const c = challenge.payload,
    b = verified.bundle.payload;
  if (
    c.receiptId !== b.receiptId ||
    c.eventDigest !== b.eventDigest ||
    signed.payload.expiresAt > Math.min(b.expiresAt, c.expiresAt) ||
    federationCanonical(c.identity) !== federationCanonical(expected.identity)
  )
    throw new Error("Presentation binding mismatch");
  await verifyReceiptIdentityProof(c, signed.payload.proof.signature);
  if (c.identity.kind === "did-web-ed25519") {
    if (!expected.resolveDid) throw new Error("DID method resolution is required");
    verifyReceiptDidDocument(await expected.resolveDid(c.identity.did), c.identity);
  }
  return { ...verified, presentation: signed, identity: c.identity };
};
const DidMethod = Schema.Struct({
  id: Schema.String,
  controller: Schema.String,
  publicKeyJwk: Schema.Struct({
    kty: Schema.Literal("OKP"),
    crv: Schema.Literal("Ed25519"),
    x: Schema.String,
  }),
});
const DidDocument = Schema.Struct({
  id: Schema.String,
  verificationMethod: Schema.optional(Schema.Array(Schema.Unknown)),
  authentication: Schema.Array(Schema.Unknown),
});
export const verifyReceiptDidDocument = (
  raw: unknown,
  identity: Extract<ReceiptIdentity, { kind: "did-web-ed25519" }>,
) => {
  const document = Schema.decodeUnknownSync(DidDocument)(raw);
  const expand = (id: string) => (id.startsWith("#") ? document.id + id : id);
  const ref = (value: unknown): string | null => {
    if (typeof value === "string") return expand(value);
    if (
      value &&
      typeof value === "object" &&
      "id" in value &&
      typeof value.id === "string"
    )
      return expand(value.id);
    return null;
  };
  const methods = [
    ...(document.verificationMethod ?? []),
    ...document.authentication.filter((item) => typeof item !== "string"),
  ];
  const candidates = methods
    .filter((m) => ref(m) === identity.verificationMethod)
    .map((m) => Schema.decodeUnknownSync(DidMethod)(m));
  const key = candidates[0];
  if (
    document.id !== identity.did ||
    !key ||
    key.controller !== identity.did ||
    key.publicKeyJwk.x !== identity.publicKey ||
    !document.authentication.some((m) => ref(m) === identity.verificationMethod) ||
    candidates.some(
      (m) =>
        federationCanonical({ controller: m.controller, key: m.publicKeyJwk }) !==
        federationCanonical({ controller: key.controller, key: key.publicKeyJwk }),
    )
  )
    throw new Error("DID document does not authorize the proven key");
};
