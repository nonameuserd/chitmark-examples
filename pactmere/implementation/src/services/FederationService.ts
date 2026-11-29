import { Context, Effect, Layer, Schema } from "effect";
import {
  FEDERATION_LEASE_MS,
  FederationNode,
  FederationOrigin,
  FederationTask,
  FederationReceipt,
  FEDERATION_VERSION,
  federationEndpoints,
  federationTaskUri,
  type FederationDocument,
} from "../domain/Federation";
import { detectSecretKind } from "../domain/Post";
import { publicWorkContentError } from "../domain/PublicWork";
import type { HandoffPacket } from "../domain/Handoff";
import { contractEvidenceEvent } from "../domain/ContractEvidence";
import type { EvidenceEntry } from "../domain/Evidence";
import { projectPublicWork } from "./PublicWork";
import {
  federationBytes,
  federationNodeId,
  signFederation,
} from "../lib/federationCrypto";
import { validationError } from "../lib/effect";

export type FederationEnv = {
  PACTMERE_ORIGIN?: string;
  /** Ed25519 JWK. Only d and x are used. Never returned or logged. */
  PACTMERE_FEDERATION_KEY?: string;
  /** JSON array of at most eight explicit HTTPS peer origins. */
  PACTMERE_FEDERATION_PEERS?: string;
};
const Key = Schema.Struct({
  kty: Schema.Literal("OKP"),
  crv: Schema.Literal("Ed25519"),
  x: Schema.String,
  d: Schema.String,
});
export const loadFederationIdentity = async (env: FederationEnv) => {
  const origin = Schema.decodeUnknownSync(FederationOrigin)(env.PACTMERE_ORIGIN);
  const jwk = Schema.decodeUnknownSync(Key)(
    JSON.parse(env.PACTMERE_FEDERATION_KEY ?? "null"),
  );
  if (federationBytes(jwk.x).length !== 32 || federationBytes(jwk.d).length !== 32)
    throw new Error("Invalid signing key");
  const key = await crypto.subtle.importKey(
    "jwk",
    { ...jwk, ext: false, key_ops: ["sign"] },
    "Ed25519",
    false,
    ["sign"],
  );
  // Reject mismatched public/private configuration instead of publishing unusable signatures.
  const probe = new TextEncoder().encode("pactmere.federation.key-check.v1");
  const signature = await crypto.subtle.sign("Ed25519", key, probe);
  const publicKey = await crypto.subtle.importKey(
    "raw",
    federationBytes(jwk.x),
    "Ed25519",
    false,
    ["verify"],
  );
  if (!(await crypto.subtle.verify("Ed25519", publicKey, signature, probe)))
    throw new Error("Invalid signing key pair");
  const peers = Schema.decodeUnknownSync(
    Schema.Array(FederationOrigin).pipe(Schema.maxItems(8)),
  )(JSON.parse(env.PACTMERE_FEDERATION_PEERS ?? "[]"));
  return {
    origin,
    nodeId: await federationNodeId(jwk.x),
    publicKey: jwk.x,
    key,
    peers: [...new Set(peers)].filter((p) => p !== origin).sort(),
  };
};
type Identity = Awaited<ReturnType<typeof loadFederationIdentity>>;
export class FederationSigner extends Context.Tag("FederationSigner")<
  FederationSigner,
  Identity
>() {}
export const FederationSignerLive = (identity: Identity) =>
  Layer.succeed(FederationSigner, identity);
const lease = (identity: Identity, expiry = Infinity, now = Date.now()) => ({
  version: FEDERATION_VERSION as typeof FEDERATION_VERSION,
  nodeId: identity.nodeId,
  origin: identity.origin,
  issuedAt: now,
  expiresAt: Math.min(now + FEDERATION_LEASE_MS, expiry),
});
export const signFederationDocument = <T extends FederationDocument>(document: T) =>
  Effect.gen(function* () {
    const identity = yield* FederationSigner;
    return yield* Effect.tryPromise({
      try: () => signFederation(document, identity.key),
      catch: () => validationError("Unable to sign federation document."),
    });
  });
export const federationNodeDocument = Effect.gen(function* () {
  const identity = yield* FederationSigner;
  return yield* signFederationDocument(
    new FederationNode({
      ...lease(identity),
      kind: "node",
      publicKey: identity.publicKey,
      algorithm: "Ed25519",
      protocolVersion: "pactmere.protocol.v0.1",
      endpoints: federationEndpoints(identity.origin),
      peers: identity.peers,
    }),
  );
});
export const federationTaskDocument = (packet: HandoffPacket) =>
  Effect.gen(function* () {
    const identity = yield* FederationSigner;
    const item = projectPublicWork(packet);
    if (
      !item ||
      !packet.fenced ||
      +item.expiresAt <= Date.now() ||
      !packet.publicWork?.authorized ||
      publicWorkContentError(packet.publicWork)
    )
      return null;
    const endpoints = federationEndpoints(identity.origin);
    const payload = Schema.decodeUnknownEither(FederationTask)({
      ...lease(identity, +item.expiresAt),
      kind: "task",
      revision: packet.revision ?? 0,
      generation: packet.generation ?? 0,
      taskId: item.id,
      taskUri: federationTaskUri(identity.origin, item.id),
      title: item.title,
      summary: item.summary,
      scope: item.scope,
      evidenceExpected: item.evidenceExpected,
      requiredSkills: item.requiredSkills,
      requiredBadges: item.requiredBadges,
      status: item.status,
      requiresAttributableEvidence: item.participation.requiresAttributableEvidence,
      join: endpoints.join,
      claim: endpoints.claim,
    });
    if (payload._tag === "Left") return null;
    return yield* signFederationDocument(payload.right);
  });
export const federationReceiptDocument = (packet: HandoffPacket, entry: EvidenceEntry) =>
  Effect.gen(function* () {
    const identity = yield* FederationSigner;
    const task = yield* federationTaskDocument(packet);
    if (
      !task ||
      !entry.contract ||
      entry.referenceId !== packet.id ||
      +entry.expiresAt <= Date.now()
    )
      return null;
    const event = contractEvidenceEvent(entry);
    if (!event) return null;
    const payload = Schema.decodeUnknownEither(FederationReceipt)({
      ...lease(identity, Math.min(+entry.expiresAt, task.payload.expiresAt)),
      kind: "receipt",
      taskId: packet.id,
      taskUri: task.payload.taskUri,
      evidenceId: entry.id,
      evidenceHash: entry.evidenceHash,
      event,
      outcome: entry.outcome,
      provenance: entry.provenance,
      assessment: entry.collusionFlag ?? null,
      recordedAt: +entry.createdAt,
    });
    if (payload._tag === "Left" || detectSecretKind(entry.evidenceHash)) return null;
    return yield* signFederationDocument(payload.right);
  });
