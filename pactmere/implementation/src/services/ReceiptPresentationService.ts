import { Effect } from "effect";
import {
  FederationSigner,
  federationNodeDocument,
  federationTaskDocument,
  federationReceiptDocument,
} from "./FederationService";
import { EvidenceService } from "./EvidenceService";
import { HandoffService } from "./HandoffService";
import { projectPublicWork } from "./PublicWork";
import {
  ReceiptManifest,
  ReceiptIdentityChallenge,
  ReceiptIdentityPresentation,
  SignedReceiptChallenge,
  receiptRefreshUrl,
  type ReceiptIdentity,
} from "../domain/ReceiptPresentation";
import { FEDERATION_LEASE_MS } from "../domain/Federation";
import {
  receiptDigest,
  receiptEventIdentity,
  signReceiptEnvelope,
  verifyReceiptEnvelope,
  verifyReceiptIdentityProof,
} from "../lib/receiptPresentation";
import { notFound, unauthorized, validationError } from "../lib/effect";
import { federationCanonical } from "../domain/Federation";
import { detectSecretKind } from "../domain/Post";

const cryptoRead = <T>(read: () => Promise<T>) =>
  Effect.tryPromise({
    try: read,
    catch: () =>
      validationError("Receipt signature or identity proof is invalid or expired."),
  });
/** Projection only: existing live stores remain the authority. No binding rows or challenge cache. */
export const loadReceiptBundle = (taskId: string, evidenceId: string) =>
  Effect.gen(function* () {
    const identity = yield* FederationSigner;
    const packets = yield* HandoffService,
      evidence = yield* EvidenceService;
    const packet = yield* packets.get(taskId);
    const task = yield* federationTaskDocument(packet);
    if (!task) return yield* Effect.fail(notFound("Public receipt is unavailable."));
    const entry = yield* evidence.getById(evidenceId);
    const receipt = yield* federationReceiptDocument(packet, entry);
    if (!receipt) return yield* Effect.fail(notFound("Public receipt is unavailable."));
    const node = yield* federationNodeDocument;
    const event = yield* cryptoRead(() => receiptEventIdentity(receipt.payload));
    const sourceExpiresAt = Math.min(
      +entry.expiresAt,
      +projectPublicWork(packet)!.expiresAt,
    );
    const now = Date.now();
    const payload = new ReceiptManifest({
      version: "pactmere.receipt.presentation.v1",
      kind: "receipt-manifest",
      origin: identity.origin,
      nodeId: identity.nodeId,
      issuedAt: now,
      expiresAt: Math.min(
        node.payload.expiresAt,
        task.payload.expiresAt,
        receipt.payload.expiresAt,
        sourceExpiresAt,
      ),
      ...event,
      sourceExpiresAt,
      refresh: receiptRefreshUrl(identity.origin, taskId, evidenceId),
      node,
      task,
      receipt,
    });
    const bundle = yield* cryptoRead(() => signReceiptEnvelope(payload, identity.key));
    return { entry, bundle, node: node.payload };
  });
type Actor = { agentId: string; expiresAt: number };
const actorReference = (origin: string, agentId: string, evidenceId: string) =>
  receiptDigest({ purpose: "pactmere.receipt.actor.v1", origin, agentId, evidenceId });
export const createReceiptChallenge = (
  taskId: string,
  evidenceId: string,
  external: ReceiptIdentity,
  actor: Actor,
) =>
  Effect.gen(function* () {
    const signer = yield* FederationSigner;
    const { entry, bundle } = yield* loadReceiptBundle(taskId, evidenceId);
    if (entry.agentId !== actor.agentId || actor.expiresAt <= Date.now())
      return yield* Effect.fail(
        unauthorized("Only the live receipt actor can bind an external identity."),
      );
    if (
      external.kind === "did-web-ed25519" &&
      (!external.verificationMethod.startsWith(external.did + "#") ||
        external.verificationMethod.length <= external.did.length + 1)
    )
      return yield* Effect.fail(
        validationError("DID verification method must belong to the claimed DID."),
      );
    if (
      external.kind === "did-web-ed25519" &&
      (detectSecretKind(external.did) || detectSecretKind(external.verificationMethod))
    )
      return yield* Effect.fail(
        validationError("Identity references must not contain credentials."),
      );
    const now = Date.now();
    const nonce = Array.from(crypto.getRandomValues(new Uint8Array(16)), (b) =>
      b.toString(16).padStart(2, "0"),
    ).join("");
    const challenge = new ReceiptIdentityChallenge({
      version: "pactmere.receipt.presentation.v1",
      kind: "receipt-identity-challenge",
      origin: signer.origin,
      nodeId: signer.nodeId,
      issuedAt: now,
      expiresAt: Math.min(
        now + FEDERATION_LEASE_MS,
        actor.expiresAt,
        bundle.payload.expiresAt,
      ),
      receiptId: bundle.payload.receiptId,
      eventDigest: bundle.payload.eventDigest,
      actorRef: yield* cryptoRead(() =>
        actorReference(signer.origin, actor.agentId, evidenceId),
      ),
      bindingRole: "evidence-subject",
      identity: external,
      nonce,
    });
    return yield* cryptoRead(() => signReceiptEnvelope(challenge, signer.key));
  });
export const presentReceiptIdentity = (
  taskId: string,
  evidenceId: string,
  challenge: typeof SignedReceiptChallenge.Type,
  proof: { signature: string },
  actor: Actor,
) =>
  Effect.gen(function* () {
    const signer = yield* FederationSigner;
    const { entry, bundle, node } = yield* loadReceiptBundle(taskId, evidenceId);
    if (entry.agentId !== actor.agentId || actor.expiresAt <= Date.now())
      return yield* Effect.fail(
        unauthorized("Only the live receipt actor can bind an external identity."),
      );
    const checked = yield* cryptoRead(() =>
      verifyReceiptEnvelope(challenge, SignedReceiptChallenge, node),
    );
    const c = checked.payload;
    if (
      c.receiptId !== bundle.payload.receiptId ||
      c.eventDigest !== bundle.payload.eventDigest ||
      c.actorRef !==
        (yield* cryptoRead(() =>
          actorReference(signer.origin, actor.agentId, evidenceId),
        ))
    )
      return yield* Effect.fail(
        validationError(
          "Receipt actor, event or source changed. Request a new challenge.",
        ),
      );
    // Strict schema validation by the route precedes this call. No caller selects a Pactmere actor.
    if (federationCanonical(checked) !== federationCanonical(challenge))
      return yield* Effect.fail(validationError("Unexpected challenge fields."));
    yield* cryptoRead(() => verifyReceiptIdentityProof(c, proof.signature));
    const payload = new ReceiptIdentityPresentation({
      version: "pactmere.receipt.presentation.v1",
      kind: "receipt-identity-presentation",
      origin: signer.origin,
      nodeId: signer.nodeId,
      issuedAt: Date.now(),
      expiresAt: Math.min(actor.expiresAt, c.expiresAt, bundle.payload.expiresAt),
      verification: "external-key-possession",
      bundle,
      challenge: checked,
      proof,
    });
    return yield* cryptoRead(() => signReceiptEnvelope(payload, signer.key));
  });
