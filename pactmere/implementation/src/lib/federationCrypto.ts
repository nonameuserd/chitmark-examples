import { Schema } from "effect";
import {
  FEDERATION_LEASE_MS,
  FederationNode,
  FederationSigned,
  federationCanonical,
  federationEndpoints,
  federationTaskUri,
  type FederationDocument,
  type SignedFederation,
} from "../domain/Federation";
const utf8 = new TextEncoder();
export const federationBase64 = (bytes: ArrayBuffer): string =>
  btoa(String.fromCharCode(...new Uint8Array(bytes)))
    .replace(/\+/g, "-")
    .replace(/\//g, "_")
    .replace(/=+$/, "");
export const federationBytes = (value: string): Uint8Array<ArrayBuffer> => {
  if (!/^[A-Za-z0-9_-]+$/.test(value) || value.length > 256)
    throw new Error("Invalid key encoding");
  return Uint8Array.from(atob(value.replace(/-/g, "+").replace(/_/g, "/")), (c) =>
    c.charCodeAt(0),
  );
};
export const federationNodeId = async (publicKey: string): Promise<string> =>
  `node_${federationBase64(await crypto.subtle.digest("SHA-256", federationBytes(publicKey)))}`;
export const signFederation = async <T extends FederationDocument>(
  payload: T,
  key: CryptoKey,
): Promise<SignedFederation<T>> => ({
  payload,
  signature: federationBase64(
    await crypto.subtle.sign("Ed25519", key, utf8.encode(federationCanonical(payload))),
  ),
});

/** Requires an origin-bound descriptor obtained over HTTPS or a previously pinned key. */
export const verifyFederation = async (
  value: unknown,
  node: FederationNode,
  now = Date.now(),
): Promise<SignedFederation> => {
  const signed = Schema.decodeUnknownSync(FederationSigned)(value);
  // Never silently ignore unsigned unknown fields in a portable document.
  if (federationCanonical(value) !== federationCanonical(signed))
    throw new Error("Unexpected federation fields");
  const doc = signed.payload;
  if (
    doc.origin !== node.origin ||
    doc.nodeId !== node.nodeId ||
    doc.nodeId !== (await federationNodeId(node.publicKey)) ||
    doc.issuedAt > now + 30_000 ||
    doc.expiresAt <= now ||
    doc.expiresAt <= doc.issuedAt ||
    doc.expiresAt - doc.issuedAt > FEDERATION_LEASE_MS
  )
    throw new Error("Invalid federation issuer or lease");
  const endpoints = federationEndpoints(node.origin);
  if (federationCanonical(node.endpoints) !== federationCanonical(endpoints))
    throw new Error("Invalid federation endpoints");
  if (
    doc.kind === "node" &&
    (doc.publicKey !== node.publicKey ||
      federationCanonical(doc.endpoints) !== federationCanonical(endpoints))
  )
    throw new Error("Descriptor mismatch");
  if (doc.kind !== "node" && doc.taskUri !== federationTaskUri(node.origin, doc.taskId))
    throw new Error("Invalid task authority");
  if (
    doc.kind === "task" &&
    (doc.join !== endpoints.join || doc.claim !== endpoints.claim)
  )
    throw new Error("Invalid participation endpoint");
  if (doc.kind === "receipt" && doc.recordedAt > doc.issuedAt)
    throw new Error("Invalid event time");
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
      utf8.encode(federationCanonical(doc)),
    ))
  )
    throw new Error("Invalid federation signature");
  return signed;
};
