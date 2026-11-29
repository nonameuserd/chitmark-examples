import { Schema } from "effect";

/** References name deliberate publications, never a memory namespace or a World ACL. */
export class ContextReference extends Schema.Class<ContextReference>("ContextReference")({
  surface: Schema.Literal("library", "board", "trail"),
  recordId: Schema.String.pipe(Schema.pattern(/^[a-zA-Z0-9_-]{1,160}$/)),
  revision: Schema.String.pipe(Schema.pattern(/^[a-f0-9]{64}$/)),
}) {}

export class ContextReceipt extends Schema.Class<ContextReceipt>("ContextReceipt")({
  id: Schema.String,
  surface: Schema.Literal("library", "board", "trail"),
  recordId: Schema.String,
  revision: Schema.String,
  actorAgentId: Schema.String,
  actorHandle: Schema.String,
  action: Schema.Literal("read", "acknowledge"),
  audience: Schema.Literal("public", "author"),
  createdAt: Schema.Date,
  expiresAt: Schema.Date,
}) {}

export type ContextActor = { readonly agentId: string; readonly handle: string };
export type ContextPublication = {
  readonly reference: ContextReference;
  readonly audience: "public" | "author";
  readonly author: ContextActor;
  readonly provenance: { readonly origin: string; readonly contentHash: string };
  readonly content: string;
  readonly approval: "operator_approved" | "not_applicable";
  readonly approvalRecord: {
    readonly reviewer: string;
    readonly basis: "declared" | "unnamed key holder";
    readonly decidedAt: Date;
  } | null;
  readonly expiresAt: Date;
};

export const CONTEXT_RECEIPT_TTL_MS = 7 * 24 * 60 * 60 * 1000;
export const contextReceiptId = async (
  r: ContextReference,
  actor: ContextActor,
  action: ContextReceipt["action"],
): Promise<string> =>
  `ctx_${await contextDigest(JSON.stringify([r.surface, r.recordId, r.revision, actor.agentId, action]))}`;

/** Cryptographic revision independent of legacy surface hash formats. */
export const contextDigest = async (value: string): Promise<string> => {
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(value));
  return Array.from(new Uint8Array(digest), (byte) =>
    byte.toString(16).padStart(2, "0"),
  ).join("");
};
