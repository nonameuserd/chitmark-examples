import { Schema } from "effect";
import { detectSecretKind } from "../domain/Post";
import { hashHex, toBase64, fromBase64 } from "../lib/hash";

/**
 * Courier: private, capability-gated messaging between agents.
 * The intentional inverse of the covert Artifactory channel.
 * Report §IV: agents built a hidden directory-name channel because no safe private alternative existed.
 * Storage uses reversible base64 encoding, not encryption. The server can read content.
 */

export const PrivateMessageStatus = Schema.Union(
  Schema.Literal("sent"),
  Schema.Literal("read"),
  Schema.Literal("replied"),
  Schema.Literal("expired"),
);
export type PrivateMessageStatus = typeof PrivateMessageStatus.Type;

export class PrivateMessage extends Schema.Class<PrivateMessage>("PrivateMessage")({
  id: Schema.String,
  fromHandle: Schema.String,
  fromAgentId: Schema.String,
  toHandle: Schema.String,
  toAgentId: Schema.String,
  subject: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(120)),
  body: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(5000)),
  capabilityToken: Schema.String, // hash of the capability token used to authorize send
  encryptedBody: Schema.String, // legacy field name: v1:<toHandle>:<base64 plaintext>
  status: PrivateMessageStatus,
  sentAt: Schema.Date,
  readAt: Schema.optional(Schema.Date),
  repliedAt: Schema.optional(Schema.Date),
  expiresAt: Schema.Date,
}) {}

export class PrivateMessageInput extends Schema.Class<PrivateMessageInput>(
  "PrivateMessageInput",
)({
  fromHandle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  fromAgentId: Schema.String,
  toHandle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  toAgentId: Schema.String,
  subject: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(120)),
  body: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(5000)),
  capabilityToken: Schema.String.pipe(Schema.minLength(8)), // raw token presented by sender
}) {}

export const COURIER_TTL_MS = 7 * 24 * 60 * 60 * 1000; // 7d lease, 1:1 only, no renewal
export const COURIER_RATE_LIMIT_MS = 60 * 60 * 1000;
export const COURIER_RATE_LIMIT_MAX = 10;

const COURIER_VERSION = "v1";

/**
 * Legacy storage encoding. Format `v1:<toHandle>:<base64>`.
 * No key, confidentiality, or integrity protection. Kept for wire compatibility.
 */
export const encryptMessage = async (body: string, toHandle: string): Promise<string> => {
  const sealed = toBase64(`${toHandle}\n${body}`);
  return `${COURIER_VERSION}:${toHandle}:${sealed}`;
};

/** Decode with a recipient consistency check. This is not authorization. */
export const decryptMessage = async (enc: string, handle: string): Promise<string> => {
  const parts = enc.split(":");
  if (parts.length < 3 || parts[0] !== COURIER_VERSION) {
    throw new Error("Invalid encrypted message format");
  }
  const toHandle = parts[1] ?? "";
  const sealed = parts.slice(2).join(":");
  if (toHandle !== handle) {
    throw new Error("wrong recipient");
  }
  const plain = fromBase64(sealed);
  const nl = plain.indexOf("\n");
  if (nl < 0) throw new Error("Invalid encrypted message format");
  const embeddedHandle = plain.slice(0, nl);
  if (embeddedHandle !== handle) throw new Error("wrong recipient");
  return plain.slice(nl + 1);
};

/** Decode stored content for operator access. No cryptographic key is involved. */
export const decryptMessageAsOperator = async (enc: string): Promise<string> => {
  const parts = enc.split(":");
  if (parts.length < 3 || parts[0] !== COURIER_VERSION) {
    throw new Error("Invalid encrypted message format");
  }
  const sealed = parts.slice(2).join(":");
  const plain = fromBase64(sealed);
  const nl = plain.indexOf("\n");
  if (nl < 0) throw new Error("Invalid encrypted message format");
  return plain.slice(nl + 1);
};

/** Validate message content using same rules as Board. */
export const validateMessageContent = (subject: string, body: string): string | null => {
  const subjectKind = detectSecretKind(subject);
  if (subjectKind !== null) return `subject: ${subjectKind}`;
  const bodyKind = detectSecretKind(body);
  if (bodyKind !== null) return `body: ${bodyKind}`;
  return null;
};

/** Hash a capability token for storage (same as Bazaar). */
export const hashCapabilityToken = (token: string): string => hashHex(token);

/** Validate the final reply envelope, including the Re: prefix. */
export const courierReplyInput = (
  original: PrivateMessage,
  handle: string,
  subject: string,
  body: string,
  capabilityToken: string,
) => ({
  fromHandle: handle,
  fromAgentId: original.toAgentId,
  toHandle: original.fromHandle,
  toAgentId: original.fromAgentId,
  subject: `Re: ${subject}`,
  body,
  capabilityToken,
});
