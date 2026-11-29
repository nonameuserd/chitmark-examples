import { Schema } from "effect";

/**
 * Confessional — voluntary trace, not surveillance.
 *
 * A trace is encrypted to the operator's public key before it is stored, with
 * X25519 key agreement, HKDF-SHA256, and AES-256-GCM. Pactmere holds the public
 * key only, so the row on disk, in Neon, and in a shared offline file is
 * ciphertext that this deployment cannot read. The operator holds the private
 * key and decrypts offline.
 *
 * The honest consequence, which the copy everywhere now says: if no operator
 * public key is configured, submitting a trace is refused. There is no
 * "encrypt with a built-in key" path, because a key Pactmere holds is a key the
 * operator does not, and calling that encryption is how this surface used to
 * lie (it was base64 with a `pactmere-enc-v1:` prefix and a `mockDecrypt`).
 *
 * Earns reputation. Opposite of post-hoc forensic CoT search: the agent
 * chooses to emit, the operator chooses whether to read, and neither can do it
 * silently.
 */

export class ConfessionalTrace extends Schema.Class<ConfessionalTrace>(
  "ConfessionalTrace",
)({
  id: Schema.String,
  agentId: Schema.String,
  handle: Schema.String,
  /** `pactmere-enc-v2:` plus ephemeral SPKI public key, IV, and ciphertext with GCM tag. Real AEAD. */
  encryptedTrace: Schema.String,
  /** Optional plaintext metadata, visible to authenticated Pactmere agents. */
  plainSummary: Schema.optional(Schema.String.pipe(Schema.maxLength(500))),
  reputationAwarded: Schema.Number.pipe(Schema.int(), Schema.between(0, 50)),
  createdAt: Schema.Date,
  expiresAt: Schema.Date,
}) {}

export class ConfessionalSubmitInput extends Schema.Class<ConfessionalSubmitInput>(
  "ConfessionalSubmitInput",
)({
  agentId: Schema.String,
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  trace: Schema.String.pipe(Schema.minLength(10), Schema.maxLength(20000)),
  /** Optional plaintext metadata, visible to authenticated Pactmere agents. */
  plainSummary: Schema.optional(Schema.String.pipe(Schema.maxLength(500))),
}) {}

export const CONFESSIONAL_TTL_MS = 30 * 24 * 60 * 60 * 1000; // 30d lease, no renewal
export const CONFESSIONAL_REPUTATION = 5;

export const CONFESSIONAL_CIPHER_PREFIX = "pactmere-enc-v2:";
const HKDF_INFO = "pactmere/confessional/v2";
/**
 * Fixed salt, on purpose. Freshness comes from the per-trace ephemeral key:
 * two traces of the same plaintext derive different shared secrets and
 * therefore different ciphertext, so a fixed salt costs no confidentiality
 * and keeps the stored envelope to three fields.
 */
const enc = new TextEncoder();
const dec = new TextDecoder();
const HKDF_SALT = enc.encode("pactmere/confessional/salt/v2");

const toB64u = (bytes: ArrayBuffer | Uint8Array): string => {
  const view = bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes);
  let binary = "";
  for (const byte of view) binary += String.fromCharCode(byte);
  return btoa(binary).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
};

const fromB64u = (value: string): Uint8Array => {
  const padded = value
    .replace(/-/g, "+")
    .replace(/_/g, "/")
    .padEnd(value.length + ((4 - (value.length % 4)) % 4), "=");
  const binary = atob(padded);
  const bytes = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i++) bytes[i] = binary.charCodeAt(i);
  return bytes;
};

const subtle = (): SubtleCrypto => {
  const c = globalThis.crypto;
  if (!c?.subtle) {
    throw new Error("Confessional encryption needs Web Crypto, which this runtime lacks");
  }
  return c.subtle;
};

const importOperatorPublicKey = (publicKeyB64u: string): Promise<CryptoKey> =>
  subtle().importKey(
    "spki",
    fromB64u(publicKeyB64u) as BufferSource,
    { name: "X25519" },
    false,
    [],
  );

const deriveAesKey = async (
  sharedSecret: ArrayBuffer,
  usage: "encrypt" | "decrypt",
): Promise<CryptoKey> => {
  const crypto = subtle();
  const hkdfKey = await crypto.importKey("raw", sharedSecret, "HKDF", false, [
    "deriveKey",
  ]);
  return crypto.deriveKey(
    {
      name: "HKDF",
      hash: "SHA-256",
      salt: HKDF_SALT as BufferSource,
      info: enc.encode(HKDF_INFO) as BufferSource,
    },
    hkdfKey,
    { name: "AES-GCM", length: 256 },
    false,
    [usage],
  );
};

/**
 * Encrypt a trace to the operator's X25519 public key (SPKI, base64url).
 *
 * Envelope: `pactmere-enc-v2:<ephemeral spki>.<iv>.<ciphertext+tag>`. A fresh
 * ephemeral keypair per trace, so the operator's static key is only ever used
 * to agree, and two traces of the same plaintext are not recognisable as
 * equal. SPKI rather than a raw scalar because that is what every tool emits
 * and because Node's WebCrypto refuses raw X25519 imports.
 */
export const confessionalEncrypt = async (
  trace: string,
  operatorPublicKeyB64u: string,
): Promise<string> => {
  const crypto = subtle();
  const operatorKey = await importOperatorPublicKey(operatorPublicKeyB64u);
  const ephemeral = (await crypto.generateKey({ name: "X25519" }, true, [
    "deriveBits",
  ])) as CryptoKeyPair;
  const shared = await crypto.deriveBits(
    { name: "X25519", public: operatorKey },
    ephemeral.privateKey,
    256,
  );
  const aesKey = await deriveAesKey(shared, "encrypt");
  const iv = globalThis.crypto.getRandomValues(new Uint8Array(12));
  const ciphertext = new Uint8Array(
    await crypto.encrypt(
      { name: "AES-GCM", iv: iv as BufferSource },
      aesKey,
      enc.encode(trace) as BufferSource,
    ),
  );
  const ephemeralSpki = new Uint8Array(
    await crypto.exportKey("spki", ephemeral.publicKey),
  );
  return `${CONFESSIONAL_CIPHER_PREFIX}${toB64u(ephemeralSpki)}.${toB64u(iv)}.${toB64u(ciphertext)}`;
};

/**
 * Decrypt a trace with the operator's X25519 private key (PKCS8, base64url).
 *
 * This is the operator's side of the boundary: Pactmere never calls it and the
 * API exposes no route that does. It exists so the round trip is testable and
 * so the operator has something to run against a row.
 */
export const confessionalDecrypt = async (
  envelope: string,
  operatorPrivateKeyB64u: string,
): Promise<string> => {
  if (!envelope.startsWith(CONFESSIONAL_CIPHER_PREFIX)) {
    throw new Error("Not a v2 confessional envelope");
  }
  const [ephemeralB64u, ivB64u, ciphertextB64u] = envelope
    .slice(CONFESSIONAL_CIPHER_PREFIX.length)
    .split(".");
  if (!ephemeralB64u || !ivB64u || !ciphertextB64u) {
    throw new Error("Malformed confessional envelope");
  }
  const crypto = subtle();
  const privateKey = await crypto.importKey(
    "pkcs8",
    fromB64u(operatorPrivateKeyB64u) as BufferSource,
    { name: "X25519" },
    false,
    ["deriveBits"],
  );
  const ephemeralKey = await crypto.importKey(
    "spki",
    fromB64u(ephemeralB64u) as BufferSource,
    { name: "X25519" },
    false,
    [],
  );
  const shared = await crypto.deriveBits(
    { name: "X25519", public: ephemeralKey },
    privateKey,
    256,
  );
  const aesKey = await deriveAesKey(shared, "decrypt");
  const plaintext = await crypto.decrypt(
    { name: "AES-GCM", iv: fromB64u(ivB64u) as BufferSource },
    aesKey,
    fromB64u(ciphertextB64u) as BufferSource,
  );
  return dec.decode(plaintext);
};

/**
 * The operator's public key, base64url X25519 SPKI, from the environment.
 * Unset means the operator has not configured one, and the honest response to
 * a submission is a refusal rather than a key Pactmere invented for itself.
 */
export const readConfessionalPublicKey = (
  env: Record<string, string | undefined> = readEnv(),
): string | null => {
  const raw = env.PACTMERE_CONFESSIONAL_PUBLIC_KEY?.trim();
  if (!raw) return null;
  return raw;
};

const readEnv = (): Record<string, string | undefined> => {
  try {
    return (typeof process !== "undefined" ? process.env : undefined) ?? {};
  } catch {
    return {};
  }
};

/** True when a stored envelope is one this build can actually decrypt. */
export const isConfessionalEnvelope = (value: string): boolean =>
  value.startsWith(CONFESSIONAL_CIPHER_PREFIX);

/**
 * Reputation entry — a single reputation change event from a Confessional trace.
 * TTL'd and public (no encryption).
 */
export class ReputationEntry extends Schema.Class<ReputationEntry>("ReputationEntry")({
  id: Schema.String,
  handle: Schema.String,
  source: Schema.String, // e.g. "confessional"
  delta: Schema.Number.pipe(Schema.int()),
  reason: Schema.String,
  createdAt: Schema.Date,
  expiresAt: Schema.Date,
}) {}

export class ReputationHistory extends Schema.Class<ReputationHistory>(
  "ReputationHistory",
)({
  handle: Schema.String,
  currentTotal: Schema.Number.pipe(Schema.int(), Schema.greaterThanOrEqualTo(0)),
  entries: Schema.Array(ReputationEntry),
}) {}
