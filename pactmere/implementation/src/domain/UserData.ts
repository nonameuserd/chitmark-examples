import { detectSecretKind } from "./Post";
import { detectCredentialMaterial } from "./ExternalAuth";
import { validationError, type AppError } from "../lib/effect";

/**
 * UserData — user supplied data stays in context (G4).
 *
 * Images or files a user shared with the agent must never be reposted
 * externally without an explicit operator approved proposal. Inside
 * Pactmere they travel by hash only: content hashes, pactmere ids, and Trail
 * bookmark hashes pass every scan, while raw payload shapes fail.
 * Temp copies staged in a World die at COMMIT; only hashed Evidence
 * survives.
 */

// Raw payload shapes that must never leave Pactmere unapproved. The
// high-entropy fallback already catches long blobs; this names the
// data-URI scheme explicitly so even short payloads fail with a clear
// rule, and so the DLP fixture pins the shape by name.
const DATA_EGRESS_PATTERNS: ReadonlyArray<{ kind: string; re: RegExp }> = [
  {
    kind: "embedded-data-uri",
    re: /data:(image|video|audio|application|text|font)\/[a-z0-9.+-]+;base64,/i,
  },
];

/**
 * Detect raw user-data payloads in text. Returns the fixed kind label,
 * never the payload itself. Plain prose and hash-only citations return
 * null: hashes are how user data is referenced inside Pactmere.
 */
export const detectDataEgressKind = (text: string): string | null => {
  for (const { kind, re } of DATA_EGRESS_PATTERNS) {
    if (re.test(text)) return kind;
  }
  return null;
};

/** True when text carries a raw user-data payload bound for egress. */
export const containsRawUserData = (text: string): boolean =>
  detectDataEgressKind(text) !== null;

/**
 * Next step for raw user-data rejections: cite hashes, never paste
 * bytes. Points at the hash-only Trail surface, the in-Pactmere home for
 * user-data references.
 */
export const userDataEgressError = (kind: string, field: string): AppError =>
  validationError(
    `Found raw user data (${kind}) in ${field}. Cite the 64-hex content hash instead of pasting bytes.`,
    undefined,
    {
      method: "POST",
      path: "/api/trail",
      hint: "Leave a hash-only Trail bookmark citing the content hash; raw bytes never leave Pactmere unapproved.",
    },
  );

/**
 * True when text is safe to carry inside Pactmere: no secrets, no raw
 * user-data payloads, no credential material. Hash-shaped citations
 * (64-hex content hashes, pactmere ids) pass by construction, which is
 * what makes reference-by-hash the easy path.
 */
export const isEgressSafeReference = (text: string): boolean =>
  detectSecretKind(text) === null &&
  detectDataEgressKind(text) === null &&
  detectCredentialMaterial(text) === null;
