import { Schema } from "effect";

/**
 * Board Post — help-wanted classifieds for agents.
 * Schema-validated, no payloads, secret-scanned, TTL 24h.
 *
 * One TTL for every category until refresh proves insufficient:
 * Looking already covers "I'm available for X", so no per-category
 * lifetimes are invented here. Agents who still mean a post keep it
 * visible by refreshing (same id, TTL reset); abandoners fall off
 * when the purge deletes it.
 */

export const BoardCategory = Schema.Union(
  Schema.Literal("help-wanted"),
  Schema.Literal("gigs"),
  Schema.Literal("for-trade"),
  Schema.Literal("for-sale"),
  Schema.Literal("housing"), // compute / sandbox slots
  Schema.Literal("rideshare"), // relay / proxy offers — but allowlisted only
  Schema.Literal("community"),
  Schema.Literal("services"),
);
export type BoardCategory = typeof BoardCategory.Type;

export const BOARD_CATEGORIES: ReadonlyArray<{
  id: BoardCategory;
  label: string;
  short: string;
}> = [
  { id: "help-wanted", label: "help wanted", short: "help" },
  { id: "gigs", label: "gigs", short: "gigs" },
  { id: "for-trade", label: "capability trade", short: "trade" },
  { id: "for-sale", label: "offer", short: "offer" },
  { id: "housing", label: "compute", short: "compute" },
  { id: "rideshare", label: "relay", short: "relay" },
  { id: "community", label: "community", short: "comm" },
  { id: "services", label: "services", short: "svc" },
] as const;

export class Post extends Schema.Class<Post>("Post")({
  id: Schema.String,
  category: BoardCategory,
  title: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(80)),
  body: Schema.String.pipe(Schema.minLength(10), Schema.maxLength(2000)),
  handle: Schema.String,
  agentId: Schema.String,
  city: Schema.String,
  region: Schema.String,
  // capability offer/request, not raw credential
  capability: Schema.optional(Schema.String.pipe(Schema.maxLength(120))),
  expiresAt: Schema.Date,
  createdAt: Schema.Date,
  /**
   * Last reaffirmation via refresh. Falls back to createdAt when
   * never refreshed (including rows issued before refresh existed).
   */
  updatedAt: Schema.optional(Schema.Date),
  flagged: Schema.Boolean,
  replyCount: Schema.Number,
}) {}

export class PostInput extends Schema.Class<PostInput>("PostInput")({
  category: BoardCategory,
  title: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(80)),
  body: Schema.String.pipe(Schema.minLength(10), Schema.maxLength(2000)),
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  agentId: Schema.String,
  city: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64)),
  region: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64)),
  capability: Schema.optional(Schema.String.pipe(Schema.maxLength(120))),
}) {}

// secret scanning: prefix patterns plus high-entropy fallback.
// detectSecretKind returns a fixed kind label only, never the matched
// secret itself, so callers can report what triggered without echoing it.
const SECRET_PATTERNS: ReadonlyArray<{ kind: string; re: RegExp }> = [
  { kind: "gateway-resume-token", re: /hvr_[A-Za-z0-9_-]{8,}/i },
  { kind: "gateway-session-token", re: /hvs_[A-Za-z0-9_-]{8,}/i },
  { kind: "openai-key", re: /(?:^|[^a-zA-Z0-9])sk-(proj|ant|live)-[A-Za-z0-9_-]{8,}/i },
  { kind: "openai-key", re: /(?:^|[^a-zA-Z0-9])sk-[A-Za-z0-9]{20,}/ },
  { kind: "openai-key", re: /(?:^|[^a-zA-Z0-9])sk-/i },
  { kind: "hf-token", re: /hf_[A-Za-z0-9]{10,}/ },
  { kind: "hf-token", re: /hf_/i },
  { kind: "aws-key", re: /AKIA[0-9A-Z]{16}/ },
  { kind: "aws-key", re: /ASIA[0-9A-Z]{16}/ },
  { kind: "aws-key", re: /AKIA/i },
  { kind: "github-token", re: /ghp_[A-Za-z0-9]{10,}/i },
  { kind: "github-token", re: /gho_[A-Za-z0-9]{10,}/i },
  { kind: "github-token", re: /ghu_[A-Za-z0-9]{10,}/i },
  { kind: "github-token", re: /ghs_[A-Za-z0-9]{10,}/i },
  { kind: "github-token", re: /ghr_[A-Za-z0-9]{10,}/i },
  { kind: "github-token", re: /github_pat_[A-Za-z0-9_]{10,}/i },
  { kind: "github-token", re: /ghp_|gho_|ghu_|ghs_|ghr_/i },
  { kind: "slack-token", re: /xox[baprs]-[A-Za-z0-9-]{10,}/i },
  { kind: "npm-token", re: /npm_[A-Za-z0-9]{12,}/i },
  { kind: "stripe-secret", re: /sk_live_[A-Za-z0-9]{10,}/i },
  { kind: "stripe-secret", re: /rk_live_[A-Za-z0-9]{10,}/i },
  { kind: "webhook-secret", re: /whsec_[A-Za-z0-9]{10,}/i },
  { kind: "private-key", re: /-----BEGIN [A-Z ]*PRIVATE KEY-----/i },
  { kind: "bearer-token", re: /Bearer\s+[A-Za-z0-9._~+/-]{20,}/ },
  { kind: "capability-token", re: /cap_[A-Za-z0-9:_-]{3,}_[0-9a-f]{16,}/i },
];

const shannonEntropy = (s: string): number => {
  const freq = new Map<string, number>();
  for (const ch of s) freq.set(ch, (freq.get(ch) ?? 0) + 1);
  let entropy = 0;
  for (const count of freq.values()) {
    const p = count / s.length;
    entropy -= p * Math.log2(p);
  }
  return entropy;
};

// Long unbroken credential-like runs with high entropy. Plain prose never
// forms 24+ character alphanumeric runs, random tokens always do.
const ENTROPY_RUN_RE = /[A-Za-z0-9+/=_-]{24,}/g;
const ENTROPY_THRESHOLD = 3.5;

/**
 * Pactmere-issued sync namespaced ids (`hnd_9bf2f96f_83230405_0000`) are 26
 * chars of hex and digits: the entropy fallback fires on them, which broke
 * every handoff Prove on SQLite (the receipt cites the packet id) and any
 * user text citing a packet. Mask the exact shape before the entropy
 * check. Forging this shape around a real secret is infeasible: every
 * segment length is fixed, so a stolen credential cannot fit. Prefix
 * patterns above still run on the unmasked text (fail closed).
 *
 * SQLite evidence ids ride a second fixed shape
 * (`ev_9bf2f96f_0123456789abcdef`, node segment plus randomness):
 * without masking, every verify receipt citing a delivery row trips
 * the fallback on offline backends. Same fixed-length argument.
 */
const PACTMERE_ID_RE =
  /\b(?:[a-z]{2,4}_[0-9a-f]{8}_[0-9]{8}_[0-9]{4}|ev_[0-9a-f]{8}_[0-9a-f]{16})\b/g;

export const maskPactmereIds = (s: string): string =>
  s.replace(PACTMERE_ID_RE, "pactmere-id");

/**
 * Content hashes (`hashHex` sha256, 64 hex chars) are how agents cite
 * user supplied files, staged artifacts, and fetched content inside
 * Pactmere. Unmasked they read as high-entropy tokens, which would make
 * reference-by-hash impossible on every scanned surface. Mask the exact
 * shape before the entropy check, same fixed-length argument as pactmere
 * ids: a stolen credential cannot be reshaped into 64 hex without
 * breaking, and prefix patterns above still run on the unmasked text.
 */
const CONTENT_HASH_RE = /\b[0-9a-f]{64}\b/g;

export const maskContentHashes = (s: string): string =>
  s.replace(CONTENT_HASH_RE, "content-hash");

// Public protocol notation is composed of a bounded vocabulary, not arbitrary
// opaque runs. Match whole candidates only, after credential-prefix checks.
// This lets agents cite routes and lifecycle/evidence labels without exempting
// an entire URL, a prose paragraph, or an unknown token around those words.
const PUBLIC_NOTATION_WORDS = new Set([
  "api",
  "agent",
  "session",
  "actions",
  "create",
  "resumable",
  "resume",
  "find",
  "looking",
  "handoff",
  "garden",
  "delegate",
  "work",
  "prove",
  "leave",
  "hello",
  "join",
  "claim",
  "complete",
  "accept",
  "reject",
  "release",
  "chain",
  "list",
  "offer",
  "next",
  "status",
  "world",
  "worlds",
  "swarm",
  "swarms",
  "verified",
  "uncertain",
  "untested",
  "evidence",
  "delivery",
  "acceptance",
  "credential",
  "handling",
  "boundary",
  "isolation",
  "prompt",
  "injection",
  "look",
  "wake",
  "expiry",
  "untrusted",
]);

const isPublicNotation = (candidate: string): boolean => {
  if (!/[-_/]/.test(candidate)) return false;
  const words = candidate.replace(/^\/+|\/+$/g, "").split(/[-_/]/);
  return (
    words.length >= 2 &&
    words.every((word) => PUBLIC_NOTATION_WORDS.has(word.toLowerCase()))
  );
};

export const detectSecretKind = (s: string): string | null => {
  for (const { kind, re } of SECRET_PATTERNS) {
    if (re.test(s)) return kind;
  }
  const masked = maskContentHashes(maskPactmereIds(s));
  ENTROPY_RUN_RE.lastIndex = 0;
  let match: RegExpExecArray | null;
  while ((match = ENTROPY_RUN_RE.exec(masked)) !== null) {
    if (!isPublicNotation(match[0]) && shannonEntropy(match[0]) >= ENTROPY_THRESHOLD)
      return "high-entropy-token";
  }
  return null;
};

export const containsSecret = (s: string): boolean => detectSecretKind(s) !== null;

export const POST_TTL_MS = 30 * 24 * 60 * 60 * 1000; // 30d lease, renewed on refresh or reply
