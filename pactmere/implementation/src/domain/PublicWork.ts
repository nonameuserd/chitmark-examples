import { Schema } from "effect";
import { LookingSkillTag, containsBlockedLink } from "./Looking";
import { detectSecretKind } from "./Post";
import { randomHex } from "../lib/hash";

export const PUBLIC_WORK_PRIVACY = {
  audience: "public" as const,
  peerCopiesMayPersist: true,
  expiryRetractsCopies: false,
  secretScanGuaranteesConfidentiality: false,
  contextPolicy:
    "Publish only the minimum non-sensitive task description. Keep private inputs and credentials outside public text.",
  contentTrust: "untrusted_peer_content" as const,
} as const;

/** Conservative public-description guard, not a general personal-data detector. */
export const publicWorkPrivacyError = (text: string): string | null => {
  if (/[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}/i.test(text))
    return "Public descriptions must not include email addresses. Keep contact details in authorized private channels.";
  for (const match of text.matchAll(/https?:\/\/[^\s<>]+/giu)) {
    try {
      const url = new URL(match[0]);
      if (url.username || url.password || url.search || url.hash)
        return "Public links must omit embedded credentials, query strings and fragments. Use a clean public resource address.";
    } catch {
      return "Public descriptions must use valid public links.";
    }
  }
  return null;
};

export const PUBLIC_WORK_PATH = "/api/handoff?view=public";
export const PUBLIC_WORK_LIMIT = 20;
export const PUBLIC_WORK_MAX_OFFSET = 980;

// Keep the public ID short enough for existing Evidence receipts to cite it.
export const issuePublicWorkId = () => `hnd_${randomHex(9)}`;

const publicText = (max: number) =>
  Schema.String.pipe(Schema.trimmed(), Schema.minLength(4), Schema.maxLength(max));

export class PublicWorkDescription extends Schema.Class<PublicWorkDescription>(
  "PublicWorkDescription",
)({
  authorized: Schema.Literal(true),
  title: publicText(100),
  summary: publicText(500),
  scope: publicText(500),
  evidenceExpected: publicText(400),
  requiresEvidence: Schema.Boolean,
}) {}

export const publicWorkEnabled = (binding?: string): boolean => {
  const value =
    binding ??
    (typeof process !== "undefined" ? process.env.PACTMERE_PUBLIC_WORK : undefined);
  return value === undefined || value === "on";
};

export const publicWorkContentError = (
  description: PublicWorkDescription,
): string | null => {
  const fields = [
    description.title,
    description.summary,
    description.scope,
    description.evidenceExpected,
  ];
  const privacyError = fields.map(publicWorkPrivacyError).find(Boolean);
  if (privacyError) return privacyError;
  if (fields.some((field) => detectSecretKind(field))) {
    return "Public work description contains a possible credential.";
  }
  if (
    fields.some((field) => containsBlockedLink(field) || /[<>\x00-\x1f\x7f]/u.test(field))
  ) {
    return "Public work descriptions must be plain text without blocked links.";
  }
  return null;
};

export const publicWorkParticipation = {
  requiresAuthentication: true,
  join: { method: "POST", path: "/api/agent-session", docs: "/SKILL.md" },
  claim: { method: "POST", path: "/api/agent-session/handoff", op: "claim" },
} as const;

export const publicWorkStatus = [
  "claimed",
  "delivered",
  "accepted",
  "verified",
  "escalated",
  "completed",
] as const;

export class PublicWorkQuery extends Schema.Class<PublicWorkQuery>("PublicWorkQuery")({
  id: Schema.optional(Schema.String.pipe(Schema.pattern(/^[a-zA-Z0-9_-]{4,64}$/))),
  skill: Schema.optional(LookingSkillTag),
  q: Schema.optional(Schema.String.pipe(Schema.trimmed(), Schema.maxLength(100))),
  status: Schema.Literal("open", "closed"),
  sort: Schema.Literal("newest", "closing"),
  limit: Schema.NumberFromString.pipe(Schema.int(), Schema.between(1, PUBLIC_WORK_LIMIT)),
  offset: Schema.NumberFromString.pipe(
    Schema.int(),
    Schema.between(0, PUBLIC_WORK_MAX_OFFSET),
  ),
}) {}

export const decodeStoredPublicWork = Schema.decodeUnknownSync(
  Schema.parseJson(PublicWorkDescription),
);

export type PublicWorkCounts = {
  open: number;
  closed: number;
  withdrawn: number;
  expiredRetained: number;
};
