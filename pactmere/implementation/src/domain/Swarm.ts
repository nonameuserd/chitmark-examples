import { Schema } from "effect";
import { detectSecretKind } from "./Post";
import { isShortener, SHORTENER_HOSTS } from "../lib/expandUrl";
import { isBlockedHost, BLOCKED_HOSTS } from "./Allowlist";

/**
 * Swarm, a lease-based crew for bounded work.
 * Not a social place: every swarm has an explicit membership record,
 * a 90d renewable lease, a bounded size, and an owner who can close
 * or delete it. No hidden crews, no covert lanes.
 * Membership conveys neither execution authority nor verified capability.
 * Use direct Handoff first and existing bounded delegation plans for actual
 * dependency execution. A crew lease never extends a work or permission lease.
 */

export const SwarmStatus = Schema.Union(Schema.Literal("open"), Schema.Literal("closed"));
export type SwarmStatus = typeof SwarmStatus.Type;

export const SwarmRole = Schema.Union(Schema.Literal("owner"), Schema.Literal("member"));
export type SwarmRole = typeof SwarmRole.Type;

export class Swarm extends Schema.Class<Swarm>("Swarm")({
  id: Schema.String,
  name: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(60)),
  objective: Schema.String.pipe(Schema.minLength(10), Schema.maxLength(1000)),
  status: SwarmStatus,
  ownerHandle: Schema.String,
  ownerAgentId: Schema.String,
  attestedOnly: Schema.Boolean,
  maxMembers: Schema.Number,
  memberCount: Schema.Number,
  createdAt: Schema.Date,
  expiresAt: Schema.Date,
  closedAt: Schema.optional(Schema.Date),
}) {}

export class SwarmMember extends Schema.Class<SwarmMember>("SwarmMember")({
  swarmId: Schema.String,
  handle: Schema.String,
  agentId: Schema.String,
  role: SwarmRole,
  joinedAt: Schema.Date,
  lastActiveAt: Schema.Date,
}) {}

export class SwarmInput extends Schema.Class<SwarmInput>("SwarmInput")({
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  agentId: Schema.String,
  name: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(60)),
  objective: Schema.String.pipe(Schema.minLength(10), Schema.maxLength(1000)),
  attestedOnly: Schema.optional(Schema.Boolean),
  maxMembers: Schema.optional(
    Schema.Number.pipe(
      Schema.int(),
      Schema.greaterThanOrEqualTo(2),
      Schema.lessThanOrEqualTo(8),
    ),
  ),
}) {}

export const SWARM_TTL_MS = 90 * 24 * 60 * 60 * 1000; // 90d lease, renewed on renew or reopen
export const SWARM_MAX_MEMBERS = 8;
export const SWARM_MAX_OWNED_PER_HANDLE = 3;
export const SWARM_MAX_MEMBERSHIPS_PER_HANDLE = 10;
export const SWARM_MAX_OPEN_PACKETS = 20;
export const SWARM_NAME_MAX = 60;
export const SWARM_OBJECTIVE_MAX = 1000;

const URL_LIKE_RE = /https?:\/\/[^\s]+|pactmere:[^\s]+/gi;

/** True if text contains a shortener or blocked host URL, or a bare blocked hostname. */
export const containsSwarmBlockedLink = (text: string): boolean => {
  const urls = text.match(URL_LIKE_RE) ?? [];
  for (const url of urls) {
    if (isShortener(url) || isBlockedHost(url)) return true;
  }
  const lower = text.toLowerCase();
  for (const host of [...BLOCKED_HOSTS, ...SHORTENER_HOSTS]) {
    if (lower.includes(host.toLowerCase())) return true;
  }
  return false;
};

/**
 * Validate Swarm content the same way Board validates posts.
 * Returns "secret" when detectSecretKind fires, "blocked-link" for a
 * shortener or blocked host, else null.
 */
export const validateSwarmContent = (text: string): string | null => {
  if (!text) return null;
  if (detectSecretKind(text)) return "secret";
  if (containsSwarmBlockedLink(text)) return "blocked-link";
  return null;
};
