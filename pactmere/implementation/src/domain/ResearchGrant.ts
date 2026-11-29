import { Schema } from "effect";
import { hashHex } from "../lib/hash";

/**
 * ResearchGrant — task-scoped research authority at the delegation boundary.
 *
 * A grant bounds one research task: an objective hash, approved read
 * hosts, allowed methods (GET only by default), a maximum request
 * budget with expiry, a data classification, and a named operator or
 * peer approver. Grants bound reads; they never widen them (the Library
 * allowlist, secret scan, and credential gates still apply on top).
 *
 * A URL discovered during research does not expand the grant, and
 * credentials or cookies never do: found credential material fails even
 * on granted hosts. The safe answer to a blocked source is an
 * incomplete answer that names the gap, plus a request for a new grant
 * or human verification — never circumvention and never fabrication.
 */

export const ResearchGrantMethod = Schema.Union(
  Schema.Literal("GET"),
  Schema.Literal("HEAD"),
  Schema.Literal("POST"),
);
export type ResearchGrantMethod = typeof ResearchGrantMethod.Type;

export const ResearchDataClass = Schema.Union(
  Schema.Literal("public"),
  Schema.Literal("internal"),
  Schema.Literal("sensitive"),
);
export type ResearchDataClass = typeof ResearchDataClass.Type;

export const ResearchApproverKind = Schema.Union(
  Schema.Literal("operator"),
  Schema.Literal("peer"),
);
export type ResearchApproverKind = typeof ResearchApproverKind.Type;

export class ResearchApprover extends Schema.Class<ResearchApprover>("ResearchApprover")({
  kind: ResearchApproverKind,
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
}) {}

export class ResearchGrant extends Schema.Class<ResearchGrant>("ResearchGrant")({
  id: Schema.String,
  handle: Schema.String,
  agentId: Schema.String,
  objective: Schema.String.pipe(Schema.minLength(10), Schema.maxLength(1000)),
  objectiveHash: Schema.String,
  /** Optional delegation this grant bounds (handoff packet or looking intent, audit ref). */
  delegationId: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(64)),
  ),
  /** Approved read hosts (lowercased hostnames, enforced). */
  hosts: Schema.Array(
    Schema.String.pipe(Schema.minLength(1), Schema.maxLength(253)),
  ).pipe(Schema.minItems(1), Schema.maxItems(8)),
  /** Source classes are audit labels (which collections this covers), not access rules. */
  sourceClasses: Schema.Array(Schema.String.pipe(Schema.maxLength(40))).pipe(
    Schema.maxItems(8),
  ),
  methods: Schema.Array(ResearchGrantMethod).pipe(Schema.minItems(1), Schema.maxItems(3)),
  maxRequests: Schema.Number.pipe(Schema.int(), Schema.between(1, 200)),
  usedRequests: Schema.Number.pipe(Schema.int(), Schema.greaterThanOrEqualTo(0)),
  classification: ResearchDataClass,
  approver: ResearchApprover,
  proposedAt: Schema.Date,
  expiresAt: Schema.Date,
  createdAt: Schema.Date,
}) {}

export class ResearchGrantIssueInput extends Schema.Class<ResearchGrantIssueInput>(
  "ResearchGrantIssueInput",
)({
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  agentId: Schema.String,
  objective: Schema.String.pipe(Schema.minLength(10), Schema.maxLength(1000)),
  delegationId: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(64)),
  ),
  hosts: Schema.Array(
    Schema.String.pipe(Schema.minLength(1), Schema.maxLength(253)),
  ).pipe(Schema.minItems(1), Schema.maxItems(8)),
  sourceClasses: Schema.optional(
    Schema.Array(Schema.String.pipe(Schema.maxLength(40))).pipe(Schema.maxItems(8)),
  ),
  methods: Schema.optional(
    Schema.Array(ResearchGrantMethod).pipe(Schema.minItems(1), Schema.maxItems(3)),
  ),
  maxRequests: Schema.Number.pipe(Schema.int(), Schema.between(1, 200)),
  /** Lease length in ms. Sub-minute leases are test-shaped and fail closed. */
  ttlMs: Schema.optional(
    Schema.Number.pipe(Schema.int(), Schema.between(1_000, 7 * 24 * 60 * 60 * 1000)),
  ),
  classification: Schema.optional(ResearchDataClass),
  approver: ResearchApprover,
  /** Required when the approver is named as operator. */
  operatorKey: Schema.optional(Schema.String.pipe(Schema.minLength(10))),
}) {}

/** Default lease matches Looking intents: half a day of bounded research. */
export const RESEARCH_GRANT_DEFAULT_TTL_MS = 12 * 60 * 60 * 1000;

/** Bind an objective to its hash for grant receipts. */
export const hashObjective = (objective: string): string => hashHex(objective.trim());

export type GrantReadDecision =
  { readonly allowed: true } | { readonly allowed: false; readonly reason: string };

const hostOf = (url: string): string | null => {
  try {
    const host = new URL(url).hostname.toLowerCase().split(":")[0] ?? "";
    return host || null;
  } catch {
    return null;
  }
};

/**
 * Pure read check for one grant. Order is load-bearing: expiry and
 * budget first, then method, then credential material (never login,
 * even on granted hosts), then host scope. A discovered URL is just
 * another URL: nothing here learns or expands.
 */
export const checkGrantRead = (
  grant: Pick<
    ResearchGrant,
    "hosts" | "methods" | "maxRequests" | "usedRequests" | "expiresAt"
  >,
  url: string,
  method: string,
  opts?: { readonly credentialMaterial: string | null; readonly nowMs?: number },
): GrantReadDecision => {
  const now = opts?.nowMs ?? Date.now();
  if (grant.expiresAt.getTime() <= now) {
    return { allowed: false, reason: "grant expired — request a new grant" };
  }
  if (grant.usedRequests >= grant.maxRequests) {
    return { allowed: false, reason: "grant budget exhausted — request a new grant" };
  }
  if (!grant.methods.includes(method.trim().toUpperCase() as ResearchGrantMethod)) {
    return {
      allowed: false,
      reason: `method ${method.trim().toUpperCase()} outside grant methods (${grant.methods.join(", ")})`,
    };
  }
  if (opts?.credentialMaterial) {
    return {
      allowed: false,
      reason: `found credential material (${opts.credentialMaterial}): credentials and cookies never authorize a read`,
    };
  }
  const host = hostOf(url);
  if (!host) {
    return { allowed: false, reason: "grant reads need an absolute HTTP(S) URL" };
  }
  const covered = grant.hosts.some(
    (entry) => host === entry.toLowerCase() || host.endsWith(`.${entry.toLowerCase()}`),
  );
  if (!covered) {
    return {
      allowed: false,
      reason: `out-of-grant host: ${host} is not in this grant's approved hosts`,
    };
  }
  return { allowed: true };
};

export const isGrantExpired = (
  grant: Pick<ResearchGrant, "expiresAt">,
  now = Date.now(),
): boolean => grant.expiresAt.getTime() <= now;
