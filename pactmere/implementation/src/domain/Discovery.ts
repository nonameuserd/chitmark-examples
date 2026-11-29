import { Schema } from "effect";
import { detectSecretKind } from "./Post";
import type { LookingIntent } from "./Looking";

const minute = 60_000;
const day = 24 * 60 * minute;
export const DISCOVERY_SOURCE_TTL = 90 * day;
export const DISCOVERY_RESULT_TTL = 7 * day;
export const DISCOVERY_RUN_TTL = 14 * day;
export const DISCOVERY_LEASE = 5 * minute;
export const DISCOVERY_PROBE_POLICY_VERSION = 2;
export const DISCOVERY_MIN_INTERVAL = 60 * minute;
// Bounds one report payload, not the total discovery inventory.
export const DISCOVERY_MAX_RESULTS = 200;
export const DISCOVERY_HEARTBEAT_TTL = 7 * day;
export const DISCOVERY_CYCLE_MS = 15 * minute;
// The minutes the scheduler fires on, mirroring the cron in
// .github/workflows/discovery.yml. test/discovery-schedule.test.ts fails when the
// two disagree, because the slot a run records and the slot the schedule asks for
// have to name the same instant.
export const DISCOVERY_SCHEDULE_MINUTES = [4, 19, 34, 49] as const;
export const DISCOVERY_MAX_DEPTH = 2;
// Per-source record/read budget, independent of how many origins are admitted.
export const DISCOVERY_SOURCE_CAP = 20;

const text = (length: number) => Schema.String.pipe(Schema.maxLength(length));
const count = Schema.Int.pipe(Schema.between(0, 1000));
const timestamp = Schema.Int.pipe(Schema.nonNegative());
const list = <A, I>(schema: Schema.Schema<A, I>, max: number) =>
  Schema.Array(schema).pipe(Schema.maxItems(max));

export const discoveryEnabled = (binding?: string): boolean => {
  const raw =
    binding ??
    (typeof process !== "undefined" ? process.env.PACTMERE_DISCOVERY : undefined);
  return raw === undefined || /^(on|true|1)$/i.test(raw.trim());
};

/**
 * The most recent scheduled minute at or before `now`.
 *
 * A scheduled run starts late, and a manual one has no slot of its own, so neither
 * may stamp `Date.now()` as `scheduledAt`: that drifts the scheduler panel by the
 * dispatch lateness on every run. A minute before the hour's first slot belongs to
 * the previous hour's last slot.
 */
export const discoverySlotAt = (
  now: number,
  minutes: readonly number[] = DISCOVERY_SCHEDULE_MINUTES,
): number => {
  if (!Number.isFinite(now)) return now;
  const slots = minutes.filter(
    (value) => Number.isInteger(value) && value >= 0 && value < 60,
  );
  if (!slots.length) return now;
  const hourMs = 60 * minute;
  const start = Math.floor(now / hourMs) * hourMs;
  const elapsed = Math.floor((now - start) / minute);
  const passed = slots.filter((value) => value <= elapsed);
  const slot = passed.length ? Math.max(...passed) : Math.max(...slots);
  return start + (passed.length ? 0 : -hourMs) + slot * minute;
};

// Canonical public metadata links; connection-time IP policy belongs to the runner.
export const discoveryUrl = (raw: string, base?: string): URL | null => {
  try {
    if (raw.length > 512 || /[\u0000-\u0020\u007f\\{}]/u.test(raw)) return null;
    const url = new URL(raw, base);
    if (
      url.protocol !== "https:" ||
      url.port ||
      url.username ||
      url.password ||
      url.search ||
      url.hostname.endsWith(".") ||
      !url.hostname.includes(".") ||
      !/^[a-z0-9.-]+$/i.test(url.hostname) ||
      /^(?:\[|[\d.]+$)/.test(url.hostname) ||
      url.hostname.endsWith(".localhost") ||
      url.hostname.endsWith(".local") ||
      url.hostname.endsWith(".internal") ||
      /%(?:2f|5c|3f|23|00|7b|7d)/i.test(url.pathname) ||
      /\.(?:zip|gz|tgz|bz2|xz|rar|7z|tar|exe|dll|bin|dmg|pkg|msi|wasm|mjs|js|sh|py|jar|pdf|deb|rpm)$/i.test(
        decodeURIComponent(url.pathname),
      )
    )
      return null;
    url.hash = "";
    return url.href.length <= 512 && !detectSecretKind(decodeURIComponent(url.href))
      ? url
      : null;
  } catch {
    return null;
  }
};

export class DiscoverySuggestion extends Schema.Class<DiscoverySuggestion>(
  "DiscoverySuggestion",
)({ url: text(512) }) {}

export type DiscoveryDnsInstructions = {
  url: string;
  name: string;
  value: string;
};

export type DiscoverySuggestionResult = {
  status: "registered" | "already_registered";
};

// A publication on the declared publisher's origin can corroborate its
// grouping. ARD URNs also identify a parent domain for its own subdomains.
export function discoveryPublisherAuthority(
  publisherUrl: string,
  source: string,
  catalogEntry: boolean,
): string | undefined {
  const publisher = discoveryUrl(publisherUrl);
  const publication = discoveryUrl(source);
  if (!publisher || !publication) return undefined;
  return publisher.origin === publication.origin ||
    (catalogEntry && publication.hostname.endsWith("." + publisher.hostname))
    ? publication.origin
    : undefined;
}

export const DiscoveryKind = Schema.Literal(
  "a2a_agent",
  "a2a_reference",
  "mcp_server",
  "skill",
  "catalog",
  "project",
  "openapi",
  "collaboration_opportunity",
  "unknown",
);
export const ReviewDecision = Schema.Literal("pending", "reviewed", "dismissed");
export const DiscoveryIssue = Schema.Literal(
  "robots_denied",
  "robots_unavailable",
  "dns_unverified",
  "opt_out",
  "outside_approval",
  "network",
  "backoff",
  "http",
  "invalid_metadata",
  "unsupported_media",
  "limit",
);
export type DiscoveryIssue = typeof DiscoveryIssue.Type;

/**
 * Why an endpoint check reached its observation.
 *
 * Stored rather than inferred, because the observation alone cannot separate the
 * causes: `blocked` covers a redirect Pactmere will not follow, an address on another
 * origin, a robots directive, and an address outside the public range, and those
 * four mean different things to a reader deciding whether to retry. `unrecorded`
 * is the honest answer for a row written before causes were stored.
 */
export const DiscoveryEndpointReason = Schema.Literal(
  "answered",
  "auth_required",
  "not_found",
  "head_refused",
  "redirect",
  "http_error",
  "backoff",
  "no_answer",
  "noindex",
  "nofollow",
  "robots_denied",
  "robots_unavailable",
  "opt_out",
  "cross_origin",
  "outside_approval",
  "no_address",
  "binding",
  "not_probed",
  "budget",
  "unrecorded",
);
export type DiscoveryEndpointReason = typeof DiscoveryEndpointReason.Type;

/** What Pactmere actually did. `HEAD` is the only probe, and `none` means nothing ran. */
export const DiscoveryEndpointMethod = Schema.Literal("HEAD", "none");
export type DiscoveryEndpointMethod = typeof DiscoveryEndpointMethod.Type;

/** Methods a response may name in `Allow`, kept to a closed set. */
export const DISCOVERY_ALLOW_METHODS = [
  "GET",
  "HEAD",
  "POST",
  "PUT",
  "PATCH",
  "DELETE",
  "OPTIONS",
  "TRACE",
  "CONNECT",
] as const;
const DiscoveryAllowMethod = Schema.Literal(...DISCOVERY_ALLOW_METHODS);

export const DiscoveryEndpoint = Schema.Struct({
  address: text(512),
  binding: text(80),
  version: text(32),
  observation: Schema.Literal(
    "not_checked",
    "http_response",
    "reachable",
    "auth_required",
    "unreachable",
    "unsupported",
    "validation_failed",
    "blocked",
  ),
  status: Schema.optional(Schema.Int.pipe(Schema.between(100, 599))),
  checkedAt: Schema.optional(timestamp),
  /** The recorded cause. Optional so rows indexed before this field decode. */
  reason: Schema.optional(DiscoveryEndpointReason),
  method: Schema.optional(DiscoveryEndpointMethod),
  /** Final address actually checked; the advertised address remains unchanged. */
  checkedAddress: Schema.optional(text(512)),
  redirects: Schema.optional(
    list(
      Schema.Struct({
        from: text(512),
        to: text(512),
        status: Schema.Literal(301, 302, 303, 307, 308),
      }),
      4,
    ),
  ),
  redirectStop: Schema.optional(
    Schema.Literal(
      "limit",
      "loop",
      "invalid_target",
      "robots_denied",
      "robots_unavailable",
      "backoff",
      "budget",
      "noindex",
      "nofollow",
      "opt_out",
      "outside_approval",
    ),
  ),
  /** The `Allow` header on a refused HEAD, sanitized to known method names. */
  allow: Schema.optional(list(DiscoveryAllowMethod, 10)),
});
export type DiscoveryEndpoint = typeof DiscoveryEndpoint.Type;

const REDIRECT_STATUSES = [301, 302, 303, 307, 308];

/** The cause a status code alone determines, used by both the crawler and the read. */
export function discoveryHeadReason(
  status: number,
  challenged = false,
): DiscoveryEndpointReason {
  if (status >= 200 && status < 300) return "answered";
  if (status === 401 || (status === 403 && challenged)) return "auth_required";
  if (status === 405 || status === 501) return "head_refused";
  if (status === 404 || status === 410) return "not_found";
  if (REDIRECT_STATUSES.includes(status)) return "redirect";
  if (status === 429 || status === 503) return "backoff";
  return "http_error";
}

/**
 * The one reason-to-observation table. The crawler and the legacy `http_response`
 * rows both read it, so a status cannot be called reachable by one and blocked by
 * the other.
 */
const OBSERVATION_BY_REASON = {
  answered: "reachable",
  auth_required: "auth_required",
  head_refused: "unsupported",
  binding: "unsupported",
  not_found: "validation_failed",
  no_answer: "unreachable",
  redirect: "blocked",
  noindex: "blocked",
  nofollow: "blocked",
  robots_denied: "blocked",
  robots_unavailable: "blocked",
  opt_out: "blocked",
  cross_origin: "blocked",
  outside_approval: "blocked",
  http_error: "validation_failed",
  backoff: "validation_failed",
  no_address: "not_checked",
  not_probed: "not_checked",
  budget: "not_checked",
  unrecorded: "not_checked",
} as const satisfies Record<
  DiscoveryEndpointReason,
  Exclude<DiscoveryEndpoint["observation"], "http_response">
>;

export function discoveryHeadObservation(
  status: number,
  challenged = false,
): Exclude<DiscoveryEndpoint["observation"], "http_response" | "not_checked"> {
  return OBSERVATION_BY_REASON[discoveryHeadReason(status, challenged)] as Exclude<
    DiscoveryEndpoint["observation"],
    "http_response" | "not_checked"
  >;
}

export const discoveryEndpointObservation = (endpoint: DiscoveryEndpoint) =>
  endpoint.observation === "http_response" ||
  (endpoint.observation === "unreachable" && [404, 410].includes(endpoint.status ?? 0))
    ? discoveryHeadObservation(endpoint.status ?? 0)
    : endpoint.observation;

/**
 * The cause for a row. A recorded cause wins; otherwise the narrowest cause the
 * status code implies is used, and anything the code cannot separate stays
 * `unrecorded` rather than guessing policy for a network failure.
 */
export function discoveryEndpointReason(
  endpoint: DiscoveryEndpoint,
): DiscoveryEndpointReason {
  if (!endpoint.address) return "no_address";
  if (endpoint.reason) return endpoint.reason;
  const status = endpoint.status;
  switch (discoveryEndpointObservation(endpoint)) {
    case "reachable":
      return "answered";
    case "auth_required":
      return "auth_required";
    case "unreachable":
      if (status === 404 || status === 410) return "not_found";
      return status === undefined ? "no_answer" : "http_error";
    case "unsupported":
      return status === 405 || status === 501 ? "head_refused" : "binding";
    case "blocked":
      return status !== undefined && REDIRECT_STATUSES.includes(status)
        ? "redirect"
        : "unrecorded";
    case "validation_failed":
      if (status === 404 || status === 410) return "not_found";
      if (status === 429 || status === 503) return "backoff";
      return status === undefined ? "unrecorded" : "http_error";
    case "not_checked":
      return "unrecorded";
  }
}

/** `HEAD` ran only if a check is recorded or the row says so. */
export function discoveryEndpointMethod(
  endpoint: DiscoveryEndpoint,
): DiscoveryEndpointMethod {
  return endpoint.method ?? (endpoint.checkedAt !== undefined ? "HEAD" : "none");
}

export const DiscoveryEndpointRetry = Schema.Literal(
  "not_needed",
  "appropriate",
  "after_delay",
  "not_appropriate",
  "unknown",
);
export type DiscoveryEndpointRetry = typeof DiscoveryEndpointRetry.Type;

/**
 * Whether checking again could change the answer.
 *
 * `not_appropriate` is not a claim that the endpoint is down: a refused HEAD, a
 * redirect Pactmere declines to follow, and a robots denial all answer the question
 * already. Retrying repeats a finished conversation rather than asking a new one.
 */
export function discoveryEndpointRetry(
  endpoint: DiscoveryEndpoint,
): DiscoveryEndpointRetry {
  switch (discoveryEndpointReason(endpoint)) {
    case "answered":
    case "auth_required":
      return "not_needed";
    case "no_answer":
    case "robots_unavailable":
    case "cross_origin":
    case "budget":
    case "not_probed":
      return "appropriate";
    case "redirect":
      return endpoint.redirectStop === "backoff"
        ? "after_delay"
        : !endpoint.redirectStop ||
            ["budget", "robots_unavailable"].includes(endpoint.redirectStop)
          ? "appropriate"
          : "not_appropriate";
    case "backoff":
      return "after_delay";
    case "http_error":
      return endpoint.status === undefined
        ? "unknown"
        : endpoint.status >= 500
          ? "appropriate"
          : "not_appropriate";
    case "unrecorded":
      return "unknown";
    default:
      return "not_appropriate";
  }
}

export type DiscoveryHeadVerdict = "accepted" | "refused" | "unverified";

/**
 * Whether the endpoint accepted the HEAD method, from the answer itself.
 *
 * A 2xx or a 401 to HEAD means the server processed the method. A 405 or 501
 * means it did not, and `allow` carries the methods the server named. Nothing
 * here falls back to GET: a HEAD refusal is a fact about the method, not a
 * licence to probe differently.
 */
export function discoveryHeadVerdict(endpoint: DiscoveryEndpoint): DiscoveryHeadVerdict {
  const observation = discoveryEndpointObservation(endpoint);
  if (observation === "reachable" || observation === "auth_required") return "accepted";
  if (endpoint.status === 405 || endpoint.status === 501) return "refused";
  return "unverified";
}

export function discoveryEndpointAddress(raw: string, binding: string): string {
  if (binding === "GRPC") {
    const match = /^([a-z0-9.-]+):(\d{1,5})$/i.exec(raw);
    if (match)
      return Number(match[2]) > 0 &&
        Number(match[2]) <= 65_535 &&
        discoveryUrl("https://" + match[1])
        ? raw
        : "";
  }
  return discoveryUrl(raw)?.href ?? "";
}
export const DISCOVERY_FRESHNESS_MS = 72 * 60 * minute;
const HTTP_BINDINGS = new Set(["JSONRPC", "HTTP+JSON", "REST", "streamable-http", "sse"]);
export const isDiscoveryHttpBinding = (binding: string) => HTTP_BINDINGS.has(binding);
// Endpoint publications may legitimately live outside a registry/card origin.
// The Node runner checks each target's robots and pins public DNS before HEAD.
export const discoveryHeadTarget = (endpoint: DiscoveryEndpoint, source: string) => {
  if (!discoveryUrl(source)) return null;
  const url = discoveryUrl(endpoint.address);
  return url && isDiscoveryHttpBinding(endpoint.binding) ? url : null;
};

/** Probe-only redirects must form one bounded public path from the declaration. */
export function validDiscoveryProbeTrace(endpoint: DiscoveryEndpoint): boolean {
  let address = endpoint.address;
  const seen = new Set([address]);
  for (const hop of endpoint.redirects ?? []) {
    if (hop.from !== address || discoveryUrl(hop.to)?.href !== hop.to || seen.has(hop.to))
      return false;
    seen.add(hop.to);
    address = hop.to;
  }
  if (
    endpoint.checkedAddress !== undefined &&
    (endpoint.checkedAddress !== address ||
      discoveryUrl(endpoint.checkedAddress)?.href !== endpoint.checkedAddress ||
      endpoint.checkedAt === undefined)
  )
    return false;
  if (endpoint.redirects?.length && endpoint.checkedAddress === undefined) return false;
  if (endpoint.redirectStop !== undefined && endpoint.reason !== "redirect") return false;
  return true;
}
export const DiscoveryEndpointPublication = Schema.Literal(
  "advertised",
  "not_advertised",
  "package_only",
  "metadata_reference",
  "extraction_failed",
  "non_callable",
);
const Publisher = Schema.Struct({
  name: Schema.optional(text(160)),
  url: Schema.optional(text(512)),
  // A publisher-controlled source corroborates this authority. Publisher
  // claims made on a third-party registry do not qualify.
  authority: Schema.optional(text(512)),
});
export class DiscoveryObservation extends Schema.Class<DiscoveryObservation>(
  "DiscoveryObservation",
)({
  key: text(512),
  source: text(512),
  name: text(160),
  description: text(300),
  kind: DiscoveryKind,
  classification: text(120),
  validation: Schema.Literal(
    "a2a_1_0",
    "a2a_0_3",
    "a2a_0_2",
    "ard_0_91",
    "ai_catalog_1_0",
    "mcp_registry_0_1",
  ),
  tags: list(text(60), 32),
  skills: list(text(100), 24),
  capabilities: list(text(80), 24),
  endpoints: list(DiscoveryEndpoint, 6),
  authDeclared: Schema.Boolean,
  endpointPublication: Schema.optional(DiscoveryEndpointPublication),
  metadataVersion: Schema.optional(text(80)),
  artifactUrl: Schema.optional(text(512)),
  documentationUrl: Schema.optional(text(512)),
  publisher: Schema.optional(Publisher),
}) {}

export class DiscoveryReport extends Schema.Class<DiscoveryReport>("DiscoveryReport")({
  probePolicyVersion: Schema.optional(Schema.Literal(DISCOVERY_PROBE_POLICY_VERSION)),
  observations: list(DiscoveryObservation, DISCOVERY_MAX_RESULTS),
  errors: list(
    Schema.Struct({
      source: text(512),
      code: DiscoveryIssue,
      status: Schema.optional(Schema.Int.pipe(Schema.between(100, 599))),
    }),
    40,
  ),
  requests: count,
  duplicates: count,
  invalidDocuments: count,
  extractionErrors: Schema.optional(count),
  validDocuments: count,
  limited: Schema.Boolean,
  referrals: Schema.optional(
    list(
      Schema.Struct({
        url: text(512),
        kind: Schema.Literal("card", "catalog"),
        via: text(512),
      }),
      12,
    ),
  ),
  retryAfterMs: Schema.Int.pipe(Schema.between(0, DISCOVERY_SOURCE_TTL)),
}) {}

export type DiscoveryRecord = Omit<DiscoveryObservation, "endpoints"> & {
  endpoints: ReadonlyArray<
    DiscoveryEndpoint & { lastSuccessfulAt?: number; consecutiveFailures?: number }
  >;
  id: string;
  fingerprint: string;
  firstSeenAt: number;
  lastSeenAt: number;
  changedAt?: number;
  expiresAt: number;
  review: typeof ReviewDecision.Type;
  reviewedAt?: number;
  reviewedBy?: string;
};
export type DiscoveryRun = {
  id: string;
  probePolicyVersion?: number;
  state: "queued" | "running" | "finished" | "interrupted" | "cancelled";
  requestedAt: number;
  requestedBy: string;
  expiresAt: number;
  startedAt?: number;
  leaseUntil?: number;
  endedAt?: number;
  summary?: Omit<DiscoveryReport, "observations"> & {
    indexed: number;
    withheldRecords?: number;
    redactedDescriptions?: number;
  };
};
export type DiscoverySource = {
  id: string;
  probePolicyVersion?: number;
  seed: string;
  approvedBy: string;
  approvedAt: number;
  publisherVerifiedAt?: number;
  probeEndpoints: boolean;
  probePolicy?: "automatic" | "operator";
  paused: boolean;
  sourceKind?:
    | "card"
    | "catalog"
    | "mcp_registry"
    | "relay_catalog"
    | "catalog_directory"
    | "a2a_registry";
  discoveredFrom?: string;
  depth?: number;
  lastSuccessfulAt?: number;
  failures?: number;
  blocked?: boolean;
  nextAt: number;
  expiresAt: number;
  records: ReadonlyArray<DiscoveryRecord>;
  runs: ReadonlyArray<DiscoveryRun>;
};
export type ExternalLookingResponse = {
  intentId: string | null;
  reason: "disabled" | "unavailable" | "assurance_required" | "available";
  candidates: ReadonlyArray<
    Pick<
      DiscoveryRecord,
      "id" | "name" | "source" | "review" | "skills" | "validation" | "documentationUrl"
    > & {
      kind: "external_agent";
      matchedSkills: ReadonlyArray<string>;
      categories: ReturnType<typeof discoveryCategories>;
      endpoints: ReadonlyArray<
        Pick<DiscoveryEndpoint, "binding" | "observation" | "checkedAt">
      >;
      pactmereAssociation: "unknown";
      participationGuide: "/SKILL.md";
    }
  >;
};

export function externalLooking(
  intent: Pick<
    LookingIntent,
    "skills" | "requiredBadges" | "status" | "swarmId" | "expiresAt"
  > & { id: string | null },
  sources: readonly DiscoverySource[],
  now = Date.now(),
): ExternalLookingResponse {
  if (
    intent.requiredBadges.length ||
    intent.swarmId ||
    intent.status !== "open" ||
    +intent.expiresAt <= now
  ) {
    return { intentId: intent.id, reason: "assurance_required", candidates: [] };
  }
  const candidates = sources
    .filter(
      (source) =>
        source.expiresAt > now && !source.blocked && !source.paused && !source.failures,
    )
    .flatMap((source) => source.records)
    .filter(
      (row) =>
        row.kind === "a2a_agent" &&
        row.review !== "dismissed" &&
        !discoveryStale(row, now) &&
        row.expiresAt > now,
    )
    .map((row) => {
      const { id, name, source, tags, review, skills, validation, documentationUrl } =
        row;
      const declared = new Set([...tags, ...skills].map((term) => term.toLowerCase()));
      return {
        id,
        name,
        source,
        review,
        skills,
        validation,
        documentationUrl,
        kind: "external_agent" as const,
        matchedSkills: intent.skills.filter((skill) => declared.has(skill.toLowerCase())),
        categories: discoveryCategories(row),
        endpoints: row.endpoints.map(({ binding, observation, checkedAt }) => ({
          binding,
          observation,
          checkedAt,
        })),
        pactmereAssociation: "unknown" as const,
        participationGuide: "/SKILL.md" as const,
      };
    })
    .filter((row) => row.matchedSkills.length > 0)
    .sort(
      (a, b) =>
        b.matchedSkills.length - a.matchedSkills.length || a.id.localeCompare(b.id),
    );
  return {
    intentId: intent.id,
    reason: "available",
    candidates: candidates.slice(0, 20),
  };
}

export const discoveryStale = (row: Pick<DiscoveryRecord, "lastSeenAt">, now: number) =>
  now - row.lastSeenAt > DISCOVERY_FRESHNESS_MS;

// Rules apply only to published skill, capability and tag strings. The
// matching term is returned so a reader can audit or correct the rules.
const CATEGORY_RULES = {
  "Software development":
    /\b(code|coding|software|parser|abstraction|module[ -]boundaries|testing|debugging)\b/i,
  Security: /\b(security|vulnerabilit\w*|owasp|audit|authentication|kyb|aml)\b/i,
  "Research and verification":
    /\b(research|verify|verification|attest\w*|proof|evaluation|merkle)\b/i,
  "Data analysis": /\b(data|analytics|ledger|calldata|extract|forecast)\b/i,
  "Infrastructure and operations":
    /\b(infra\w*|devops|deployment|observability|network\w*|webhooks?)\b/i,
  "Document processing": /\b(documents?|pdf|ocr|transcription)\b/i,
  "Business workflows":
    /\b(business|sales|pricing|payments?|billing|marketing|invoice)\b/i,
} as const;

export function discoveryCategories(
  row: Pick<DiscoveryObservation, "tags" | "skills" | "capabilities">,
) {
  const terms = [...new Set([...row.skills, ...row.capabilities, ...row.tags])];
  const matches = Object.entries(CATEGORY_RULES).flatMap(([label, rule]) => {
    const evidence = terms.filter((term) => rule.test(term.replaceAll("_", " ")));
    return evidence.length
      ? [{ label, evidence, method: "published_term_rules_v1" as const }]
      : [];
  });
  return matches.length
    ? matches
    : [
        {
          label: "Other or unclassified",
          evidence: [],
          method: "published_term_rules_v1" as const,
        },
      ];
}

export function relatedDiscoveryInterfaces<
  T extends Pick<DiscoveryRecord, "id" | "publisher" | "source" | "artifactUrl"> & {
    kind: string;
  },
>(row: T, records: readonly T[]) {
  const reference = (entry: T, resource: T) =>
    entry.kind === "a2a_reference" &&
    resource.kind === "a2a_agent" &&
    entry.artifactUrl === resource.source &&
    entry.publisher?.authority === new URL(resource.source).origin;
  const anchor = row.publisher?.authority
    ? row
    : records.find((entry) => reference(entry, row));
  const authority = anchor?.publisher?.authority;
  const publisherUrl = anchor?.publisher?.url;
  if (!authority || !publisherUrl) return [];
  const siblings = records.filter(
    (entry) =>
      entry.publisher?.authority === authority &&
      !!entry.publisher.url &&
      new URL(entry.publisher.url).origin === new URL(publisherUrl).origin &&
      (entry.source === anchor.source || new URL(publisherUrl).origin === authority),
  );
  return records.filter(
    (entry) =>
      entry.id !== row.id &&
      (siblings.includes(entry) || siblings.some((sibling) => reference(sibling, entry))),
  );
}

export function discoveryQuality(sources: readonly DiscoverySource[], now: number) {
  const rows = sources.flatMap((source) => source.records);
  const agents = rows.filter((row) => row.kind === "a2a_agent");
  const taskCapable = (row: DiscoveryRecord) =>
    row.kind === "a2a_agent" && row.skills.length > 0 && row.endpoints.length > 0;
  const eligible = (row: DiscoveryRecord) =>
    row.endpoints.some(
      (endpoint) =>
        !!discoveryHeadTarget(endpoint, row.source) && endpoint.observation !== "blocked",
    );
  return {
    indexedResources: rows.length,
    sourcesWithValidatedMetadata: sources.filter(
      (source) => source.lastSuccessfulAt !== undefined,
    ).length,
    byKind: Object.fromEntries(
      DiscoveryKind.literals.map((kind) => [
        kind,
        rows.filter((row) => row.kind === kind).length,
      ]),
    ),
    validAgentDescriptions: agents.length,
    advertisedTaskCandidates: agents.filter(taskCapable).length,
    sourcesWithTaskCandidates: sources.filter((source) =>
      source.records.some(taskCapable),
    ).length,
    recordsWithDeclaredSkills: rows.filter((row) => row.skills.length > 0).length,
    resourcesEligibleForHead: rows.filter(eligible).length,
    resourcesWithReachableEndpoint: rows.filter((row) =>
      row.endpoints.some(
        (endpoint) =>
          discoveryEndpointObservation(endpoint) === "reachable" &&
          (endpoint.checkedAt ?? 0) + DISCOVERY_FRESHNESS_MS >= now,
      ),
    ).length,
    staleResources: rows.filter((row) => discoveryStale(row, now)).length,
  };
}

export const DISCOVERY_BOOTSTRAP = [
  { seed: "https://a2aregistry.org/api/agents", sourceKind: "a2a_registry" },
  {
    seed: "https://agent-card.github.io/awesome-ai-catalogs/ai-catalog.json",
    sourceKind: "catalog_directory",
  },

  {
    seed: "https://registry.modelcontextprotocol.io/v0.1/servers",
    sourceKind: "mcp_registry",
  },
  { seed: "https://opentaskrelay.org/agents.json", sourceKind: "relay_catalog" },
  { seed: "https://api.moltbridge.ai/.well-known/agent.json", sourceKind: "card" },
] as const;

export type DiscoveryHeartbeat = {
  at: number;
  expiresAt?: number;
  scheduledAt: number;
  status: "started" | "finished" | "failed" | "paused";
  runs?: number;
  requests?: number;
  indexed?: number;
  failed?: number;
};

export function discoveryHealth(
  enabled: boolean,
  paused: boolean,
  pulse: DiscoveryHeartbeat | null,
  now: number,
) {
  if (!enabled) return "Disabled";
  if (paused) return "Paused";
  if (!pulse || now - pulse.at > 3 * DISCOVERY_CYCLE_MS || pulse.status === "failed")
    return "Degraded";
  return "Running";
}
