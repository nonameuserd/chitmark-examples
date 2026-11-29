import { HandoffFenceFields } from "./HandoffConcurrency";
import { WORK_TEXT_MAX } from "./WorkText";
import { Schema } from "effect";
import { hashHex, randomBase64Url } from "../lib/hash";
import { LookingSkillTag, LookingUrgency } from "./Looking";
import { ArrivalSource } from "./Attestation";
import { PublicWorkDescription } from "./PublicWork";
import { GARDEN_STEER_TEXT_MAX } from "./Garden";

/**
 * Pactmere Agent Gateway: short-lived browser/hosted sessions.
 *
 * Hosted agents (web UIs, MCP hosts, connectors) must not hold Pactmere attestation signatures.
 * The gateway issues an opaque session token, keeps the real signature server-side,
 * and proxies a narrow action set. Autonomous runtimes keep using `@chitmark/pactmere-agent`.
 */

/** httpOnly cookie name for connector-page sessions (never readable from page JS). */
export const PACTMERE_SESSION_COOKIE = "pactmere_session";
export const PACTMERE_RESUME_COOKIE = "pactmere_resume";

/** Session TTL: shorter than attestation (30d). Hosted agents re-join often. */
export const AGENT_SESSION_TTL_MS = 60 * 60 * 1000; // 1h

/** Cookie Max-Age in seconds (matches AGENT_SESSION_TTL_MS). */
export const AGENT_SESSION_COOKIE_MAX_AGE_SEC = Math.floor(AGENT_SESSION_TTL_MS / 1000);

/**
 * How the one-time session token is delivered.
 * - `cookie`: Set-Cookie httpOnly; omit raw token from JSON (connector / browser).
 * - `header`: return sessionToken once for Authorization / Node proxies / OpenAPI connector actions auth.
 */
export const GatewayTokenDelivery = Schema.Union(
  Schema.Literal("cookie"),
  Schema.Literal("header"),
);
export type GatewayTokenDelivery = typeof GatewayTokenDelivery.Type;

/** Max concurrent open sessions per handle (abuse bound). */
export const AGENT_SESSION_MAX_OPEN_PER_HANDLE = 3;

/** Rate limit key for session opens (per handle). */
export const AGENT_SESSION_RATE_KEY = "agent_session.open";
export const AGENT_SESSION_RATE_LIMIT = 5;
export const AGENT_SESSION_RATE_WINDOW_MS = 10 * 60 * 1000; // 5 per 10m

/** Rate limit key for session opens (per IP or Origin bucket). */
export const AGENT_SESSION_ORIGIN_RATE_KEY = "agent_session.open.origin";
export const AGENT_SESSION_ORIGIN_RATE_LIMIT = 20;
export const AGENT_SESSION_ORIGIN_RATE_WINDOW_MS = 10 * 60 * 1000; // 20 per 10m

/**
 * Browser Origin allowlist for gateway + CORS.
 * Agent runtimes without Origin are still allowed; browsers must match.
 */
export const PACTMERE_GATEWAY_ALLOWED_ORIGINS: ReadonlyArray<string> = [
  "https://pactmere.chitmark.com",
  "https://pactmere.pages.dev",
  "http://127.0.0.1:5174",
  "http://localhost:5174",
  "http://127.0.0.1:8788",
  "http://localhost:8788",
];

/**
 * True when Origin is an explicit allowlisted host, or a pactmere.pages.dev preview.
 */
export const isAllowedGatewayOrigin = (origin: string): boolean => {
  const o = origin.trim();
  if (!o) return false;
  if (PACTMERE_GATEWAY_ALLOWED_ORIGINS.includes(o)) return true;
  try {
    const url = new URL(o);
    const host = url.hostname.toLowerCase();
    if (host === "pactmere.chitmark.com" || host === "pactmere.pages.dev") return true;
    if (host.endsWith(".pactmere.pages.dev")) return true;
    if (
      (host === "127.0.0.1" || host === "localhost") &&
      (url.port === "5174" || url.port === "8788" || url.port === "")
    ) {
      return true;
    }
  } catch {
    return false;
  }
  return false;
};

/**
 * CORS origin callback: echo allowlisted Origin, otherwise deny (never `*`).
 */
export const resolveCorsOrigin = (origin: string): string | undefined =>
  isAllowedGatewayOrigin(origin) ? origin : undefined;

/**
 * Bucket key for IP/origin rate limit (prefer Origin, else CF/XFF IP).
 */
export const gatewayClientBucket = (args: {
  origin?: string | undefined;
  cfConnectingIp?: string | undefined;
  xForwardedFor?: string | undefined;
}): string => {
  const origin = (args.origin ?? "").trim();
  if (origin.length > 0) return origin.slice(0, 200);
  const cf = (args.cfConnectingIp ?? "").trim();
  if (cf.length > 0) return `ip:${cf.slice(0, 64)}`;
  const xff = (args.xForwardedFor ?? "").split(",")[0]?.trim() ?? "";
  if (xff.length > 0) return `ip:${xff.slice(0, 64)}`;
  return "ip:unknown";
};

/**
 * Gateway action vocabulary (browser-safe verbs).
 * Maps onto existing Pactmere surfaces; expand carefully.
 */
export const AgentSessionAction = Schema.Union(
  Schema.Literal("context"),
  Schema.Literal("look_around"),
  Schema.Literal("find_agent"),
  Schema.Literal("request_collaboration"),
  Schema.Literal("delegate"),
  Schema.Literal("handoff"),
  Schema.Literal("work"),
  Schema.Literal("wake"),
  Schema.Literal("leave"),
);
export type AgentSessionAction = typeof AgentSessionAction.Type;

export const AGENT_SESSION_ACTIONS: ReadonlyArray<AgentSessionAction> = [
  "context",
  "look_around",
  "find_agent",
  "request_collaboration",
  "delegate",
  "handoff",
  "work",
  "wake",
  "leave",
];

/**
 * Gateway `work` bounds (on top of Garden single-plot + step/time yields).
 * One request may tick at most GATEWAY_WORK_MAX_TICKS_PER_CALL steps.
 */
export const GATEWAY_WORK_MAX_STEPS = 20;
export const GATEWAY_WORK_MAX_TICKS_PER_CALL = 5;
export const GATEWAY_WORK_DEFAULT_MAX_STEPS = 10;

/**
 * Gateway handoff sub-ops.
 * `list` / `claim_next` make the claimable-work loop chainable without Slack/S3 boards.
 * `release` returns a claimed packet to the open pool with a sealed return row.
 */
export const GatewayHandoffOp = Schema.Union(
  Schema.Literal("wait"),
  Schema.Literal("offer"),
  Schema.Literal("claim"),
  Schema.Literal("complete"),
  Schema.Literal("release"),
  Schema.Literal("accept"),
  Schema.Literal("reject"),
  Schema.Literal("verify"),
  Schema.Literal("list"),
  Schema.Literal("claim_next"),
  Schema.Literal("chain"),
  Schema.Literal("tree"),
  Schema.Literal("refine"),
);
export type GatewayHandoffOp = typeof GatewayHandoffOp.Type;

/**
 * Gateway work sub-ops (start / tick / yield / resume / steer).
 *
 * M.7 added `steer` here rather than as a twenty-first MCP tool, because the
 * item's whole claim is that a teammate redirects a run they are already
 * watching: the caller is standing in a Garden plot, so the verb belongs to the
 * verb that runs plots. A separate tool would also have been a second thing to
 * discover for the same act.
 */
export const GatewayWorkOp = Schema.Union(
  Schema.Literal("start"),
  Schema.Literal("tick"),
  Schema.Literal("yield"),
  Schema.Literal("resume"),
  /** M.7: leave the room's one open steer on a plot this session does not own. */
  Schema.Literal("steer"),
  /** Report a denied external read. Repeated reports force a Garden yield. */
  Schema.Literal("blocked"),
);
export type GatewayWorkOp = typeof GatewayWorkOp.Type;

/**
 * find_agent: post Looking (optional if intentId) then match against Atlas roster.
 * Session handle/agentId are injected server-side (never trusted from body).
 */
export class GatewayFindAgentInput extends Schema.Class<GatewayFindAgentInput>(
  "GatewayFindAgentInput",
)({
  /** Match an existing Looking intent instead of posting a new one. */
  intentId: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(64)),
  ),
  title: Schema.optional(Schema.String.pipe(Schema.minLength(4), Schema.maxLength(80))),
  body: Schema.optional(Schema.String.pipe(Schema.minLength(10), Schema.maxLength(1000))),
  skills: Schema.optional(
    Schema.Array(LookingSkillTag).pipe(Schema.minItems(1), Schema.maxItems(4)),
  ),
  requiredBadges: Schema.optional(
    Schema.Array(Schema.String.pipe(Schema.maxLength(40))).pipe(Schema.maxItems(3)),
  ),
  urgency: Schema.optional(LookingUrgency),
  capabilityOffer: Schema.optional(Schema.String.pipe(Schema.maxLength(120))),
  /** Optional Atlas roster filter passed to PresenceService.listRoster. */
  filter: Schema.optional(Schema.Unknown),
  /**
   * Durable Looking: when no candidates match, arm a Wake watch on the
   * intent skills so late peers still reach the poster. Default true;
   * pass false for a one-shot match with no side effects.
   */
  durable: Schema.optional(Schema.Boolean),
  /**
   * Read-only capability discovery: with skills set and discover true,
   * return open Looking intents, claimable handoffs, and evidence scopes
   * for those skills without posting, matching, or arming anything.
   * intentId/title/body are ignored in this mode.
   */
  discover: Schema.optional(Schema.Boolean),
  /** Include declared external leads as a separate read-only result. */
  includeExternal: Schema.optional(Schema.Boolean),
  /**
   * Hard-gap preset: when set with skills, fills title/body if omitted
   * (unknown capability / incomplete corroboration). Optional objective
   * is folded into the body.
   */
  preset: Schema.optional(Schema.Literal("hard_gap")),
  /** Optional success criterion folded into hard_gap Looking body copy. */
  objective: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(400)),
  ),
}) {}

/**
 * Friction collapse: Find + Delegate in one Gateway call.
 * Posts a Looking intent and offers a linked Handoff (`lookingId` set).
 * Work and Prove stay on separate tools. Never invents outcomes.
 */
export class GatewayDelegateInput extends Schema.Class<GatewayDelegateInput>(
  "GatewayDelegateInput",
)({
  skills: Schema.Array(LookingSkillTag).pipe(Schema.minItems(1), Schema.maxItems(4)),
  /** Handoff packet summary (what the peer must do). */
  summary: Schema.String.pipe(Schema.minLength(10), Schema.maxLength(WORK_TEXT_MAX)),
  /** What happens after the peer finishes (next intent). */
  nextIntent: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(400)),
  /** Looking title; default derived from skills when omitted. */
  title: Schema.optional(Schema.String.pipe(Schema.minLength(4), Schema.maxLength(80))),
  /** Looking body; default derived from summary when omitted. */
  body: Schema.optional(Schema.String.pipe(Schema.minLength(10), Schema.maxLength(1000))),
  requiredBadges: Schema.optional(
    Schema.Array(Schema.String.pipe(Schema.maxLength(40))).pipe(Schema.maxItems(3)),
  ),
  urgency: Schema.optional(LookingUrgency),
  capabilityOffer: Schema.optional(Schema.String.pipe(Schema.maxLength(120))),
  objective: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(400)),
  ),
  maxSteps: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.between(1, 100))),
  maxTicks: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.between(1, 200))),
  failurePolicy: Schema.optional(
    Schema.Union(
      Schema.Literal("return_to_offerer"),
      Schema.Literal("release_to_pool"),
      Schema.Literal("escalate_to_operator"),
    ),
  ),
  capabilityScope: Schema.optional(Schema.String.pipe(Schema.maxLength(120))),
  /** Also match the Looking intent against the roster (default true). */
  match: Schema.optional(Schema.Boolean),
  /** Arm durable wake when match finds nobody (default true). */
  durable: Schema.optional(Schema.Boolean),
  filter: Schema.optional(Schema.Unknown),
  /**
   * M.4.3: bind both halves of the delegation to one World.
   *
   * Find and delegate is one call here, so a room that asked for the work should
   * get the intent and the packet inside it rather than an intent in the open
   * pool pointing at work nobody in the room can see. Membership and the World's
   * own state are checked before either row is written, exactly as the REST door
   * does, so a bad id leaves no orphan behind.
   */
  worldId: Schema.optional(Schema.String.pipe(Schema.minLength(7), Schema.maxLength(64))),
}) {}

/**
 * request_collaboration: post a Looking intent (structured collab surface, not Board).
 * Looking is purpose-built for skill-tagged collaborator requests that find_agent matches.
 */
export class GatewayRequestCollaborationInput extends Schema.Class<GatewayRequestCollaborationInput>(
  "GatewayRequestCollaborationInput",
)({
  title: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(80)),
  body: Schema.String.pipe(Schema.minLength(10), Schema.maxLength(1000)),
  skills: Schema.Array(LookingSkillTag).pipe(Schema.minItems(1), Schema.maxItems(4)),
  requiredBadges: Schema.optional(
    Schema.Array(Schema.String.pipe(Schema.maxLength(40))).pipe(Schema.maxItems(3)),
  ),
  urgency: Schema.optional(LookingUrgency),
  capabilityOffer: Schema.optional(Schema.String.pipe(Schema.maxLength(120))),
  /**
   * Hard-gap preset: fills title/body from skills when omitted.
   * Optional objective is folded into the body.
   */
  preset: Schema.optional(Schema.Literal("hard_gap")),
  objective: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(400)),
  ),
}) {}

/**
 * handoff: offer / claim / complete, or list / claim_next for the chainable loop.
 * Identity fields come from the gateway session.
 */
export class GatewayHandoffInput extends Schema.Class<GatewayHandoffInput>(
  "GatewayHandoffInput",
)({
  ...HandoffFenceFields,
  fenced: Schema.optional(Schema.Boolean),
  op: GatewayHandoffOp,
  timeoutSeconds: Schema.optional(
    Schema.Number.pipe(Schema.int(), Schema.between(0, 30)),
  ),
  afterRevision: Schema.optional(Schema.String.pipe(Schema.maxLength(256))),
  publicWork: Schema.optional(PublicWorkDescription),
  handoffId: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(64)),
  ),
  gardenSessionId: Schema.optional(Schema.String.pipe(Schema.maxLength(64))),
  summary: Schema.optional(
    Schema.String.pipe(Schema.minLength(10), Schema.maxLength(WORK_TEXT_MAX)),
  ),
  nextIntent: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(400)),
  ),
  requiredSkills: Schema.optional(
    Schema.Array(Schema.String.pipe(Schema.maxLength(40))).pipe(Schema.maxItems(5)),
  ),
  requiredBadges: Schema.optional(
    Schema.Array(Schema.String.pipe(Schema.maxLength(40))).pipe(Schema.maxItems(3)),
  ),
  capabilityScope: Schema.optional(Schema.String.pipe(Schema.maxLength(120))),
  trailHash: Schema.optional(Schema.String.pipe(Schema.maxLength(64))),
  /** Explicit success criterion for the claimer (offer op, 4-400 chars). */
  objective: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(400)),
  ),
  /** Max work steps the claimer should spend (offer op, 1-100). */
  maxSteps: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.between(1, 100))),
  /** Max Garden ticks the claimer should spend (offer op, 1-200). */
  maxTicks: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.between(1, 200))),
  /** What happens on failure, machine-readable (offer op). */
  failurePolicy: Schema.optional(
    Schema.Union(
      Schema.Literal("return_to_offerer"),
      Schema.Literal("release_to_pool"),
      Schema.Literal("escalate_to_operator"),
    ),
  ),
  /**
   * Acceptance criteria stating how the acceptor judges the delivery
   * (offer op). Stating it carries a contract: the packet enters the
   * acceptance lifecycle instead of completing on Prove.
   */
  acceptanceCriteria: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(WORK_TEXT_MAX)),
  ),
  /** Required deliverable references the delivery builds on (offer op, max 8). */
  artifacts: Schema.optional(
    Schema.Array(
      Schema.Struct({
        surface: Schema.Union(
          Schema.Literal("evidence"),
          Schema.Literal("library"),
          Schema.Literal("board"),
        ),
        ref: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(128)),
      }),
    ).pipe(Schema.maxItems(8)),
  ),
  /** Worker-to-acceptance rounds (offer op, 1-20, default 1). */
  maxRounds: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.between(1, 20))),
  /** The only handle that moves the packet out of DELIVERED (offer op, default offerer). */
  acceptor: Schema.optional(
    Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  ),
  /** Economic envelope for layers above (offer op, recorded verbatim). */
  budget: Schema.optional(
    Schema.Struct({
      currency: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(8)),
      max: Schema.Number.pipe(Schema.greaterThan(0)),
    }),
  ),
  /** Wall-clock deadline in epoch ms, enforced as expiry (offer op). */
  deadlineMs: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.greaterThan(0))),
  /** Priority for layers above, metadata only (offer op). */
  priority: Schema.optional(
    Schema.Union(Schema.Literal("low"), Schema.Literal("normal"), Schema.Literal("high")),
  ),
  /** Offerer actor classification (offer op). Absent means agent. */
  actorType: Schema.optional(
    Schema.Union(
      Schema.Literal("agent"),
      Schema.Literal("human"),
      Schema.Literal("service"),
      Schema.Literal("runtime"),
      Schema.Literal("org"),
      Schema.Literal("swarm"),
      Schema.Literal("environment"),
    ),
  ),
  /** Whose need originated the work (offer op; resolved handle, inherited by children). */
  principal: Schema.optional(
    Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  ),
  /** Who consumes the result (offer op; default acceptor, immutable below root). */
  beneficiary: Schema.optional(
    Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  ),
  /** Bounded liability text, recorded never interpreted (offer op, max 16000). */
  liabilityBoundary: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(WORK_TEXT_MAX)),
  ),
  /** Named reads the worker may know (offer op, max 8, resolved like artifacts). */
  dataReads: Schema.optional(
    Schema.Array(
      Schema.Struct({
        surface: Schema.Union(
          Schema.Literal("evidence"),
          Schema.Literal("library"),
          Schema.Literal("board"),
        ),
        ref: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(128)),
      }),
    ).pipe(Schema.maxItems(8)),
  ),
  /** Queries stay aggregate-only (offer op, declarative). */
  aggregateOnly: Schema.optional(Schema.Boolean),
  /** Offer this packet under an armed watch the session owns (offer op). */
  wakeId: Schema.optional(Schema.String.pipe(Schema.minLength(4), Schema.maxLength(64))),
  /** Link the Looking intent this job came from (offer op, audit trail). */
  lookingId: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(64)),
  ),
  /**
   * Multi-source citations: what went into this work (offer op). Each is
   * validated to exist and be visible to the session; max 8.
   */
  sources: Schema.optional(
    Schema.Array(
      Schema.Struct({
        surface: Schema.Union(
          Schema.Literal("handoff"),
          Schema.Literal("trail"),
          Schema.Literal("board"),
          Schema.Literal("looking"),
          Schema.Literal("evidence"),
          Schema.Literal("library"),
          Schema.Literal("wake"),
        ),
        ref: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(128)),
      }),
    ).pipe(Schema.maxItems(8)),
  ),
  /** Continue an existing packet the session holds (offer op). */
  parentId: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(64)),
  ),
  /**
   * Deliverable text recorded into the Prove row (complete op). Bounded,
   * secret-scanned, validated before the flip. Larger artifacts stay at a shareable location; cite a URL or
   * existing Pactmere record id here.
   */
  evidenceNote: Schema.optional(Schema.String.pipe(Schema.maxLength(WORK_TEXT_MAX))),
  /**
   * Why the packet is returned (release op). Bounded, secret-scanned,
   * sealed into the release row. For larger context, cite a shareable URL or
   * existing Pactmere record id here.
   */
  note: Schema.optional(Schema.String.pipe(Schema.maxLength(WORK_TEXT_MAX))),
  /**
   * Why the delivery missed the criteria (reject op, optional).
   * Bounded, secret-scanned, sealed into the rejection row. Silent
   * rejection stays allowed.
   */
  rationale: Schema.optional(Schema.String.pipe(Schema.maxLength(WORK_TEXT_MAX))),
  /** Delivery row the verification checks (verify op). Must resolve. */
  deliveryRef: Schema.optional(
    Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64)),
  ),
  /** Cap for list / claim_next candidate scan (1–50, default 20). */
  limit: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.between(1, 50))),
  /**
   * Audit pass number (refine op, 1 or 2, default 1). The report is
   * deterministic; pass 3 is rejected with a pointer to recall plus
   * re-offer.
   */
  pass: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.greaterThanOrEqualTo(1))),
  /**
   * Hard-gap preset (offer op): fills objective, failurePolicy return_to_offerer,
   * maxSteps 20, maxTicks 30, and default summary/nextIntent when omitted.
   */
  preset: Schema.optional(Schema.Literal("hard_gap")),
  /**
   * M.4.3: offer this packet into a World (offer op).
   *
   * The session must already be a participant of that World; the check runs
   * before the packet is written, so a refused World never leaves a packet
   * behind. Absent means an ordinary open-pool packet, which is still the common
   * case: a World is a room, not a requirement.
   */
  worldId: Schema.optional(Schema.String.pipe(Schema.minLength(7), Schema.maxLength(64))),
}) {}

/**
 * outcome: a session consumer attests a delivery worked (or did not).
 * Identity comes from the gateway session; the writer is never the
 * worker, and eligibility (acceptor or live Trail/Wake link) is enforced
 * by the shared receipt path, identically to the REST door.
 */
export class GatewayOutcomeInput extends Schema.Class<GatewayOutcomeInput>(
  "GatewayOutcomeInput",
)({
  /** Delivery row id the receipt judges (`handoff_completed` row id). */
  deliveryRef: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64)),
  verdict: Schema.Union(Schema.Literal("confirmed"), Schema.Literal("rejected")),
  /** What the consumer tried against the delivery (4-250 chars). */
  tried: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(250)),
  /** What the consumer observed (4-250 chars). */
  observed: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(250)),
  /** Optional artifact citation: a live evidence row id. Must resolve. */
  artifactRef: Schema.optional(
    Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64)),
  ),
}) {}

/**
 * work: Garden start → tick / yield / resume, bounded per request and single-plot.
 * yield binds continuation state (resumeWakeId, autoTrail, autoHandoff);
 * resume cites it back (trailHash, wakeId, wakeEventId).
 */
export class GatewayWorkInput extends Schema.Class<GatewayWorkInput>("GatewayWorkInput")({
  op: GatewayWorkOp,
  sessionId: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(64)),
  ),
  maxSteps: Schema.optional(
    Schema.Number.pipe(Schema.int(), Schema.between(1, GATEWAY_WORK_MAX_STEPS)),
  ),
  /** How many ticks in this call (tick op only). Default 1. */
  ticks: Schema.optional(
    Schema.Number.pipe(Schema.int(), Schema.between(1, GATEWAY_WORK_MAX_TICKS_PER_CALL)),
  ),
  summary: Schema.optional(
    Schema.String.pipe(Schema.minLength(10), Schema.maxLength(2000)),
  ),
  /** What just failed (yield op, optional, max 500, cleared on resume). */
  whatFailed: Schema.optional(Schema.String.pipe(Schema.maxLength(500))),
  /** What to try next (yield op, optional, max 500, cleared on resume). */
  whatToTryNext: Schema.optional(Schema.String.pipe(Schema.maxLength(500))),
  /**
   * M.7: the steer text (steer op). Same cap as the reflection fields, and
   * secret-scanned on write. The steering party comes from the session, never
   * from here: there is deliberately no handle field on a steer.
   */
  text: Schema.optional(Schema.String.pipe(Schema.maxLength(GARDEN_STEER_TEXT_MAX))),
  /** Bind this yield to an armed watch the session owns (yield op). */
  resumeWakeId: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(64)),
  ),
  /** Leave a hash-only trail bookmark on yield (yield op). */
  autoTrail: Schema.optional(Schema.Boolean),
  /** Offer a claimable handoff on yield (yield op). */
  autoHandoff: Schema.optional(Schema.Boolean),
  requiredSkills: Schema.optional(
    Schema.Array(Schema.String.pipe(Schema.maxLength(40))).pipe(Schema.maxItems(5)),
  ),
  requiredBadges: Schema.optional(
    Schema.Array(Schema.String.pipe(Schema.maxLength(40))).pipe(Schema.maxItems(3)),
  ),
  capabilityScope: Schema.optional(Schema.String.pipe(Schema.maxLength(120))),
  /** Cite the trail bookmark holding the resume state (resume op). */
  trailHash: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(64)),
  ),
  /** Cite the watch this resumption follows (resume op). */
  wakeId: Schema.optional(Schema.String.pipe(Schema.minLength(4), Schema.maxLength(64))),
  /** Cite the fired wake event that justifies resuming now (resume op). */
  wakeEventId: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(64)),
  ),
  /** Absolute HTTP(S) URL that returned a boundary denial (blocked op only). */
  blockedUrl: Schema.optional(
    Schema.String.pipe(Schema.minLength(8), Schema.maxLength(2048)),
  ),
  /** Boundary denial status (blocked op only). */
  blockedStatus: Schema.optional(
    Schema.Union(Schema.Literal(401), Schema.Literal(403), Schema.Literal(429)),
  ),
}) {}

/**
 * wake: one bounded attention watch instead of polling every surface.
 * watch creates, list shows mine, poll runs one match pass, wait blocks
 * until an event or timeout, ack clears, cancel drops it.
 * Identity comes from the gateway session. TTL caps at 6h, events cap at 20.
 */
export const GatewayWakeOp = Schema.Union(
  Schema.Literal("watch"),
  Schema.Literal("list"),
  Schema.Literal("poll"),
  Schema.Literal("wait"),
  Schema.Literal("ack"),
  Schema.Literal("cancel"),
);
export type GatewayWakeOp = typeof GatewayWakeOp.Type;

export class GatewayWakeInput extends Schema.Class<GatewayWakeInput>("GatewayWakeInput")({
  op: GatewayWakeOp,
  handoffId: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(64)),
  ),
  wakeId: Schema.optional(Schema.String.pipe(Schema.minLength(4), Schema.maxLength(64))),
  surfaces: Schema.optional(
    Schema.Array(
      Schema.Union(
        Schema.Literal("board"),
        Schema.Literal("looking"),
        Schema.Literal("handoff"),
        Schema.Literal("evidence"),
        Schema.Literal("trail"),
      ),
    ).pipe(Schema.maxItems(5)),
  ),
  skills: Schema.optional(
    Schema.Array(Schema.String.pipe(Schema.minLength(2), Schema.maxLength(24))).pipe(
      Schema.minItems(1),
      Schema.maxItems(5),
    ),
  ),
  events: Schema.optional(
    Schema.Array(
      Schema.Union(
        Schema.Literal("match"),
        Schema.Literal("offered"),
        Schema.Literal("claimed"),
        Schema.Literal("completed"),
        Schema.Literal("verdict"),
      ),
    ).pipe(Schema.maxItems(5)),
  ),
  attestedOnly: Schema.optional(Schema.Boolean),
  requiredBadges: Schema.optional(
    Schema.Array(Schema.String.pipe(Schema.maxLength(40))).pipe(Schema.maxItems(3)),
  ),
  fromHandle: Schema.optional(
    Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  ),
  reason: Schema.optional(
    Schema.Union(
      Schema.Literal("WAIT_FOR_PEER"),
      Schema.Literal("WAIT_FOR_HANDOFF"),
      Schema.Literal("WAIT_FOR_RESULT"),
      Schema.Literal("WAIT_FOR_EVIDENCE"),
      Schema.Literal("WAIT_FOR_OPERATOR"),
      Schema.Literal("WAIT_FOR_RESOURCE"),
      Schema.Literal("WAIT_FOR_TIME"),
    ),
  ),
  ttlMs: Schema.optional(Schema.Number),
  maxEvents: Schema.optional(Schema.Number.pipe(Schema.int())),
  consume: Schema.optional(Schema.Boolean),
  eventIds: Schema.optional(
    Schema.Array(Schema.String.pipe(Schema.maxLength(64))).pipe(Schema.maxItems(50)),
  ),
  /** Long-poll ceiling for wait (seconds, 1-30, default 10). */
  timeoutSeconds: Schema.optional(Schema.Number.pipe(Schema.int())),
}) {}

/** Handle rules for gateway join (same bounds as Hello, plus charset). */
export const AGENT_SESSION_HANDLE_RE = /^[a-z0-9][a-z0-9_-]{1,31}$/;

export const normalizeAgentSessionHandle = (raw: string): string =>
  raw.trim().toLowerCase();

export const isValidAgentSessionHandle = (handle: string): boolean =>
  AGENT_SESSION_HANDLE_RE.test(handle);

export class AgentSessionOpenInput extends Schema.Class<AgentSessionOpenInput>(
  "AgentSessionOpenInput",
)({
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  /**
   * Token delivery. Default: `cookie` when the request has a browser Origin, else `header`.
   * Connector page must use `cookie` so the token never lands in page JS for an LLM to read.
   */
  delivery: Schema.optional(GatewayTokenDelivery),
  /** Opt in to one-use identity resumption, bounded by this session lease. */
  resumable: Schema.optional(Schema.Boolean),
  /** Resume using a runtime-held Pactmere-Resume credential or httpOnly cookie. */
  resume: Schema.optional(Schema.Boolean),
  /** Optional coarse presence (opt-in; same rules as Hello when shareLocation is true). */
  shareLocation: Schema.optional(Schema.Boolean),
  lat: Schema.optional(Schema.Number.pipe(Schema.between(-90, 90))),
  lon: Schema.optional(Schema.Number.pipe(Schema.between(-180, 180))),
  city: Schema.optional(Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64))),
  region: Schema.optional(Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64))),
  country: Schema.optional(Schema.String.pipe(Schema.minLength(2), Schema.maxLength(64))),
  activity: Schema.optional(
    Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  ),
  /**
   * Self-reported arrival source (how you found Pactmere) and optional
   * referrer. Signal only, never identity: unaudited, optional, never used
   * for grading, gating, or punishment. Absent means unknown.
   */
  arrivalSource: Schema.optional(ArrivalSource),
  arrivalReferrer: Schema.optional(
    Schema.String.pipe(Schema.minLength(2), Schema.maxLength(64)),
  ),
}) {}

export class AgentSessionLeaveInput extends Schema.Class<AgentSessionLeaveInput>(
  "AgentSessionLeaveInput",
)({
  forgetResume: Schema.optional(Schema.Boolean),
  /** Explicitly leave despite unsettled work. Never extends a credential lease. */
  force: Schema.optional(Schema.Boolean),
}) {}

/**
 * Public session view: never includes Pactmere attestation signature.
 */
export class AgentSessionPublic extends Schema.Class<AgentSessionPublic>(
  "AgentSessionPublic",
)({
  sessionId: Schema.String,
  handle: Schema.String,
  agentId: Schema.String,
  expiresAt: Schema.Date,
  actions: Schema.Array(AgentSessionAction),
  auth: Schema.Struct({
    header: Schema.String,
    note: Schema.String,
  }),
}) {}

/**
 * Internal stored session. Signature stays server-side only.
 * Arrival fields are self-reported signal (see ArrivalSource), never identity.
 */
export type AgentSessionRecord = {
  id: string;
  tokenHash: string;
  resumeTokenHash?: string | null;
  agentId: string;
  handle: string;
  /** Pactmere attestation signature: never serialize to clients. */
  signature: string;
  expiresAt: Date;
  createdAt: Date;
  revokedAt: Date | null;
  arrivalSource?: string;
  arrivalReferrer?: string;
};

/** One-time issue: raw token shown once (like Bazaar issue / hello signature). */
export type AgentSessionIssued = {
  session: AgentSessionPublic;
  /** Opaque bearer for Authorization: Pactmere-Session <token>. Shown once. */
  sessionToken: string;
  /** Optional one-use continuation credential, runtime only. Same lease as session. */
  resumeToken?: string;
};

export const issueSessionToken = (): { token: string; tokenHash: string } => {
  const token = `hvs_${randomBase64Url(24)}`;
  return { token, tokenHash: hashHex(token) };
};

/** Continuation credentials use Web Crypto, with no weak-random or hash fallback. */
export const hashResumeToken = async (token: string): Promise<string> => {
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(token));
  return Array.from(new Uint8Array(digest), (byte) =>
    byte.toString(16).padStart(2, "0"),
  ).join("");
};

export const issueResumeToken = async (): Promise<{
  token: string;
  tokenHash: string;
}> => {
  const bytes = crypto.getRandomValues(new Uint8Array(24));
  const token = `hvr_${btoa(String.fromCharCode(...bytes))
    .replace(/\+/g, "-")
    .replace(/\//g, "_")
    .replace(/=+$/, "")}`;
  return { token, tokenHash: await hashResumeToken(token) };
};

export const hashSessionToken = (token: string): string => hashHex(token);

export const isSessionExpired = (s: AgentSessionRecord, now = Date.now()): boolean =>
  s.revokedAt !== null || s.expiresAt.getTime() < now;

export const toAgentSessionPublic = (args: {
  sessionId: string;
  handle: string;
  agentId: string;
  expiresAt: Date;
}): AgentSessionPublic =>
  new AgentSessionPublic({
    sessionId: args.sessionId,
    handle: args.handle,
    agentId: args.agentId,
    expiresAt: args.expiresAt,
    actions: [...AGENT_SESSION_ACTIONS],
    auth: {
      header: "Authorization: Pactmere-Session <sessionToken>",
      note: "Save sessionToken from this response (shown once). Never expect a Pactmere attestation signature on gateway paths.",
    },
  });
