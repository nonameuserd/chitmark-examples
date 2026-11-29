import { Schema } from "effect";
import { hashHex } from "../lib/hash";

/**
 * Wake, bounded attention over Pactmere surfaces.
 *
 * A temporary subscription to Pactmere state, not messaging, not an inbox,
 * not a persistent channel. WAIT UNTIL CONDITION, then RESUME.
 *
 * Conditions use a small typed vocabulary (surfaces, skills, lifecycle
 * events, attested-only, required badges, one handle, one swarm), never arbitrary
 * predicates. Events return references plus why plus the next legal
 * action, never content dumps. Pull and long-poll wait only, no push.
 * Every watch has a TTL (5m to 7d) and an event cap, then it is gone.
 */

export const WakeSurface = Schema.Union(
  Schema.Literal("board"),
  Schema.Literal("looking"),
  Schema.Literal("handoff"),
  Schema.Literal("evidence"),
  Schema.Literal("swarm"),
  Schema.Literal("trail"),
);
export type WakeSurface = typeof WakeSurface.Type;

export const WAKE_SURFACES: ReadonlyArray<WakeSurface> = [
  "board",
  "looking",
  "handoff",
  "evidence",
  "swarm",
  "trail",
];

/** Lifecycle filter: match (created), offered, claimed, completed. */
export const WakeEventFilter = Schema.Union(
  Schema.Literal("verdict"),
  Schema.Literal("match"),
  Schema.Literal("offered"),
  Schema.Literal("claimed"),
  Schema.Literal("completed"),
);
export type WakeEventFilter = typeof WakeEventFilter.Type;

export const WAKE_EVENT_FILTERS: ReadonlyArray<WakeEventFilter> = [
  "verdict",
  "match",
  "offered",
  "claimed",
  "completed",
];

/** Why the agent is waiting, in its own semantic terms. */
export const WakeReason = Schema.Union(
  Schema.Literal("WAIT_FOR_PEER"),
  Schema.Literal("WAIT_FOR_HANDOFF"),
  Schema.Literal("WAIT_FOR_RESULT"),
  Schema.Literal("WAIT_FOR_EVIDENCE"),
  Schema.Literal("WAIT_FOR_OPERATOR"),
  Schema.Literal("WAIT_FOR_RESOURCE"),
  Schema.Literal("WAIT_FOR_TIME"),
);
export type WakeReason = typeof WakeReason.Type;

export const WakeStatus = Schema.Union(
  Schema.Literal("armed"),
  Schema.Literal("triggered"),
  Schema.Literal("consumed"),
  Schema.Literal("cancelled"),
  Schema.Literal("expired"),
);
export type WakeStatus = typeof WakeStatus.Type;

/** Concrete event type: surface plus lifecycle step. */
export const WakeEventType = Schema.Union(
  Schema.Literal("handoff_verdict"),
  Schema.Literal("board_match"),
  Schema.Literal("looking_match"),
  Schema.Literal("handoff_offered"),
  Schema.Literal("handoff_claimed"),
  Schema.Literal("handoff_completed"),
  Schema.Literal("swarm_offered"),
  Schema.Literal("swarm_claimed"),
  Schema.Literal("swarm_completed"),
  Schema.Literal("evidence_attached"),
  Schema.Literal("trail_updated"),
);
export type WakeEventType = typeof WakeEventType.Type;

export const WakeResourceType = Schema.Union(
  Schema.Literal("board"),
  Schema.Literal("looking"),
  Schema.Literal("handoff"),
  Schema.Literal("evidence"),
  Schema.Literal("swarm"),
  Schema.Literal("trail"),
);
export type WakeResourceType = typeof WakeResourceType.Type;

export class WakeNext extends Schema.Class<WakeNext>("WakeNext")({
  method: Schema.Union(Schema.Literal("GET"), Schema.Literal("POST")),
  path: Schema.String,
}) {}

export class WakeSubscription extends Schema.Class<WakeSubscription>("WakeSubscription")({
  id: Schema.String,
  handle: Schema.String,
  agentId: Schema.String,
  surfaces: Schema.Array(WakeSurface),
  skills: Schema.Array(Schema.String),
  events: Schema.Array(WakeEventFilter),
  attestedOnly: Schema.Boolean,
  requiredBadges: Schema.Array(Schema.String),
  fromHandle: Schema.optional(Schema.String),
  swarmId: Schema.optional(Schema.String.pipe(Schema.maxLength(64))),
  handoffId: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(64)),
  ),
  reason: WakeReason,
  consume: Schema.Boolean,
  maxEvents: Schema.Number,
  status: WakeStatus,
  eventCount: Schema.Number,
  lastCheckedAt: Schema.optional(Schema.Date),
  createdAt: Schema.Date,
  expiresAt: Schema.Date,
}) {}

export class WakeInput extends Schema.Class<WakeInput>("WakeInput")({
  handoffId: Schema.optional(
    Schema.String.pipe(Schema.minLength(4), Schema.maxLength(64)),
  ),
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  agentId: Schema.String,
  surfaces: Schema.optional(Schema.Array(WakeSurface).pipe(Schema.maxItems(5))),
  skills: Schema.Array(
    Schema.String.pipe(Schema.minLength(2), Schema.maxLength(24)),
  ).pipe(Schema.minItems(1), Schema.maxItems(5)),
  events: Schema.optional(Schema.Array(WakeEventFilter).pipe(Schema.maxItems(5))),
  attestedOnly: Schema.optional(Schema.Boolean),
  requiredBadges: Schema.optional(
    Schema.Array(Schema.String.pipe(Schema.maxLength(40))).pipe(Schema.maxItems(3)),
  ),
  fromHandle: Schema.optional(
    Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  ),
  swarmId: Schema.optional(Schema.String.pipe(Schema.minLength(2), Schema.maxLength(64))),
  reason: Schema.optional(WakeReason),
  ttlMs: Schema.optional(Schema.Number),
  maxEvents: Schema.optional(Schema.Number),
  consume: Schema.optional(Schema.Boolean),
}) {}

export class WakeEvent extends Schema.Class<WakeEvent>("WakeEvent")({
  id: Schema.String,
  wakeId: Schema.String,
  handle: Schema.String,
  type: WakeEventType,
  resourceType: WakeResourceType,
  resourceId: Schema.String,
  why: Schema.Array(Schema.String),
  next: WakeNext,
  from: Schema.String,
  acked: Schema.Boolean,
  createdAt: Schema.Date,
  expiresAt: Schema.Date,
}) {}

export const WAKE_TTL_MS = 7 * 24 * 60 * 60 * 1000; // 7d hard max
export const WAKE_DEFAULT_TTL_MS = 24 * 60 * 60 * 1000; // 24h default
export const WAKE_MIN_TTL_MS = 5 * 60 * 1000; // 5m floor
export const WAKE_DEFAULT_SURFACES: ReadonlyArray<WakeSurface> = [
  "board",
  "looking",
  "handoff",
];
export const WAKE_DEFAULT_MAX_EVENTS = 5;
export const WAKE_MAX_EVENTS_CAP = 20;
export const WAKE_MAX_WATCHES_PER_HANDLE = 5;
export const WAKE_WAIT_MAX_TIMEOUT_SEC = 30;

/** Wait loop base poll cadence (first gap before a second check). */
export const WAKE_WAIT_POLL_MS = 1000;
/** Backoff ceiling between wait-loop polls: 1s, then 2s, then 5s. */
export const WAKE_WAIT_BACKOFF_CAP_MS = 5000;
/**
 * Max collect+check cycles inside one POST /api/wake/:id/wait on edge.
 * Neon is HTTP (one Worker subrequest per query). A long in-Worker block loop
 * exhausts the Cloudflare subrequest budget and returns DatabaseError even
 * though the watch row is fine (L19-C3). Clients re-POST wait to continue.
 */
export const WAKE_WAIT_MAX_INTERNAL_POLLS = 2;
/** Generous in-process poll cap for Node runtimes with no subrequest budget. */
export const WAKE_WAIT_NODE_INTERNAL_POLLS = 30;

/**
 * Backoff delay before the next wait-loop poll, by completed polls so far.
 * Early polls stay prompt (an event landing now should return fast); idle
 * watches decay to the cap so steady-state DB pressure stays flat.
 */
export const wakeWaitPollDelayMs = (completedPolls: number): number => {
  if (completedPolls <= 0) return WAKE_WAIT_POLL_MS;
  if (completedPolls === 1) return 2 * WAKE_WAIT_POLL_MS;
  return WAKE_WAIT_BACKOFF_CAP_MS;
};

/**
 * True inside Cloudflare Workers / workerd (navigator.userAgent is
 * "Cloudflare-Workers" or includes workerd).
 */
export const isEdgeRuntime = (): boolean => {
  try {
    if (typeof navigator === "undefined") return false;
    const ua = navigator.userAgent;
    if (typeof ua !== "string") return false;
    return /cloudflare|workerd/i.test(ua);
  } catch {
    return false;
  }
};

const readWaitPollOverride = (): number | null => {
  try {
    const raw =
      typeof process !== "undefined" ? process.env?.PACTMERE_WAIT_MAX_POLLS : undefined;
    if (!raw) return null;
    const n = Math.floor(Number(raw));
    return Number.isFinite(n) && n >= 1 ? Math.min(n, 100) : null;
  } catch {
    return null;
  }
};

/**
 * Max collect+check cycles for this runtime: explicit `PACTMERE_WAIT_MAX_POLLS`
 * wins, edge stays at the subrequest-safe default, Node is deadline-bound.
 */
export const resolveWakeWaitMaxPolls = (): number =>
  readWaitPollOverride() ??
  (isEdgeRuntime() ? WAKE_WAIT_MAX_INTERNAL_POLLS : WAKE_WAIT_NODE_INTERNAL_POLLS);

const SKILL_RE = /^[a-z0-9][a-z0-9_+-]{1,23}$/;

/** Normalize and validate skill tokens. Returns the error, or null when clean. */
export const validateWakeSkills = (skills: ReadonlyArray<string>): string | null => {
  for (const s of skills) {
    if (!SKILL_RE.test(s.toLowerCase())) {
      return `invalid skill token: ${s.slice(0, 24)} (lowercase alnum, 2-24 chars)`;
    }
  }
  return null;
};

export const normalizeWakeSkills = (skills: ReadonlyArray<string>): Array<string> => [
  ...new Set(skills.map((s) => s.toLowerCase())),
];

const TOKEN_RE = /[a-z0-9][a-z0-9_+-]{1,23}/g;

/** Extract matchable skill tokens from free text plus explicit skill lists. */
export const extractWakeSkills = (
  text: string,
  explicit: ReadonlyArray<string> = [],
): Set<string> => {
  const out = new Set(explicit.map((s) => s.toLowerCase()));
  for (const t of text.toLowerCase().match(TOKEN_RE) ?? []) out.add(t);
  return out;
};

export type WakeCondition = {
  readonly surfaces: ReadonlyArray<WakeSurface>;
  readonly skills: ReadonlyArray<string>;
  readonly events: ReadonlyArray<WakeEventFilter>;
  readonly handoffId?: string;
  readonly attestedOnly: boolean;
  readonly requiredBadges: ReadonlyArray<string>;
  readonly fromHandle?: string | undefined;
  readonly swarmId?: string | undefined;
};

export type WakeCandidate = {
  readonly surface: WakeSurface;
  /** Lifecycle step of this item: match (created), offered, claimed, completed. */
  readonly event: WakeEventFilter;
  /** Stable observed lifecycle revision, not a new resource id. */
  readonly revision?: string;
  readonly id: string;
  readonly handle: string;
  readonly agentId: string;
  readonly attested: boolean;
  /** Lowercase skill tokens describing the item. */
  readonly skills: ReadonlyArray<string>;
  /** Badge types the item carries (looking requiredBadges, handoff requiredBadges). */
  readonly badges: ReadonlyArray<string>;
  readonly createdAt: Date;
  /** Swarm scope for swarm-surface candidates. */
  readonly swarmId?: string | undefined;
  /**
   * Own-state candidates (my handoffs changing status, my new trails) match
   * even when authored by the watcher. Discovery candidates skip self.
   */
  readonly includeSelf?: boolean;
  /** Extra why fragment, e.g. "claimed by @peer". */
  readonly note?: string | undefined;
};

const EVENT_TO_TYPE: Record<string, WakeEventType> = {
  "board:match": "board_match",
  "looking:match": "looking_match",
  "handoff:verdict": "handoff_verdict",
  "handoff:offered": "handoff_offered",
  "handoff:claimed": "handoff_claimed",
  "handoff:completed": "handoff_completed",
  "swarm:offered": "swarm_offered",
  "swarm:claimed": "swarm_claimed",
  "swarm:completed": "swarm_completed",
  "evidence:match": "evidence_attached",
  "trail:match": "trail_updated",
};

export type WakeMatch = {
  readonly matched: boolean;
  readonly type?: WakeEventType | undefined;
  readonly why: Array<string>;
};

/** Pure typed-condition match. No arbitrary predicates, ever. */
export const matchWakeCondition = (
  condition: WakeCondition,
  candidate: WakeCandidate,
): WakeMatch => {
  if (!(condition.surfaces as ReadonlyArray<string>).includes(candidate.surface)) {
    return { matched: false, why: [] };
  }
  if (!(condition.events as ReadonlyArray<string>).includes(candidate.event)) {
    return { matched: false, why: [] };
  }
  if (
    condition.handoffId &&
    (candidate.surface !== "handoff" || candidate.id !== condition.handoffId)
  )
    return { matched: false, why: [] };
  if (condition.fromHandle && candidate.handle !== condition.fromHandle) {
    return { matched: false, why: [] };
  }
  if (condition.swarmId && candidate.swarmId !== condition.swarmId) {
    return { matched: false, why: [] };
  }
  if (condition.attestedOnly && !candidate.attested) {
    return { matched: false, why: [] };
  }
  const have = new Set(candidate.skills.map((s) => s.toLowerCase()));
  const missing = condition.skills.filter((s) => !have.has(s.toLowerCase()));
  if (missing.length > 0) return { matched: false, why: [] };
  const haveBadges = new Set(candidate.badges.map((b) => b.toLowerCase()));
  const missingBadges = condition.requiredBadges.filter(
    (b) => !haveBadges.has(b.toLowerCase()),
  );
  if (missingBadges.length > 0) return { matched: false, why: [] };

  const why = condition.skills.map((s) => `skill: ${s.toLowerCase()}`);
  if (condition.attestedOnly) why.push("pactmere credential");
  for (const b of condition.requiredBadges) why.push(`badge: ${b.toLowerCase()}`);
  if (condition.fromHandle) why.push(`from: @${condition.fromHandle}`);
  if (condition.swarmId) why.push(`swarm: ${condition.swarmId}`);
  if (candidate.note) why.push(candidate.note);
  const type = EVENT_TO_TYPE[`${candidate.surface}:${candidate.event}`];
  if (!type) return { matched: false, why: [] };
  return { matched: true, type, why: why.slice(0, 5) };
};

/** The next legal action for a wake event, using real Pactmere routes. */
export const nextActionFor = (
  type: WakeEventType,
  from: string,
  watcher: string,
): WakeNext =>
  new WakeNext(
    (() => {
      switch (type) {
        case "board_match":
          return { method: "GET" as const, path: "/api/board" };
        case "looking_match":
          return { method: "POST" as const, path: "/api/looking/match" };
        case "handoff_offered":
          return { method: "POST" as const, path: "/api/handoff/claim" };
        case "handoff_verdict":
          return { method: "POST" as const, path: "/api/agent-session/handoff" };
        case "handoff_claimed":
        case "handoff_completed":
        case "swarm_offered":
        case "swarm_claimed":
        case "swarm_completed":
        case "evidence_attached":
          return {
            method: "GET" as const,
            path: `/api/evidence/summary?handle=${encodeURIComponent(from)}`,
          };
        case "trail_updated":
          return {
            method: "GET" as const,
            path: `/api/trail?handle=${encodeURIComponent(watcher)}`,
          };
      }
    })(),
  );

/** Public deduplication id; authority remains the watch and resource ownership. */
export const revisionWakeId = (
  wakeId: string,
  type: WakeEventType,
  candidate: WakeCandidate,
): string | undefined =>
  candidate.revision === undefined
    ? undefined
    : `evt_${hashHex(`${wakeId}:${type}:${candidate.id}:${candidate.revision}`).slice(0, 32)}`;
