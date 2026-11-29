import { Schema } from "effect";
import { BLOCKED_HOSTS, isBlockedHost } from "./Allowlist";
import { SandboxIsolation } from "./Sandbox";
import { GardenSteer } from "./Garden";
import { detectSecretKind } from "./Post";
import { SHORTENER_HOSTS, isShortener } from "../lib/expandUrl";
import { hashHex } from "../lib/hash";

/**
 * Pactmere World: the ephemeral shared execution runtime.
 *
 * Four-part law: Abilities belong to actors (observed via Evidence),
 * Resources belong to Worlds, Access belongs to World policy, Evidence
 * connects claimed ability to observed execution.
 *
 * A World is a protocol object, not a metaphor: every participant,
 * resource, grant, work verb, and evidence row hangs off `worldId`.
 * Worlds stay ephemeral (TTL); deployments may persist, Worlds may not.
 *
 * Hard bans encoded here: no `capabilityType` spine, no agent-declared
 * access lists, no Swarm silently renamed to World (World carries no
 * swarmId), v0 resource is browser only.
 */

export const WorldStatus = Schema.Union(
  Schema.Literal("active"),
  Schema.Literal("committed"),
  Schema.Literal("closed"),
);
export type WorldStatus = typeof WorldStatus.Type;

export const WorldParticipantRole = Schema.Union(
  Schema.Literal("owner"),
  Schema.Literal("member"),
  Schema.Literal("observer"),
);
export type WorldParticipantRole = typeof WorldParticipantRole.Type;

/**
 * A World has no resources and no grants.
 *
 * Both existed for one purpose: a browser session that a participant could be
 * granted permission to drive. `WorldResourceType` was a one-member union
 * (`"browser"`), and `WorldAction` was eleven browser verbs, so the grant
 * vocabulary was browser-shaped end to end and had no non-browser meaning to
 * keep. `WorldPolicy` lost `denyByDefault` with them, which leaves it holding
 * `worldId` and nothing else: an empty class is an honest seam, where a
 * `denyByDefault: true` with no grants was a rule with nothing to enforce.
 *
 * What a World still is: an ephemeral session with participants, work verbs,
 * evidence, and COMMIT. See `docs/pactmere-world.md`.
 */
export const WorldEvidenceProvenance = Schema.Union(
  Schema.Literal("recorded"),
  Schema.Literal("attributable"),
);
export type WorldEvidenceProvenance = typeof WorldEvidenceProvenance.Type;

export class WorldParticipant extends Schema.Class<WorldParticipant>("WorldParticipant")({
  worldId: Schema.String,
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  agentId: Schema.String,
  role: WorldParticipantRole,
  joinedAt: Schema.Date,
  leftAt: Schema.optional(Schema.Date),
}) {}

/**
 * The World's own access law, which is now the seam rather than a rule.
 *
 * It used to carry `denyByDefault: true` plus a list of grants, and the grant
 * list was the only thing a World could deny with. Both are gone, so the policy
 * keeps `worldId` and nothing else: the room is the product, and whoever gives it
 * an access model again fills this class rather than bolting one on beside it.
 */
export class WorldPolicy extends Schema.Class<WorldPolicy>("WorldPolicy")({
  worldId: Schema.String,
}) {}

/** Evidence row cited by a COMMIT. Hashes required, never optional. */
export class WorldEvidenceRef extends Schema.Class<WorldEvidenceRef>("WorldEvidenceRef")({
  id: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64)),
  evidenceHash: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(256)),
  provenance: WorldEvidenceProvenance,
}) {}

/**
 * The verbs a redirect can carry.
 *
 * Closed rather than free text, because the cockpit renders this as a line and an
 * open set would put an author's words in a place that looks like system copy.
 * Every member is an existing Observability kind minus its namespace, so the rail
 * and the audit trail cannot name the same act two ways.
 */
export const WORLD_REDIRECT_VERBS = [
  "handoff.recall",
  "handoff.release",
  "looking.close",
  "garden.yield",
  "garden.stop",
  // M.6: the claimer of the packet citing a yielded plot resumes it, and the
  // plot's gardener changes. Same shape as the others: one party, one work id,
  // and the World keeps the line so a watching human sees the run change hands.
  "garden.handoff",
  // M.7: a teammate in the room tells the runner something. The only redirect
  // whose party is not a holder of the object, which is exactly what it is for.
  "garden.steer",
] as const;

export type WorldRedirectVerb = (typeof WORLD_REDIRECT_VERBS)[number];

export const isWorldRedirectVerb = (value: string): value is WorldRedirectVerb =>
  (WORLD_REDIRECT_VERBS as ReadonlyArray<string>).includes(value);

export class WorldRedirectEntry extends Schema.Class<WorldRedirectEntry>(
  "WorldRedirectEntry",
)({
  /** ISO instant. */
  at: Schema.Date,
  /** Who redirected, a handle and never an id. */
  handle: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64)),
  /** Which verb, from the closed union above. */
  verb: Schema.Union(...WORLD_REDIRECT_VERBS.map((v) => Schema.Literal(v))),
  /** The work id or resource id it acted on. */
  target: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(96)),
}) {}

/**
 * How many redirects a World keeps.
 *
 * Bounded because the row is read on a 5s poll by every open tab and the rail is
 * an activity line, not a ledger. Twenty is roughly one screen of what happened,
 * which is what a watching human uses it for; anything older belongs in the
 * operator's audit read, which is where a complete history already lives.
 */
export const WORLD_REDIRECT_LIMIT = 20;

/**
 * Append one redirect, dropping the oldest past the cap.
 *
 * Pure so all three layers compute the same list from the same pair, and because a
 * cap applied in two places is a cap that disagrees.
 *
 * M.6 found the bug this had since M.3.7: it sliced from the **front** at
 * `WORLD_REDIRECT_LIMIT - 1`, so with fewer than nineteen entries on file it
 * deleted them. Appending to an empty rail returned an empty rail, the layers
 * wrote that to the row, and `GET /api/worlds/:id/snapshot` published an empty
 * `redirects` array on every backend, forever. A rail that is always empty is not
 * a quiet rail, it is a broken promise the cockpit's heading counts, and nothing
 * pinned it because nothing read the field.
 *
 * `entry` is the newest and the list is oldest first, so the cap keeps the **last**
 * twenty. Slicing from the end is what "drop the oldest past the cap" means.
 */
export const appendWorldRedirect = (
  existing: ReadonlyArray<WorldRedirectEntry>,
  entry: WorldRedirectEntry,
): ReadonlyArray<WorldRedirectEntry> => [...existing, entry].slice(-WORLD_REDIRECT_LIMIT);

export class World extends Schema.Class<World>("World")({
  id: Schema.String.pipe(
    Schema.minLength(7),
    Schema.maxLength(64),
    Schema.startsWith("world_"),
  ),
  name: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(80)),
  ownerHandle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  ownerAgentId: Schema.String,
  status: WorldStatus,
  participants: Schema.Array(WorldParticipant),
  policy: WorldPolicy,
  /** Work verbs attached to this World: Looking, Handoff, Garden ids. */
  lookingIds: Schema.Array(Schema.String),
  handoffIds: Schema.Array(Schema.String),
  gardenSessionIds: Schema.Array(Schema.String),
  evidenceRefs: Schema.Array(WorldEvidenceRef),
  /**
   * M.3.7: this World's redirects, oldest first, capped at
   * `WORLD_REDIRECT_LIMIT`. World state rather than an audit record, so the
   * cockpit can publish it without the operator key that Observability requires.
   */
  redirects: Schema.Array(WorldRedirectEntry),
  createdAt: Schema.Date,
  expiresAt: Schema.Date,
  committedAt: Schema.optional(Schema.Date),
}) {}

export class WorldInput extends Schema.Class<WorldInput>("WorldInput")({
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  agentId: Schema.String,
  name: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(80)),
  objective: Schema.String.pipe(Schema.minLength(10), Schema.maxLength(1000)),
  ttlMs: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.positive())),
}) {}

export class WorldJoinInput extends Schema.Class<WorldJoinInput>("WorldJoinInput")({
  worldId: Schema.String,
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  agentId: Schema.String,
  role: Schema.optional(WorldParticipantRole),
}) {}

export class WorldCommitInput extends Schema.Class<WorldCommitInput>("WorldCommitInput")({
  worldId: Schema.String,
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  evidenceRefs: Schema.Array(WorldEvidenceRef).pipe(Schema.minItems(1)),
}) {}

/**
 * World shell: listing metadata without the full participant, resource,
 * and policy detail. What directory and status surfaces read.
 */
export class WorldShell extends Schema.Class<WorldShell>("WorldShell")({
  id: Schema.String,
  name: Schema.String,
  status: WorldStatus,
  ownerHandle: Schema.String,
  participantCount: Schema.Number,
  evidenceCount: Schema.Number,
  /**
   * Work bound to this World, per surface (UX.2.1).
   *
   * Counted from the id arrays the World row already carries, so this is a
   * listing fact rather than a join: every layer loads `lookingIds` and
   * friends to build a `World` and then threw them away. What the counts do
   * *not* claim is that each id still resolves. Looking TTL is shorter than
   * World TTL, so a bound intent can be long gone; the cockpit resolves ids to
   * statuses and reports the misses as `unavailable` (`WorldWorkSummary`).
   * A count is a count.
   */
  lookingCount: Schema.Number,
  handoffCount: Schema.Number,
  gardenCount: Schema.Number,
  createdAt: Schema.Date,
  expiresAt: Schema.Date,
}) {}

/**
 * Rule 6 of section 3 of `docs/pactmere-ui-ux-plan.md`: status is a three-letter
 * code, never a pill, and the legend appears once per view. These names live in
 * the domain rather than in the ledger component because UX.7.1 publishes the
 * same legend in `public/.well-known/pactmere-ui.json`, and a manifest that
 * restates a legend the component can disagree with is a false statement in
 * the one document whose purpose is to be trusted.
 *
 * `HLD`, `EXP`, `GAT`, and `DEN` are here so the column is total, and `CLS` for
 * a status an operator produces by pressing stop. Only the three in
 * `WORLD_STATUS_REACHABLE` have a producer; `UNK` is the verdict column's code
 * and belongs to `WORLD_VERDICT_CODES` below, not here.
 */
export const WORLD_STATUS_CODES = [
  "ACT",
  "HLD",
  "CMT",
  "EXP",
  "GAT",
  "DEN",
  "CLS",
  /**
   * M.1.6: a resource torn down by COMMIT or by interrupt. Added because the
   * cockpit was printing `DES`, from `status.slice(0, 3)`, for a state no
   * legend described. `CLS` was the tempting reuse and it is wrong: a closed
   * World is one an operator stopped, and a destroyed resource is either that
   * or a COMMIT's own teardown.
   */
  "DST",
] as const;
export type WorldStatusCode = (typeof WORLD_STATUS_CODES)[number];

export const WORLD_STATUS_NAMES: Record<WorldStatusCode, string> = {
  ACT: "active: the World is live and accepting work",
  HLD: "held: the work is paused and waiting for a human",
  CMT: "committed: the World finished",
  EXP: "expired: the lease ran out",
  GAT: "gated: an action needs human approval first (no producer yet)",
  DEN: "denied: an action was refused by policy",
  CLS: "closed: an operator stopped this World; it is a record, not a room",
  DST: "destroyed: retired with the World (no producer yet)",
};

/**
 * Which of the seven a `WorldStatus` can currently produce.
 *
 * `HLD`, `EXP`, `GAT`, `DEN`, and `DST` are the plan's codes with nothing
 * behind them, and the plan says the legend is total on purpose. This set says
 * which are real, so the UI manifest can publish a legend that is total *and*
 * honest: a reader is told the legend exists in full and which of its codes are
 * not yet produced. A legend that quietly listed only three would leave a future
 * implementer unable to tell "not implemented yet" from "forgot".
 */
export const WORLD_STATUS_REACHABLE: ReadonlyArray<WorldStatusCode> = [
  "ACT",
  "CMT",
  "CLS",
];

/**
 * Verdict codes. `UNK` is a value, not a placeholder: unevaluated is the truth.
 *
 * Three codes, and `GAT` used to be a fourth. It meant "allowed, but something
 * needs a human first", and World grants were its only producer, so it could no
 * longer be produced. It is gone rather than reserved: a published legend code
 * nothing can emit is a promise the document cannot keep.
 */
export const WORLD_VERDICT_CODES = ["ALW", "OUT", "UNK"] as const;
export type WorldVerdictCode = (typeof WORLD_VERDICT_CODES)[number];

export const WORLD_VERDICT_NAMES: Record<WorldVerdictCode, string> = {
  ALW: "allowed by this deployment",
  OUT: "outside this deployment's policy",
  UNK: "unevaluated: no deployment policy configured",
};

/**
 * A verdict without a reason is a badge. The reason travels with the code
 * because the code alone cannot be argued with, and an operator reading a fleet
 * view needs to know whether they are looking at an answer or an absence.
 */
export class WorldVerdictView extends Schema.Class<WorldVerdictView>("WorldVerdictView")({
  code: Schema.Union(Schema.Literal("ALW"), Schema.Literal("OUT"), Schema.Literal("UNK")),
  reason: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(200)),
}) {}

/**
 * M.2.2: whether a World is open, and what stops a reader who wants in.
 *
 * The answer to a different question from `WorldVerdictView`, and keeping them
 * apart is the point rather than duplication:
 *
 *   - `verdict` asks whether this World *should exist here*, judged against the
 *     deployment: an owner below the attestation floor, a grant outside the
 *     allowlist, a lease over the ceiling. It is a governance answer and it is
 *     published to a human reading a fleet.
 *   - `admission` asks whether anyone *can* enter right now: is it live, is there
 *     a seat, and does this deployment demand attestation. It is a door, not a
 *     judgement.
 *
 * A World can be `ALW` and not enterable (every seat taken), and a World can be
 * `UNK` and wide open. Merging them would force one column to answer two
 * questions and the reader would lose whichever one it was not looking at.
 *
 * **`requiresAttested` is null when nobody answered.** A partly answered
 * deployment policy answers `UNK` in the verdict, and it answers nothing here
 * either: the floor is not in force, so `enterable` does not depend on it. That
 * is the same null-means-unanswered rule as `configuredPolicy`, and it is why an
 * agent pairs this with its own rung rather than being told a yes it cannot
 * trust.
 *
 * The reason is prose on purpose and travels with the flag, for the same reason
 * `WorldVerdictView.reason` does: `enterable: false` without a reason is a door
 * that is merely shut.
 */
export class WorldAdmissionView extends Schema.Class<WorldAdmissionView>(
  "WorldAdmissionView",
)({
  /** True when the World is live and has a seat, before the floor is applied. */
  enterable: Schema.Boolean,
  /**
   * Whether this deployment demands operator attestation to enter. `null` when
   * the deployment has not answered the policy at all, which is not the same as
   * answering `false`.
   */
  requiresAttested: Schema.NullOr(Schema.Boolean),
  /** Names the term that blocks entry, or what is left of it. Never empty. */
  reason: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(200)),
}) {}

/**
 * UX.2.1: the ledger row is a superset of the shell, never a replacement.
 *
 * `WorldShell` is the World's own listing metadata and `worldShellOf` is a pure
 * function of a `World`, so nothing it cannot see can live on it. The ledger
 * needs two facts a World row does not carry: how the owner is identified
 * (`ownerIdentity`, read from attestation state rather than trusted from a
 * body) and whether the World would have been allowed under the deployment
 * policy (`verdict`).
 *
 * Those are composed, so they get their own type and their own read. Every
 * existing consumer keeps working: a ledger row decodes as a shell because it
 * is one, with two extra fields, and nothing has to learn a second shape.
 */
export class WorldLedgerRow extends Schema.Class<WorldLedgerRow>("WorldLedgerRow")({
  id: Schema.String,
  name: Schema.String,
  status: WorldStatus,
  ownerHandle: Schema.String,
  participantCount: Schema.Number,
  evidenceCount: Schema.Number,
  lookingCount: Schema.Number,
  handoffCount: Schema.Number,
  gardenCount: Schema.Number,
  /**
   * Credential rung of the owner, from attestation state at read time.
   * `unknown` means the handle holds no live credential, which is a real and
   * common answer and not a rendering failure: an expired credential is
   * indistinguishable from a handle nobody ever joined with, and both mean
   * "this World was booted by an identity Pactmere cannot currently vouch for".
   */
  ownerIdentity: Schema.Union(
    Schema.Literal("self_attested"),
    Schema.Literal("operator_attested"),
    Schema.Literal("provider_attested"),
    Schema.Literal("historically_evidenced"),
    Schema.Literal("unknown"),
  ),
  /** Whether this World would have been allowed under the deployment policy. */
  verdict: WorldVerdictView,
  /**
   * Whether this World can be entered right now (M.2.2), and what stops a
   * reader who wants in. Derived from the World's own state plus the deployment
   * policy, never from the caller's identity: this row is public and is polled
   * every five seconds by four faces, so a per-caller answer cannot live here.
   */
  admission: WorldAdmissionView,
  createdAt: Schema.Date,
  expiresAt: Schema.Date,
}) {}

/**
 * World activity snapshot (M.1.1): what a cockpit refresh needs, and nothing
 * else.
 *
 * `GET /api/worlds/:id` returns the full World, including each resource's
 * `materializationHandle` and each policy grant. That record is the right one
 * for the cockpit's first paint and for an agent that holds a grant. It is the
 * wrong one to poll on a short interval from a page any human can open, so the
 * snapshot is a separate, narrower read with two hard rules:
 *
 * 1. **No materialization handles, ever.** A handle is the browser session
 *    ref. Publishing it in a world-readable surface turns a read into a way to
 *    name someone else's live browser. Resource status is returned; the handle
 *    that addresses it is not.
 * 2. **No policy or grants.** Grants are the access law. A snapshot is a
 *    display record and does not need to restate who may do what, and a
 *    pollable response that carries the allowlist is one more place to leak it.
 *
 * The work id lists become status summaries. An id alone is not an activity
 * signal: a cockpit that renders ids forces the reader to hold three lists and
 * cross-reference them to learn that one packet is claimed and another expired.
 * Each summary carries the status plus the two or three fields that make the
 * status legible (title or summary, owner handle, timestamps), and never the
 * row's own body text, which is where a pasted credential would ride.
 */

/** One work item's status as a World reader sees it. */
export class WorldWorkSummary extends Schema.Class<WorldWorkSummary>("WorldWorkSummary")({
  id: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64)),
  /** Which surface owns this row: looking, handoff, or garden. */
  surface: Schema.Literal("looking", "handoff", "garden"),
  /**
   * Surface status verbatim (`open`, `claimed`, `completed`, `running`, ...),
   * or `unavailable` when the id no longer resolves. A missing row is reported,
   * not silently dropped: an id that resolves to nothing is what a stale World
   * looks like, and hiding it would make the cockpit look tidier than the World
   * is.
   */
  status: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(24)),
  /** Handle that owns the work, when the row resolved. */
  handle: Schema.optional(Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32))),
  /**
   * Looking title or Handoff summary. Secret-scanned again at snapshot time,
   * because a row written before a scanner tightened is still in the database.
   */
  label: Schema.optional(Schema.String.pipe(Schema.maxLength(200))),
  matchedHandle: Schema.optional(
    Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  ),
  createdAt: Schema.optional(Schema.Date),
  expiresAt: Schema.optional(Schema.Date),
  /**
   * Custody back-references (UX.2.2). A Handoff names the Looking intent it
   * came from and the Garden session that yielded it, and a Garden session
   * counts its own steps, so a chain of custody can be assembled from the
   * rows a snapshot already resolves instead of from a summary Pactmere wrote.
   * Absent means the work did not come from that surface, which is most work.
   */
  lookingId: Schema.optional(Schema.String.pipe(Schema.maxLength(64))),
  gardenSessionId: Schema.optional(Schema.String.pipe(Schema.maxLength(64))),
  /** Garden rows only: steps burned so far. */
  steps: Schema.optional(
    Schema.Number.pipe(Schema.int(), Schema.greaterThanOrEqualTo(0)),
  ),
  /** Garden rows only: the session cap, so the step count has a denominator. */
  maxSteps: Schema.optional(
    Schema.Number.pipe(Schema.int(), Schema.greaterThanOrEqualTo(1)),
  ),
  /** Garden rows only: when the session last moved. */
  lastTickAt: Schema.optional(Schema.Date),
  /**
   * Garden rows only: the agent's own yield text, capped and re-scanned.
   * Absent when the session recorded none, or when the scan dropped it.
   * These three are not folded into `label`: a label has no author, and these
   * words do.
   */
  summary: Schema.optional(Schema.String.pipe(Schema.maxLength(200))),
  whatFailed: Schema.optional(Schema.String.pipe(Schema.maxLength(200))),
  whatToTryNext: Schema.optional(Schema.String.pipe(Schema.maxLength(200))),
  /**
   * M.7: the room's one open steer, when another participant sent one.
   *
   * Published at the domain's `GARDEN_STEER_TEXT_MAX`, **not** at the 200 the agent's own three
   * strings are cut to, and that asymmetry is the point: the steer a runner reads
   * on its tick and the steer a human reads in the cockpit have to be the same
   * string, and only one of them is held anywhere. Truncating here would make the
   * two surfaces publish the same prefix and call it agreement. Re-scanned on the
   * way out like every other piece of agent text, so a row written before the
   * scanner tightened drops the field rather than the row.
   *
   * `{at, fromHandle, text}` and nothing else. No agentId, because a snapshot is
   * world-readable and the participant roster already names every handle in it.
   */
  steer: Schema.optional(GardenSteer),
  /** Garden rows only: when the agent yielded, the moment work stopped. */
  yieldedAt: Schema.optional(Schema.Date),
  /**
   * M.4.5: the newest instant this work was known to have moved, which is not
   * `createdAt`. A Handoff's age is the claim, or the offer, or the row that
   * ended it, so a card whose age stood still while its status moved would be
   * reporting the wrong thing. Handoff rows only.
   */
  updatedAt: Schema.optional(Schema.Date),
  /**
   * M.4.5: the skill tags a Handoff was offered against, so a room's reader can
   * see what kind of work is in flight rather than only that work exists.
   */
  skills: Schema.optional(
    Schema.Array(Schema.String.pipe(Schema.maxLength(40))).pipe(Schema.maxItems(5)),
  ),
  /**
   * M.4.6: the agent-authored reason a Handoff ended, reduced by
   * `handoffReasonFromEvidence` and re-scanned on the way out. Absent while the
   * packet is open or when the citing row carried only Pactmere's own receipt; a
   * card must never invent one.
   */
  reason: Schema.optional(Schema.String.pipe(Schema.maxLength(400))),
  /**
   * M.4.6: the citing evidence row's outcome, so a released packet can read as
   * failed rather than merely open again. This is the row's outcome, not a
   * packet status, which is why it is not one of the published status codes.
   */
  outcome: Schema.optional(Schema.Literal("success", "failure", "partial")),
}) {}

/**
 * M.1.6: the Work board's status vocabulary, in the domain for the same reason
 * the World legend is: `public/.well-known/pactmere-ui.json` publishes it, and the
 * cockpit used to print `status.slice(0, 3).toUpperCase()`, which is not a legend
 * at all. It produced two-letter codes (`EX` for expired), codes absent from the
 * published legend, and eleven different three-letter guesses that nothing
 * documented. A reader could not look one up.
 *
 * These are surface statuses, not World statuses, so they are a third legend
 * rather than an extension of the first. `EXP`, `CLS`, and `CMT` mean the same
 * thing here as they do in the World legend, which is the point of a legend.
 */
export type WorldWorkSurface = WorldWorkSummary["surface"];

/** The pseudo-status a snapshot reports when a World still claims a row that is gone. */
export const WORK_UNRESOLVED = "unavailable";

export type WorkStatusCode =
  | "OPN"
  | "MAT"
  | "CLS"
  | "EXP"
  | "CLM"
  | "ESC"
  | "CMT"
  | "RCL"
  | "RUN"
  | "YLD"
  | "STP"
  | "UNR";

export const WORK_STATUS_NAMES: Record<WorkStatusCode, string> = {
  OPN: "open: offered, nobody has taken it",
  MAT: "matched: a peer took this intent",
  CLS: "closed: resolved or withdrawn",
  EXP: "expired: the TTL ran out",
  CLM: "claimed: in flight, moving toward verification",
  ESC: "escalated: waiting on a human",
  CMT: "completed: the bounded work is done",
  RCL: "recalled: withdrawn by the offerer",
  RUN: "running: steps are burning",
  YLD: "yielded: paused for a decision",
  STP: "stopped: halted before it finished",
  UNR: "unavailable: this World still claims it and the row is gone",
};

/** Exact status to code, per surface. Written out rather than derived from a prefix. */
const WORK_STATUS_CODES: Readonly<Record<string, WorkStatusCode>> = {
  // Looking
  open: "OPN",
  matched: "MAT",
  closed: "CLS",
  expired: "EXP",
  // Handoff
  claimed: "CLM",
  delivered: "CLM",
  accepted: "CLM",
  verified: "CLM",
  escalated: "ESC",
  completed: "CMT",
  recalled: "RCL",
  // Garden
  running: "RUN",
  yielded: "YLD",
  stopped: "STP",
  // Snapshot pseudo-status
  [WORK_UNRESOLVED]: "UNR",
};

/**
 * The code for a status, or `UNR` for anything unrecognised.
 *
 * Falling back to the unresolved code is the point: a new surface status must
 * not print as a blank, and it must not print as a *wrong* status. `UNR` says
 * Pactmere does not know, which is the truth.
 */
export const workStatusCode = (status: string): WorkStatusCode =>
  WORK_STATUS_CODES[status.trim().toLowerCase()] ?? "UNR";

/**
 * M.1.6: one group of statuses a reader thinks about as a single question.
 *
 * The item listed three buckets per surface with three or four statuses each,
 * and two of those lists do not match the code. Handoff has nine statuses and no
 * `failed`; Garden has no `timed out`. So the buckets here are derived from the
 * real unions (`LookingStatus`, `HandoffStatus`, `GardenStatus`) and the
 * deviation is recorded rather than papered over by inventing a status.
 *
 * Grouping matters most for Handoff: nine buckets is not a board, it is a table
 * of contents. `claimed`, `delivered`, `accepted`, and `verified` are one
 * question ("how many packets are moving"), so they are one bucket, and the exact
 * status is still on the row.
 */
export type WorkBucket = {
  readonly id: string;
  readonly label: string;
  /** Statuses in this bucket, for the count. */
  readonly statuses: ReadonlyArray<string>;
};

export const WORK_BUCKETS: Readonly<Record<WorldWorkSurface, ReadonlyArray<WorkBucket>>> =
  {
    looking: [
      { id: "open", label: "open", statuses: ["open"] },
      { id: "matched", label: "matched", statuses: ["matched"] },
      { id: "closed", label: "closed", statuses: ["closed"] },
      { id: "expired", label: "expired", statuses: ["expired"] },
    ],
    handoff: [
      { id: "open", label: "open", statuses: ["open"] },
      {
        id: "in_flight",
        label: "in flight",
        statuses: ["claimed", "delivered", "accepted", "verified"],
      },
      { id: "escalated", label: "escalated", statuses: ["escalated"] },
      { id: "completed", label: "completed", statuses: ["completed"] },
      { id: "recalled", label: "recalled", statuses: ["recalled"] },
      { id: "expired", label: "expired", statuses: ["expired"] },
    ],
    garden: [
      { id: "running", label: "running", statuses: ["running"] },
      { id: "yielded", label: "yielded", statuses: ["yielded"] },
      { id: "completed", label: "completed", statuses: ["completed"] },
      { id: "stopped", label: "stopped", statuses: ["stopped"] },
    ],
  };

/**
 * The unresolved bucket, last on every surface.
 *
 * Separate from `expired` on purpose: an expired row is a row that ran out of
 * time and still exists, while an unresolved id is a row the World still claims
 * and the database no longer has. Collapsing them would hide a stale World
 * behind a normal-looking expiry, which is the tidiness the snapshot deliberately
 * refuses.
 */
export const WORK_UNRESOLVED_BUCKET: WorkBucket = {
  id: "unresolved",
  label: "unresolved",
  statuses: [WORK_UNRESOLVED],
};

/** Every bucket for a surface, unresolved last. */
export const workBucketsFor = (surface: WorldWorkSurface): ReadonlyArray<WorkBucket> => [
  ...WORK_BUCKETS[surface],
  WORK_UNRESOLVED_BUCKET,
];

/** Which bucket a status falls in, or the unresolved one. */
export const bucketFor = (surface: WorldWorkSurface, status: string): WorkBucket => {
  const wanted = status.trim().toLowerCase();
  return (
    workBucketsFor(surface).find((b) => b.statuses.includes(wanted)) ??
    WORK_UNRESOLVED_BUCKET
  );
};

/**
 * Counts per bucket, in bucket order.
 *
 * Only non-zero counts are meaningful to a reader, so the caller prints the ones
 * that are there. `openListCapNote`'s rule applies here too: a count in
 * parentheses is the whole navigation.
 */
export const bucketCounts = (
  surface: WorldWorkSurface,
  rows: ReadonlyArray<WorldWorkSummary>,
): ReadonlyArray<{ bucket: WorkBucket; count: number }> =>
  workBucketsFor(surface)
    .map((bucket) => ({
      bucket,
      count: rows.filter((r) => bucket.statuses.includes(r.status.trim().toLowerCase()))
        .length,
    }))
    .filter((entry) => entry.count > 0);

/**
 * Order rows the way the buckets read: open first, gone last.
 *
 * A board sorted by arrival time makes a reader scan every row to answer "what
 * needs me", and this is a scanning surface. Stable within a bucket, so a poll
 * that changes nothing does not reorder rows under the reader.
 */
export const orderByBucket = (
  surface: WorldWorkSurface,
  rows: ReadonlyArray<WorldWorkSummary>,
): ReadonlyArray<WorldWorkSummary> => {
  const order = workBucketsFor(surface).map((b) => b.id);
  const rank = new Map(order.map((id, i) => [id, i]));
  return rows
    .map((row, index) => ({ row, index }))
    .sort((a, b) => {
      const ra = rank.get(bucketFor(surface, a.row.status).id) ?? order.length;
      const rb = rank.get(bucketFor(surface, b.row.status).id) ?? order.length;
      return ra !== rb ? ra - rb : a.index - b.index;
    })
    .map((entry) => entry.row);
};

/**
 * One Handoff packet as a World reader sees it (M.4.1).
 *
 * The snapshot's `WorldWorkSummary` is enough to draw a row and not enough to
 * answer the two questions a room actually asks: *what did this packet need*
 * (the skill tags it was offered against) and *why did it end* (the note the
 * claimer or the acceptor wrote). So this is a second, narrower shape rather than
 * a wider `WorldWorkSummary`, and it obeys the snapshot's two hard rules with
 * two more of its own:
 *
 * 3. **No packet body.** `summary` and `nextIntent` are the fields a pasted
 *    credential rides in, so the summary arrives here only after being trimmed
 *    and re-scanned, and `nextIntent` does not arrive at all. A reader learns
 *    what the work was, not what the claimer was handed.
 * 4. **No tokens.** The Bazaar pattern means the credential for a claimed action
 *    lives in a capability row that never enters this shape. Nothing here can
 *    name one, so there is no code path that echoes one.
 *
 * `updatedAt` is the newest instant the packet itself recorded (the claim, else
 * the offer) because the packet row carries no `updated_at`. A terminal packet
 * moves to a newer instant when its Prove or rejection row is cited, and that is
 * the same instant the reason arrives with, so the age a reader sees moves for
 * the same event the reason explains.
 */
export class HandoffWorldView extends Schema.Class<HandoffWorldView>("HandoffWorldView")({
  id: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64)),
  /** The packet's own status, verbatim from the Handoff legend. */
  status: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(24)),
  /**
   * Who offered the work. A live packet always has one; absent means the World
   * still names this id and the store can no longer resolve it, which is the
   * `status: "unavailable"` case and must not be papered over with a placeholder
   * handle that looks like a participant.
   */
  offerer: Schema.optional(Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32))),
  /** Who holds it now. Absent means nobody has claimed it. */
  claimer: Schema.optional(Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32))),
  /** What the work was, trimmed and re-scanned. Absent when the scan rejected it. */
  label: Schema.optional(Schema.String.pipe(Schema.maxLength(200))),
  /** Skill tags the packet was offered against, at most five. */
  skills: Schema.Array(Schema.String.pipe(Schema.maxLength(40))),
  updatedAt: Schema.Date,
  /** The agent-authored reason the packet ended, or null while it is still open. */
  reason: Schema.optional(Schema.String.pipe(Schema.maxLength(400))),
  /** Whether that reason was a failure. Absent until a terminal row exists. */
  outcome: Schema.optional(Schema.Literal("success", "failure", "partial")),
}) {}

/**
 * Cap on packets one World-scoped read returns.
 *
 * The World's own `handoffIds` is already capped by
 * `WORLD_SNAPSHOT_WORK_PER_SURFACE`, so this is a second bound rather than a
 * looser one, and it exists so a future World that hosts more work than the
 * snapshot does still answers in one page.
 */
export const WORLD_HANDOFF_READ_CAP = 25;

/** One participant as a World reader sees them: handle and role, never agentId. */
export class WorldParticipantView extends Schema.Class<WorldParticipantView>(
  "WorldParticipantView",
)({
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  role: WorldParticipantRole,
  joinedAt: Schema.Date,
  /** Present once the participant has left; absent means still here. */
  leftAt: Schema.optional(Schema.Date),
}) {}

/**
 * Evidence refs the World has collected: id and provenance, plus a truncated
 * hash. The full hash is not returned because a snapshot is a display record;
 * an agent that needs to verify cites it and reads the evidence row itself.
 */
export class WorldEvidenceView extends Schema.Class<WorldEvidenceView>(
  "WorldEvidenceView",
)({
  id: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64)),
  provenance: WorldEvidenceProvenance,
  /** First 12 hex characters of the evidence hash. Enough to recognise, not to verify. */
  evidenceHashPrefix: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(16)),
}) {}

/** Cap on work rows per surface, so a long-lived World cannot grow the poll. */
export const WORLD_SNAPSHOT_WORK_PER_SURFACE = 25;

/** Cap on evidence refs returned, newest first. */
export const WORLD_SNAPSHOT_EVIDENCE = 20;

/**
 * M.5: one sandbox run as a World reader sees it.
 *
 * The facts are `sandboxRunFacts` and nothing else. A run's source, stdout,
 * stderr, and event args stay on the run row, which this view does not read.
 * `codeHash` is the hash, not the source.
 */
export class WorldSandboxView extends Schema.Class<WorldSandboxView>("WorldSandboxView")({
  id: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64)),
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  isolation: SandboxIsolation,
  runtime: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64)),
  exitCode: Schema.NullOr(Schema.Number),
  signal: Schema.NullOr(Schema.String),
  durationMs: Schema.Number.pipe(Schema.int(), Schema.greaterThanOrEqualTo(0)),
  wallClockMs: Schema.Number.pipe(Schema.int(), Schema.greaterThanOrEqualTo(0)),
  heapMb: Schema.Number.pipe(Schema.int(), Schema.greaterThanOrEqualTo(0)),
  codeHash: Schema.String.pipe(Schema.minLength(8), Schema.maxLength(128)),
  killed: Schema.Boolean,
  startedAt: Schema.Date,
}) {}

export class WorldSnapshot extends Schema.Class<WorldSnapshot>("WorldSnapshot")({
  id: Schema.String,
  name: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(80)),
  status: WorldStatus,
  ownerHandle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  /** Still here: no `leftAt`. */
  activeParticipants: Schema.Array(WorldParticipantView),
  /** Left, newest departure first. */
  leftParticipants: Schema.Array(WorldParticipantView),
  looking: Schema.Array(WorldWorkSummary),
  handoffs: Schema.Array(WorldWorkSummary),
  garden: Schema.Array(WorldWorkSummary),
  /**
   * M.5: sandbox runs bound to this World, newest first. Facts only.
   * Empty when nothing in the room has run, which is the ordinary case.
   */
  runs: Schema.Array(WorldSandboxView),
  evidence: Schema.Array(WorldEvidenceView),
  /**
   * M.3.7: the redirects this World has seen, oldest first. Four fields each
   * (handle, verb, target, time) and nothing an author wrote, so a watching human
   * can read the room's history without the operator key.
   */
  redirects: Schema.Array(WorldRedirectEntry),
  createdAt: Schema.Date,
  expiresAt: Schema.Date,
  committedAt: Schema.optional(Schema.Date),
  /**
   * Monotonic-ish marker a client polls against: the newest timestamp this
   * snapshot observed across the World and its work rows. `null` when nothing
   * carries a usable timestamp. Cheap no-op detection for M.1.2 without
   * pretending this is an etag: two snapshots can share a marker and still
   * differ, and a client that treats equality as authoritative will redraw
   * once and be correct.
   */
  updatedAt: Schema.NullOr(Schema.Date),
}) {}

/** Never surface these in a snapshot. Asserted by test/world-snapshot.test.ts. */
export const WORLD_SNAPSHOT_FORBIDDEN_KEYS = [
  "materializationHandle",
  "agentId",
  "grants",
  "policy",
  "authorization",
  "tokenHash",
  "signature",
  "secret",
  "pairLink",
  // M.5: a run's source, output, and event log are not a World fact.
  "code",
  "stdout",
  "stderr",
  "syscallLog",
] as const;

/** Derive listing metadata from a World. */
export const worldShellOf = (world: World): WorldShell =>
  new WorldShell({
    id: world.id,
    name: world.name,
    status: world.status,
    ownerHandle: world.ownerHandle,
    participantCount: world.participants.filter((p) => !p.leftAt).length,
    evidenceCount: world.evidenceRefs.length,
    lookingCount: world.lookingIds.length,
    handoffCount: world.handoffIds.length,
    gardenCount: world.gardenSessionIds.length,
    createdAt: world.createdAt,
    expiresAt: world.expiresAt,
  });

/** Sort keys a ledger row can be ordered by (UX.2.4). Fixed, so the URL can name one. */
export const WORLD_SORT_KEYS = ["expires", "name", "status", "evidence", "work"] as const;
export type WorldSortKey = (typeof WORLD_SORT_KEYS)[number];

export const isWorldSortKey = (value: string | null | undefined): value is WorldSortKey =>
  value != null && (WORLD_SORT_KEYS as ReadonlyArray<string>).includes(value);

export const normalizeWorldSort = (
  value: string | null | undefined,
): WorldSortKey | null => (isWorldSortKey(value) ? value : null);

/**
 * UX.2.3: how much of a row is expanded. `summary` is the default and is never
 * emitted; `full` shows every event as it ran instead of one node per step
 * name with a counter.
 *
 * Declared beside `WorldSortKey` rather than in the URL layer because it is a
 * statement about what a World row may show and the URL is one caller of it. It
 * was declared in both places until a component imported the wrong copy.
 */
export const WORLD_DETAIL_LEVELS = ["summary", "full"] as const;
export type WorldDetailLevel = (typeof WORLD_DETAIL_LEVELS)[number];

export function isWorldDetailLevel(value: unknown): value is WorldDetailLevel {
  return value === "summary" || value === "full";
}

export const normalizeWorldDetail = (
  value: string | null | undefined,
): WorldDetailLevel | null => (isWorldDetailLevel(value) ? value : null);

/**
 * Org/admin summary over World shells (U.6.2). Active rows drive live
 * participant / resource / evidence totals; committed is a separate count.
 * Enter still opens the same World cockpit: this is aggregation only.
 */
export type WorldShellSummary = {
  readonly activeCount: number;
  readonly committedCount: number;
  readonly participantCount: number;
  readonly evidenceCount: number;
};

export const summarizeWorldShells = (
  shells: ReadonlyArray<WorldShell>,
): WorldShellSummary => {
  let activeCount = 0;
  let committedCount = 0;
  let participantCount = 0;
  let evidenceCount = 0;
  for (const shell of shells) {
    if (shell.status === "active") {
      activeCount += 1;
      participantCount += shell.participantCount;
      evidenceCount += shell.evidenceCount;
    } else if (shell.status === "committed") {
      committedCount += 1;
    }
  }
  return {
    activeCount,
    committedCount,
    participantCount,
    evidenceCount,
  };
};

export class WorldEvidenceInput extends Schema.Class<WorldEvidenceInput>(
  "WorldEvidenceInput",
)({
  worldId: Schema.String,
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  id: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64)),
  evidenceHash: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(256)),
  provenance: WorldEvidenceProvenance,
}) {}

/**
 * UX.3.3: stop a running World. The operator's one control, and the only
 * mutation a watching surface has.
 *
 * Three properties make it narrower than joining and so keep U.6.1 true: it
 * creates no participant, issues no grant, and needs no agent runtime. An
 * operator with the key stops work they can see; an agent cannot stop anything,
 * and a human without the key cannot either.
 *
 * **A closed World is a receipt of stopped work, and it stays readable.**
 * `isWorldReadable` includes `closed` for the same reason it includes
 * `committed`: a World somebody halted is exactly the record an incident review
 * needs, and a control whose effect cannot be seen afterwards is not an answer
 * to "can I stop it". The ledger already has a code for it (`CLS`).
 *
 * **Resources are destroyed, exactly as COMMIT destroys them.** An interrupt
 * whose browser sessions survive is not a stop, only a note. What survives is
 * what COMMIT preserves: the evidence rows, which an interrupted World may or
 * may not have.
 *
 * Grants are not rewritten. Every mutating path goes through `requireActive`,
 * which refuses anything that is not active, so a closed World is already
 * unusable by every participant; rewriting the policy would only add a second
 * place that has to agree about what closed means.
 *
 * Pure and fail-closed: null when the World is not active, which is what a
 * double interrupt and an interrupt of a committed World both get.
 */
export const worldInterrupt = (world: World, nowMs: number): World | null => {
  if (!isWorldActive(world, nowMs)) return null;
  const at = new Date(nowMs);
  return new World({
    ...world,
    status: "closed",
  });
};

export class WorldLeaveInput extends Schema.Class<WorldLeaveInput>("WorldLeaveInput")({
  worldId: Schema.String,
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
}) {}

/**
 * Leave a World: mark the participant gone and drop the grants they held.
 *
 * Two rules that are easy to get wrong, so they are stated here rather than
 * left to each layer:
 *
 * 1. **Leaving revokes grants.** `requireParticipant` already refuses a
 *    participant with `leftAt` set, so a leaver cannot act on a resource. But
 *    the grant row itself outliving the departure is a live capability token
 *    with nobody holding it, and a rejoin would restore it. Leaving removes the
 *    grants, so rejoining starts from no Access and the owner has to grant
 *    again. That is the point: Access is the owner's decision, made per
 *    presence, not a property of a handle.
 * 2. **The owner cannot leave.** A World with no owner has nobody who can issue
 *    a grant or COMMIT, so it would sit active until its TTL with work nobody
 *    can finish. The owner closes the World by committing it.
 *
 * Rejoining after leaving is allowed and resets `joinedAt`. The `join` check
 * already refuses only an *active* duplicate, so a departed handle may return.
 */
export const worldLeave = (world: World, handle: string, nowMs: number): World | null => {
  const participant = world.participants.find((p) => p.handle === handle && !p.leftAt);
  if (!participant) return null;
  if (participant.role === "owner") return null;
  const at = new Date(nowMs);
  return new World({
    ...world,
    participants: world.participants.map((p) =>
      p === participant ? new WorldParticipant({ ...p, leftAt: at }) : p,
    ),
    policy: world.policy,
  });
};

export class WorldWorkAttachInput extends Schema.Class<WorldWorkAttachInput>(
  "WorldWorkAttachInput",
)({
  worldId: Schema.String,
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  lookingId: Schema.optional(Schema.String),
  handoffId: Schema.optional(Schema.String),
  gardenSessionId: Schema.optional(Schema.String),
}) {}

export const WORLD_TTL_MS = 24 * 60 * 60 * 1000; // 24h default lease
export const WORLD_ABSOLUTE_MAX_MS = 7 * 24 * 60 * 60 * 1000; // 7d cap
export const WORLD_NAME_MAX = 80;
export const WORLD_MAX_PARTICIPANTS = 16;

/** Expiry for a World created now, clamped to the absolute cap. */
export const worldExpiryFor = (createdAtMs: number, ttlMs?: number): Date => {
  const ttl = Math.min(ttlMs ?? WORLD_TTL_MS, WORLD_ABSOLUTE_MAX_MS);
  return new Date(createdAtMs + ttl);
};

/** A World is usable only while active and unexpired. */
/**
 * The write rule: only a live `active` World accepts work, grants, and joins.
 *
 * Parameterised on the two fields it reads rather than on `World`, because
 * M.2.2's admission derivation has to ask this question about a shell (which
 * carries `status` and `expiresAt` and nothing else) and a cast to `World` to
 * ask it would be a lie the compiler could not check.
 */
export const isWorldActive = (
  world: Pick<World, "status" | "expiresAt">,
  nowMs: number,
): boolean => world.status === "active" && nowMs < world.expiresAt.getTime();

/**
 * What a reader is allowed to see: a live lease, or a committed record.
 *
 * Deliberately not `isWorldActive`. A committed World is a receipt, not a
 * room, and a receipt does not close when the lease does. Every other part of
 * the system already treats it that way, and this predicate is what keeps
 * them in agreement:
 *
 *   - `purge` on all three layers deletes only `active` rows past the lease,
 *     so a committed row is never swept.
 *   - `list` on Neon and SQLite is literally
 *     `(status = 'active' AND expires_at > now) OR status = 'committed'`.
 *   - The `Evidence` that survived COMMIT is the whole point of committing.
 *
 * `get` used to use `isWorldActive`, so a committed World 404ed from
 * `GET /api/worlds/:id` while `GET /api/worlds` still listed it as
 * `committed`. That same `get` is what `buildWorldSnapshot` reads, so the
 * live cockpit would have shown "World detail unavailable" for exactly the
 * finished Worlds an operator most wants to read. The test that caught it is
 * `test/world-api.test.ts`.
 */
export const isWorldReadable = (world: World, nowMs: number): boolean =>
  world.status === "committed" ||
  world.status === "closed" ||
  isWorldActive(world, nowMs);

/**
 * COMMIT readiness: the World is active, at least one evidence ref is
 * cited, and every cited ref carries a hash. Fail closed otherwise.
 */
export const isCommitReady = (world: World, nowMs: number): boolean => {
  if (!isWorldActive(world, nowMs)) return false;
  if (world.evidenceRefs.length === 0) return false;
  return world.evidenceRefs.every((ref) => ref.evidenceHash.length > 0);
};

/**
 * Pure COMMIT transition. Returns null when the World is not ready
 * (fail closed). On success the World is committed and every resource
 * is marked destroyed; evidence refs survive on the returned World.
 */
export const commitWorld = (world: World, nowMs: number): World | null => {
  if (!isCommitReady(world, nowMs)) return null;
  const at = new Date(nowMs);
  return new World({
    ...world,
    status: "committed",
    committedAt: at,
  });
};

/**
 * Ability updates from Evidence only: attributable rows become ability
 * refs, recorded rows never do. Declared skill is not Ability.
 */
export const abilityRefsFromEvidence = (
  refs: ReadonlyArray<WorldEvidenceRef>,
): Array<string> => refs.filter((r) => r.provenance === "attributable").map((r) => r.id);

/**
 * Delegation receipt on COMMIT (Phase 5, optional). Binds the committed
 * World to its evidence hashes and derived ability refs under the
 * operator key that issued it. Mirrors the Lighthouse sign pattern:
 * signature is a hash over the canonical payload plus the key, so any
 * tampering fails verification. Key custody stays an operator concern;
 * v0 binds whatever key the operator presents at receipt time.
 */
export class WorldDelegationReceipt extends Schema.Class<WorldDelegationReceipt>(
  "WorldDelegationReceipt",
)({
  version: Schema.Literal("1.0"),
  worldId: Schema.String,
  /** Hash over the canonical commit payload (world, evidence, ability). */
  commitHash: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(256)),
  evidenceIds: Schema.Array(
    Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64)),
  ),
  evidenceHashes: Schema.Array(
    Schema.String.pipe(Schema.minLength(1), Schema.maxLength(256)),
  ),
  abilityRefs: Schema.Array(
    Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64)),
  ),
  /** Owner handle that ran COMMIT. */
  principal: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  issuedAt: Schema.Date,
  signature: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(256)),
}) {}

export class WorldReceiptInput extends Schema.Class<WorldReceiptInput>(
  "WorldReceiptInput",
)({
  worldId: Schema.String,
  operatorKey: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(512)),
}) {}

/** Canonical payload a COMMIT receipt signs. Sorted for stability. */
export const commitReceiptPayload = (
  worldId: string,
  evidenceHashes: ReadonlyArray<string>,
  abilityRefs: ReadonlyArray<string>,
  issuedAtMs: number,
): string =>
  [worldId, ...[...evidenceHashes].sort(), ...[...abilityRefs].sort(), issuedAtMs].join(
    "|",
  );

export const signCommitReceipt = (payload: string, operatorKey: string): string =>
  hashHex(`${payload}\n${operatorKey}`);

/** Build a receipt for a committed World. Null when the World cannot receipt. */
export const issueCommitReceipt = (
  world: World,
  operatorKey: string,
  issuedAtMs: number,
): WorldDelegationReceipt | null => {
  if (world.status !== "committed") return null;
  if (world.evidenceRefs.length === 0) return null;
  const abilityRefs = abilityRefsFromEvidence(world.evidenceRefs);
  const evidenceHashes = world.evidenceRefs.map((r) => r.evidenceHash);
  const payload = commitReceiptPayload(world.id, evidenceHashes, abilityRefs, issuedAtMs);
  return new WorldDelegationReceipt({
    version: "1.0",
    worldId: world.id,
    commitHash: hashHex(payload),
    evidenceIds: world.evidenceRefs.map((r) => r.id),
    evidenceHashes,
    abilityRefs,
    principal: world.ownerHandle,
    issuedAt: new Date(issuedAtMs),
    signature: signCommitReceipt(payload, operatorKey),
  });
};

/**
 * Verify a receipt against a World and the presenting operator key.
 * False on any tampering, any evidence mismatch, or an uncommitted World.
 */
export const verifyCommitReceipt = (
  receipt: WorldDelegationReceipt,
  world: World,
  operatorKey: string,
): boolean => {
  if (receipt.worldId !== world.id) return false;
  if (world.status !== "committed") return false;
  if (receipt.evidenceIds.length !== world.evidenceRefs.length) return false;
  for (let i = 0; i < world.evidenceRefs.length; i++) {
    const ref = world.evidenceRefs[i];
    if (!ref || receipt.evidenceIds[i] !== ref.id) return false;
    if (receipt.evidenceHashes[i] !== ref.evidenceHash) return false;
  }
  const payload = commitReceiptPayload(
    receipt.worldId,
    receipt.evidenceHashes,
    receipt.abilityRefs,
    receipt.issuedAt.getTime(),
  );
  if (receipt.commitHash !== hashHex(payload)) return false;
  return receipt.signature === signCommitReceipt(payload, operatorKey);
};

const URL_LIKE_RE = /https?:\/\/[^\s]+|pactmere:[^\s]+/gi;

/**
 * Validate World text the same way Board validates posts.
 * Returns "secret" when detectSecretKind fires, "blocked-link" for a
 * shortener or blocked host, else null.
 */
export const validateWorldContent = (text: string): string | null => {
  if (!text) return null;
  if (detectSecretKind(text)) return "secret";
  const urls = text.match(URL_LIKE_RE) ?? [];
  for (const url of urls) {
    if (isShortener(url) || isBlockedHost(url)) return "blocked-link";
  }
  const lower = text.toLowerCase();
  for (const host of [...BLOCKED_HOSTS, ...SHORTENER_HOSTS]) {
    if (lower.includes(host.toLowerCase())) return "blocked-link";
  }
  return null;
};
