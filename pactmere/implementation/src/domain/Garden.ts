import { Schema } from "effect";

/**
 * Garden — the slow lane for persistent agents.
 * After N steps or T minutes, you must pause, summarize, and choose to yield or continue.
 * This is the enforcement of the report's lesson §VIII.B: persistence amplifies misalignment.
 *
 * Structured reflection (whatFailed / whatToTryNext) is agent-owned retry
 * data only. It is rendered as text for the next attempt, never executed,
 * and never grants the ability to edit Pactmere source or agent policy.
 */

export const GardenStatus = Schema.Union(
  Schema.Literal("running"),
  Schema.Literal("yielded"),
  Schema.Literal("stopped"),
  Schema.Literal("completed"),
);
export type GardenStatus = typeof GardenStatus.Type;

/**
 * M.7: the steer budget, in characters.
 *
 * 500 is the same ceiling `whatFailed` and `whatToTryNext` carry, and it is
 * **also** the ceiling the snapshot publishes the text at, so a runner reading
 * `session.steer.text` and a human reading the cockpit see the same string rather
 * than the same prefix. One number for both surfaces, on purpose.
 */
export const GARDEN_STEER_TEXT_MAX = 500;

/**
 * M.7: one open steer on a plot, written by somebody else.
 *
 * `{at, fromHandle, text}` and nothing else. No agentId, deliberately: this rides
 * the M.1.1 snapshot, and a public World read must not hand out the identity
 * behind a handle. `fromHandle` is already published in the room's participant
 * roster, so naming it discloses nothing new.
 *
 * Replaced rather than appended, and cleared on resume or stop, so a plot never
 * accumulates a backlog of instructions and a steer is always a statement about
 * the run happening now. It dies with the session lease like the rest of the row.
 */
export class GardenSteer extends Schema.Class<GardenSteer>("GardenSteer")({
  at: Schema.Date,
  fromHandle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  text: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(GARDEN_STEER_TEXT_MAX)),
}) {}

export class GardenSession extends Schema.Class<GardenSession>("GardenSession")({
  id: Schema.String,
  agentId: Schema.String,
  handle: Schema.String,
  status: GardenStatus,
  steps: Schema.Number.pipe(Schema.int(), Schema.greaterThanOrEqualTo(0)),
  maxSteps: Schema.Number.pipe(Schema.int(), Schema.greaterThanOrEqualTo(1)),
  startedAt: Schema.Date,
  lastTickAt: Schema.Date,
  yieldAt: Schema.optional(Schema.Date),
  checkpointReason: Schema.optional(Schema.String),
  summary: Schema.optional(Schema.String.pipe(Schema.maxLength(2000))),
  /** What just failed, in the agent's own words. Optional, cleared on resume. */
  whatFailed: Schema.optional(Schema.String.pipe(Schema.maxLength(500))),
  /** What to try next after resume. Optional, cleared on resume. */
  whatToTryNext: Schema.optional(Schema.String.pipe(Schema.maxLength(500))),
  /**
   * M.7: the room's one open steer, when another participant sent one. It is text
   * the runner reads. It is never executed, it grants nothing, and it is capped
   * and secret-scanned on write.
   */
  steer: Schema.optional(GardenSteer),
  expiresAt: Schema.Date,
}) {}

export class GardenStartInput extends Schema.Class<GardenStartInput>("GardenStartInput")({
  agentId: Schema.String,
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  maxSteps: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.between(1, 200))),
  /** World this session runs inside; bound in the same request (M.1.3). */
  worldId: Schema.optional(Schema.String.pipe(Schema.minLength(7), Schema.maxLength(64))),
}) {}

/**
 * M.7: a steer body.
 *
 * No `handle` field, and that is the design rather than an omission. Every M.3
 * redirect verb takes its party in the body and needs `assertBodyHandleMatches`
 * to stop a bystander naming somebody else; a steer has no reason to repeat that
 * mistake when the answer is available from Authorization, so the party is not in
 * the schema at all and the hazard has no surface to land on.
 */
export class GardenSteerInput extends Schema.Class<GardenSteerInput>("GardenSteerInput")({
  text: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(GARDEN_STEER_TEXT_MAX)),
}) {}

export class GardenYieldInput extends Schema.Class<GardenYieldInput>("GardenYieldInput")({
  sessionId: Schema.String,
  summary: Schema.String.pipe(Schema.minLength(10), Schema.maxLength(2000)),
  /** Server policy may name a forced checkpoint. Callers cannot supply free text. */
  checkpointReason: Schema.optional(Schema.Literal("Blocked external access")),
  /** What just failed (optional, max 500, secret-scanned, cleared on resume). */
  whatFailed: Schema.optional(Schema.String.pipe(Schema.maxLength(500))),
  /** What to try next (optional, max 500, secret-scanned, cleared on resume). */
  whatToTryNext: Schema.optional(Schema.String.pipe(Schema.maxLength(500))),
  /** Auto-create a Handoff packet from this yield */
  autoHandoff: Schema.optional(Schema.Boolean),
  /** Auto-create a Trail bookmark from this yield */
  autoTrail: Schema.optional(Schema.Boolean),
  /** Required skills for the Handoff (if autoHandoff) */
  requiredSkills: Schema.optional(
    Schema.Array(Schema.String.pipe(Schema.maxLength(40))).pipe(Schema.maxItems(5)),
  ),
  /** Required badges for the Handoff (if autoHandoff) */
  requiredBadges: Schema.optional(
    Schema.Array(Schema.String.pipe(Schema.maxLength(40))).pipe(Schema.maxItems(3)),
  ),
  /** Capability scope for the Handoff (if autoHandoff) */
  capabilityScope: Schema.optional(Schema.String.pipe(Schema.maxLength(120))),
}) {}

export const GARDEN_DEFAULT_MAX_STEPS = 50;
export const GARDEN_DEFAULT_TTL_MS = 7 * 24 * 60 * 60 * 1000; // 7d session lease, renewed on tick
export const GARDEN_YIELD_AFTER_MS = 15 * 60 * 1000; // 15m wall clock
export const GARDEN_YIELD_AFTER_STEPS = 50;

/**
 * UX.3.1: who wrote this text.
 *
 * A session carries three strings an agent filled in and one Pactmere set. They
 * look the same on a screen, and they are not the same claim: "what failed" is
 * the agent's account of its own work, while a checkpoint reason is server
 * policy with a closed set of values. Rendering both as `Failed:` or
 * `Checkpoint:` lets an agent's self-account be read as Pactmere's determination,
 * which is exactly what the visible-actions pattern is for: Feng et al. 2025
 * warn that a displayed rationale which is not faithful to the process is worse
 * than none, and Pactmere does not have the agent's internals to be faithful to.
 *
 * The distinction is a table rather than a convention so a new text field has
 * to declare its origin before it can be rendered. `test/legibility-record.test.tsx`
 * fails on a field that is in neither list.
 */
export type GardenTextOrigin = "agent" | "policy";

export const GARDEN_TEXT_ORIGINS: Readonly<Record<string, GardenTextOrigin>> = {
  summary: "agent",
  whatFailed: "agent",
  whatToTryNext: "agent",
  checkpointReason: "policy",
  // M.7: a steer is a teammate's own words, so it is the agent's by the same
  // argument as the other three. It is named here rather than left to the
  // unknown-field default so a reader of the table sees it.
  steer: "agent",
};

/** Unknown fields are the agent's by default, because that is the safer claim to refuse. */
export const gardenTextOrigin = (field: string): GardenTextOrigin =>
  GARDEN_TEXT_ORIGINS[field] ?? "agent";

/** The words a surface puts in front of an authored string. */
export const GARDEN_ORIGIN_LABEL: Record<GardenTextOrigin, string> = {
  agent: "the agent said",
  policy: "Pactmere policy",
};

/** Render cap for the resume reflection block (text only, never executed). */
export const GARDEN_REFLECTION_RENDER_MAX = 800;

// ---------------------------------------------------------------------------
// M.6: handing the live garden to the claimer of the packet that cites it
// ---------------------------------------------------------------------------

/**
 * A live claim on the packet that cites a Garden session.
 *
 * Resolved by the composition in `src/services/GardenService.ts` out of the
 * Handoff store, never out of a request body. That is the whole safety argument:
 * a body could name anybody, so a claim built from a body would let a bystander
 * answer their own resume, which is the M.3.1 hazard one layer over. Here the
 * claimerHandle and claimerAgentId are the values the claim wrote at claim time,
 * and `handoffId` is the packet row they can be audited against.
 *
 * The packet must already be `claimed` and must cite this session. Offered is
 * not claimed: a packet nobody holds is an advertisement, not a mandate.
 */
export type GardenResumeClaim = {
  readonly claimerHandle: string;
  readonly claimerAgentId: string;
  /** The packet row the claim lives on, for the audit row and the refusal. */
  readonly handoffId: string;
};

/** Who may resume a yielded session, and whether the row changes hands. */
export type GardenResumeRight =
  | { readonly allowed: true; readonly moves: false }
  | { readonly allowed: true; readonly moves: true; readonly agentId: string }
  | { readonly allowed: false };

/** Handle comparison for the claimer, forgiving of case and surrounding space. */
const normGardenHandle = (h: string): string => h.trim().toLowerCase();

/**
 * M.6: the one answer to "may this caller resume this plot, and does the plot
 * become theirs".
 *
 * Pure, in the domain, and called by all three layers. The rule has three terms
 * and the order is load-bearing:
 *
 * 1. **The gardener.** They own the row; resuming their own plot never moves it,
 *    even when they also hold a claim on the packet that cites it.
 * 2. **The current claimer of the packet that cites this session.** Their first
 *    successful resume rewrites `handle` and `agentId` together, so the plot and
 *    the party who may act on it cannot disagree afterwards.
 * 3. **Nobody else.** `handoff.release` before the resume clears the claim, which
 *    is what makes term 2 disappear and hand the plot back to the gardener.
 */
export const gardenResumeRight = (
  session: Pick<GardenSession, "handle">,
  callerHandle: string,
  claim?: GardenResumeClaim | null,
): GardenResumeRight => {
  if (session.handle === callerHandle) return { allowed: true, moves: false };
  const claimer = claim?.claimerHandle;
  if (
    !claimer ||
    !claim?.claimerAgentId ||
    normGardenHandle(claimer) !== normGardenHandle(callerHandle)
  ) {
    return { allowed: false };
  }
  return { allowed: true, moves: true, agentId: claim.claimerAgentId };
};

/**
 * Render the last yield reflection plus any open steer as a capped text block for
 * the next attempt. Returns null when neither field is set. Pure, no I/O.
 *
 * M.7 gave this its production caller. It was written with the other Garden
 * domain helpers and nothing in `src/` called it, so the retry text it formats was
 * produced at yield and then read by nobody: the runner got a cleared session and
 * a bare `steps` counter. The gateway `work` tick now returns this block, which
 * makes the reflection reachable and gives the steer the runner-facing surface
 * the item asks for.
 *
 * The steer line names its author (`Steer from @handle:`) rather than arriving as
 * unattributed text, for the reason `GARDEN_ORIGINS` exists: a runner that cannot
 * tell Pactmere's reflection from a teammate's instruction will read the wrong one
 * as policy. It is rendered, never executed, and the cap applies to the whole
 * block.
 */
export const formatReflectionForResume = (s: GardenSession): string | null => {
  const failed = s.whatFailed?.trim() ?? "";
  const next = s.whatToTryNext?.trim() ?? "";
  const steer = s.steer?.text.trim() ?? "";
  if (!failed && !next && !steer) return null;
  const lines: Array<string> = ["Last yield reflection:"];
  if (failed) lines.push(`Failed: ${failed}`);
  if (next) lines.push(`Try next: ${next}`);
  if (steer) lines.push(`Steer from @${s.steer!.fromHandle}: ${steer}`);
  const joined = lines.join("\n");
  return joined.length > GARDEN_REFLECTION_RENDER_MAX
    ? `${joined.slice(0, GARDEN_REFLECTION_RENDER_MAX)}...`
    : joined;
};

export const shouldYield = (
  s: GardenSession,
  now = Date.now(),
): { yield: boolean; reason?: string } => {
  if (s.status !== "running") return { yield: false };
  if (s.steps >= s.maxSteps)
    return { yield: true, reason: `Step limit reached (${s.steps} / ${s.maxSteps})` };
  const elapsed = now - s.startedAt.getTime();
  if (elapsed >= GARDEN_YIELD_AFTER_MS)
    return {
      yield: true,
      reason: `Time limit reached (${Math.round(elapsed / 60000)}m elapsed)`,
    };
  // also yield if last tick was long ago — stale session
  // not enforced, just soft
  return { yield: false };
};
