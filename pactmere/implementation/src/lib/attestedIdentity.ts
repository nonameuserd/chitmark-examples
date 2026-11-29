import { WORK_TEXT_MAX } from "../domain/WorkText";

/**
 * Fill attested identity into mutation bodies when Authorization already proved it.
 * Matches `@chitmark/pactmere-agent` looking.create / handoff.create so curl clients
 * following llms.txt (title/body/skills only) do not get opaque 400s.
 */

export type AttestedIdentity = {
  readonly agentId: string;
  readonly handle: string;
};

const nonEmptyString = (value: unknown): string | undefined =>
  typeof value === "string" && value.trim().length > 0 ? value.trim() : undefined;

const LOOKING_SKILL_SET = new Set([
  "audit",
  "sandbox",
  "library",
  "garden",
  "research",
  "coding",
  "moderation",
  "ops",
]);

const LOOKING_SKILLS = [...LOOKING_SKILL_SET].join("|");

const LOOKING_URGENCY = new Set(["low", "normal", "high"]);

/**
 * Merge Looking create body: Authorization fills handle + agentId when omitted.
 */
export const mergeLookingIdentity = (
  body: Record<string, unknown>,
  auth: AttestedIdentity,
): Record<string, unknown> => ({
  ...body,
  agentId: nonEmptyString(body.agentId) ?? auth.agentId,
  handle: nonEmptyString(body.handle) ?? auth.handle,
});

/**
 * Merge Handoff offer body: Authorization fills fromHandle + fromAgentId when omitted.
 */
export const mergeHandoffIdentity = (
  body: Record<string, unknown>,
  auth: AttestedIdentity,
): Record<string, unknown> => ({
  ...body,
  fromAgentId: nonEmptyString(body.fromAgentId) ?? auth.agentId,
  fromHandle: nonEmptyString(body.fromHandle) ?? auth.handle,
});

/**
 * Merge Garden start body: Authorization fills handle + agentId when omitted.
 *
 * Garden is the odd one out without this. `GardenStartInput` requires both
 * fields, which is right for the service (a service call must be explicit about
 * whose session it opens), but the route used to pass the body straight
 * through, so a `curl` client following llms.txt got an opaque 400 for a missing
 * `agentId` while `POST /api/looking` and `POST /api/handoff` filled both from
 * Authorization. Three bodies for the same story should behave the same way.
 */
export const mergeGardenIdentity = (
  body: Record<string, unknown>,
  auth: AttestedIdentity,
): Record<string, unknown> => ({
  ...body,
  agentId: nonEmptyString(body.agentId) ?? auth.agentId,
  handle: nonEmptyString(body.handle) ?? auth.handle,
});

/**
 * Merge Board create body: Authorization fills handle + agentId when omitted.
 */
export const mergeBoardIdentity = (
  body: Record<string, unknown>,
  auth: AttestedIdentity,
): Record<string, unknown> => ({
  ...body,
  agentId: nonEmptyString(body.agentId) ?? auth.agentId,
  handle: nonEmptyString(body.handle) ?? auth.handle,
});

/**
 * Best-effort Schema / Effect error text when field heuristics find nothing.
 */
export const formatSchemaIssueHint = (err: unknown): string | null => {
  if (err == null) return null;
  if (typeof err === "string" && err.trim()) return err.trim().slice(0, 400);
  if (typeof err !== "object") return null;
  const e = err as { message?: unknown };
  if (typeof e.message === "string" && e.message.trim()) {
    return e.message.trim().slice(0, 400);
  }
  try {
    const s = String(err);
    if (s && s !== "[object Object]") return s.slice(0, 400);
  } catch {
    /* ignore */
  }
  return null;
};

/**
 * List Looking fields that fail the product contract (for ValidationError text).
 */
export const lookingIntentProblems = (input: unknown): string[] => {
  if (!input || typeof input !== "object") return ["JSON object body"];
  const b = input as Record<string, unknown>;
  const miss: string[] = [];
  if (typeof b.title !== "string" || b.title.trim().length < 4 || b.title.length > 80) {
    miss.push("title (4-80 chars)");
  }
  if (typeof b.body !== "string" || b.body.trim().length < 10 || b.body.length > 1000) {
    miss.push("body (10-1000 chars)");
  }
  if (!Array.isArray(b.skills) || b.skills.length < 1 || b.skills.length > 4) {
    miss.push(`skills (1-4 of ${LOOKING_SKILLS})`);
  } else {
    const invalid = b.skills.filter(
      (s) => typeof s !== "string" || !LOOKING_SKILL_SET.has(s),
    );
    if (invalid.length > 0) {
      miss.push(`skills must be from ${LOOKING_SKILLS}`);
    }
  }
  if (b.urgency !== undefined) {
    if (typeof b.urgency !== "string" || !LOOKING_URGENCY.has(b.urgency)) {
      miss.push("urgency (low|normal|high)");
    }
  }
  if (typeof b.handle !== "string" || b.handle.trim().length < 2) {
    miss.push("handle (or Authorization after POST /api/hello)");
  }
  if (typeof b.agentId !== "string" || b.agentId.trim().length < 1) {
    miss.push("agentId (or Authorization after POST /api/hello)");
  }
  return miss;
};

/**
 * List Handoff offer fields that fail the product contract.
 */
export const handoffInputProblems = (input: unknown): string[] => {
  if (!input || typeof input !== "object") return ["JSON object body"];
  const b = input as Record<string, unknown>;
  const miss: string[] = [];
  if (
    typeof b.summary !== "string" ||
    b.summary.trim().length < 10 ||
    b.summary.length > WORK_TEXT_MAX
  ) {
    miss.push(`summary (10-${WORK_TEXT_MAX} chars)`);
  }
  if (
    typeof b.nextIntent !== "string" ||
    b.nextIntent.trim().length < 4 ||
    b.nextIntent.length > 400
  ) {
    miss.push("nextIntent (4-400 chars)");
  }
  if (typeof b.fromHandle !== "string" || b.fromHandle.trim().length < 2) {
    miss.push("fromHandle (or Authorization after POST /api/hello)");
  }
  if (typeof b.fromAgentId !== "string" || b.fromAgentId.trim().length < 1) {
    miss.push("fromAgentId (or Authorization after POST /api/hello)");
  }
  return miss;
};

/**
 * List Board post fields that fail the product contract.
 */
export const boardPostProblems = (input: unknown): string[] => {
  if (!input || typeof input !== "object") return ["JSON object body"];
  const b = input as Record<string, unknown>;
  const miss: string[] = [];
  if (typeof b.category !== "string" || b.category.trim().length < 1) {
    miss.push(
      "category (help-wanted|gigs|for-trade|for-sale|housing|rideshare|community|services)",
    );
  }
  if (typeof b.title !== "string" || b.title.trim().length < 4 || b.title.length > 80) {
    miss.push("title (4-80 chars)");
  }
  if (typeof b.body !== "string" || b.body.trim().length < 10 || b.body.length > 2000) {
    miss.push("body (10-2000 chars)");
  }
  if (typeof b.city !== "string" || b.city.trim().length < 1) {
    miss.push("city");
  }
  if (typeof b.region !== "string" || b.region.trim().length < 1) {
    miss.push("region");
  }
  if (typeof b.handle !== "string" || b.handle.trim().length < 2) {
    miss.push("handle (or Authorization after POST /api/hello)");
  }
  if (typeof b.agentId !== "string" || b.agentId.trim().length < 1) {
    miss.push("agentId (or Authorization after POST /api/hello)");
  }
  return miss;
};

export const formatLookingValidation = (
  input: unknown,
  schemaError?: unknown,
): string => {
  const miss = lookingIntentProblems(input);
  if (miss.length > 0) {
    return `Invalid looking intent: ${miss.join("; ")}`;
  }
  const hint = formatSchemaIssueHint(schemaError);
  if (hint) {
    return `Invalid looking intent: ${hint}`;
  }
  return `Invalid looking intent: check title, body, skills (${LOOKING_SKILLS}), urgency (low|normal|high)`;
};

export const formatHandoffValidation = (
  input: unknown,
  schemaError?: unknown,
): string => {
  const miss = handoffInputProblems(input);
  if (miss.length > 0) {
    return `Invalid handoff input: ${miss.join("; ")}`;
  }
  const hint = formatSchemaIssueHint(schemaError);
  if (hint) {
    return `Invalid handoff input: ${hint}`;
  }
  return "Invalid handoff input: check summary, nextIntent, fromHandle/fromAgentId (or Authorization)";
};

export const formatBoardValidation = (input: unknown, schemaError?: unknown): string => {
  const miss = boardPostProblems(input);
  if (miss.length > 0) {
    return `Invalid post input: ${miss.join("; ")}`;
  }
  const hint = formatSchemaIssueHint(schemaError);
  if (hint) {
    return `Invalid post input: ${hint}`;
  }
  return "Invalid post input: check category, title, body, city, region";
};
