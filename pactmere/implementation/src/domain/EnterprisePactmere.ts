import { Schema } from "effect";
import {
  compareIdentityLevels,
  IDENTITY_LEVEL_LABELS,
  type IdentityLevel,
} from "./IdentityLevel";
import {
  isWorldActive,
  WORLD_ABSOLUTE_MAX_MS,
  WORLD_MAX_PARTICIPANTS,
  WorldAdmissionView,
  WorldVerdictView,
  type WorldStatus,
} from "./World";

/**
 * Enterprise Pactmere: a persistent private deployment shell around
 * ephemeral Worlds (Phase 7). Same World model; the deployment adds
 * identity, global policy templates, audit export, and an agent
 * allowlist. It never extends a World lease, never renames a Swarm,
 * and is never called a "personal Pactmere".
 *
 * Objects only: no provisioning, no SSO, no network calls. Worlds stay
 * ephemeral; onboarding is allowlisting, never access, and a deployment
 * holds no shelf of named Worlds.
 */

export const DeploymentKind = Schema.Union(
  Schema.Literal("pactmere_cloud"),
  Schema.Literal("dedicated"),
  Schema.Literal("self_hosted"),
  Schema.Literal("regulated"),
);
export type DeploymentKind = typeof DeploymentKind.Type;

export const DeploymentStatus = Schema.Union(
  Schema.Literal("active"),
  Schema.Literal("suspended"),
  Schema.Literal("retired"),
);
export type DeploymentStatus = typeof DeploymentStatus.Type;

export const ExternalRuntime = Schema.Union(
  Schema.Literal("openai"),
  Schema.Literal("anthropic"),
  Schema.Literal("internal"),
  Schema.Literal("vendor"),
  Schema.Literal("other"),
);
export type ExternalRuntime = typeof ExternalRuntime.Type;

export class EnterpriseDeployment extends Schema.Class<EnterpriseDeployment>(
  "EnterpriseDeployment",
)({
  id: Schema.String.pipe(
    Schema.minLength(5),
    Schema.maxLength(64),
    Schema.startsWith("dep_"),
  ),
  name: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(80)),
  kind: DeploymentKind,
  status: DeploymentStatus,
  ownerOrg: Schema.optional(
    Schema.String.pipe(Schema.minLength(2), Schema.maxLength(80)),
  ),
  createdAt: Schema.Date,
}) {}

/** Global policy template for a deployment. Floors, never ceilings over Worlds. */
export class DeploymentPolicy extends Schema.Class<DeploymentPolicy>("DeploymentPolicy")({
  deploymentId: Schema.String,
  maxWorlds: Schema.Number.pipe(Schema.int(), Schema.positive()),
  /** World TTL cap for this deployment. Never above the protocol absolute. */
  maxWorldTtlMs: Schema.Number.pipe(Schema.int(), Schema.positive()),
  /** Members must hold operator attestation or better. */
  requireAttested: Schema.Boolean,
  /**
   * UX.1.5: may actors publish Atlas presence in this deployment at all.
   *
   * Required, not optional: a policy that forgot the field fails to decode
   * rather than defaulting into publishing city-level location. Absent means
   * the deployment has not answered the question, and the answer that keeps
   * location private is no.
   */
  atlasEnabled: Schema.Boolean,
}) {}

/** A deployment may publish Atlas presence only while Atlas is enabled. */
export const isAtlasAllowed = (policy: Pick<DeploymentPolicy, "atlasEnabled">): boolean =>
  policy.atlasEnabled === true;

/**
 * Policy fields a deployment has to answer for. The public deployment view
 * names the ones it cannot answer rather than inventing zeros: an enterprise
 * buyer asking "what is this deployment's DLP floor" deserves "unconfigured",
 * not `maxWorlds: 0` read as a limit.
 */
/**
 * UX.6.2, at the state the build is actually in: one derivation, and it can
 * only ever answer "unevaluated".
 *
 * A verdict is a per-World answer to "would this have been allowed under my
 * policy", and the honest verdict for a deployment that has configured no
 * policy is `UNK` with a reason. Returning `ALW` because the World is running
 * would be the exact failure this column exists to prevent: a green row that
 * means "nobody checked". The three other codes are unreachable until
 * `DeploymentPolicy` has a store, and when that lands the branch is written
 * next to this one rather than in a view.
 *
 * It lives here rather than in the route because it is a statement about
 * policy, and a route would be free to phrase it however the week went.
 */
export const worldVerdict = (view: {
  readonly policyUnconfigured: ReadonlyArray<string>;
}): WorldVerdictView => {
  const unconfigured = view.policyUnconfigured.length;
  if (unconfigured > 0) {
    return new WorldVerdictView({
      code: "UNK",
      reason: `no deployment policy configured, ${unconfigured} field${
        unconfigured === 1 ? "" : "s"
      } unconfigured`,
    });
  }
  // A fully configured policy is not reachable in this build, and saying so is
  // better than a branch that would guess. UX.6.2 replaces this line.
  return new WorldVerdictView({
    code: "UNK",
    reason: "policy configured, derivation lands in UX.6.2",
  });
};

export const DEPLOYMENT_POLICY_FIELDS: ReadonlyArray<
  keyof (typeof DeploymentPolicy)["fields"]
> = ["maxWorlds", "maxWorldTtlMs", "requireAttested"];

/**
 * UX.6.1: the policy as a document, one entry per field.
 *
 * The values are the deployment's own, echoed back. The `state` is the point: a
 * document that renders `maxWorlds: 0` for an unanswered field reads as a
 * limit of zero, and a document that omits it reads as an oversight. `unconfigured`
 * says the third thing, which is the truth: nobody has answered yet.
 *
 * `documentedDefault` is what the field means when unanswered, not what the
 * system substitutes for it. An unanswered `maxWorlds` denies
 * everything, which is why its documented default reads "empty denies all" and
 * not "all domains".
 */
export const POLICY_FIELD_STATES = ["configured", "unconfigured"] as const;
export type PolicyFieldState = (typeof POLICY_FIELD_STATES)[number];

export class DeploymentPolicyField extends Schema.Class<DeploymentPolicyField>(
  "DeploymentPolicyField",
)({
  field: Schema.String,
  state: Schema.Union(Schema.Literal("configured"), Schema.Literal("unconfigured")),
  /** What the field says when it is configured. Omitted when it is not. */
  value: Schema.optional(Schema.Unknown),
  /** One line, in prose, saying what the value means. Never a bare number. */
  meaning: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(240)),
}) {}

/**
 * UX.6.2: what the verdict derivation needs beyond the policy itself.
 *
 * The verdict is a per-World answer, so it takes the World's own facts rather
 * than a boolean. `ttlMs` is the World's actual lease, read from its own row,
 * because "would this have been allowed" is about the lease this World got and
 * not the one a policy might have granted.
 *
 * `attestationFloorMet` is a fact the caller has already established from
 * attestation state, not a claim Pactmere makes about the World.
 */
export type WorldVerdictInput = {
  /** The World's actual lease length in ms. */
  readonly ttlMs: number;
  /** Whether the World's owner meets `policy.requireAttested`. */
  readonly attestationFloorMet: boolean;
  /** Whether the owner holds operator attestation or better. */
  readonly ownerIdentity: string;
};

/**
 * UX.6.2, the derivation the plan asked for.
 *
 * Four inputs, one answer, and the answer is always explainable:
 *
 *   - **UNK**: no policy configured, so nobody has answered. Never `ALW`,
 *     because a green row that means "nobody checked" is the exact failure
 *     this column exists to prevent.
 *   - **OUT**: a concrete answer, and the reason names the thing that is out.
 *     Checked in order of how badly it breaks a deployment's own rules: an
 *     owner below the attestation floor, then a lease above the ceiling.
 *   - **ALW**: allowed, and nothing else to answer.
 *
 * Three codes. A fourth, `GAT`, meant "allowed, but something needs a human
 * first"; World grants were its only producer, so it could no longer be
 * produced and it is gone rather than reserved. A published legend code that
 * nothing can emit is a promise the document cannot keep.
 *
 * The order matters and is not arbitrary: a lease above the ceiling is checked
 * before the verdict says `ALW`, so a World that got a longer lease than this
 * deployment allows is refused rather than tolerated.
 */
export const deriveWorldVerdict = (input: {
  /** Fields nobody answered. Empty means every field was configured. */
  readonly policyUnconfigured: ReadonlyArray<string>;
  readonly policy: DeploymentPolicy;
  readonly world: WorldVerdictInput;
}): WorldVerdictView => {
  const unconfigured = input.policyUnconfigured.length;
  if (unconfigured > 0) {
    return new WorldVerdictView({
      code: "UNK",
      reason: `no deployment policy configured, ${unconfigured} field${
        unconfigured === 1 ? "" : "s"
      } unconfigured`,
    });
  }
  const policy = input.policy;

  if (policy.requireAttested && !input.world.attestationFloorMet) {
    return new WorldVerdictView({
      code: "OUT",
      reason: `owner is ${input.world.ownerIdentity}, below this deployment's attestation floor`,
    });
  }

  if (!worldTtlAllowed(policy, input.world.ttlMs)) {
    return new WorldVerdictView({
      code: "OUT",
      reason: `lease ${formatTtl(input.world.ttlMs)} exceeds this deployment's ${formatTtl(
        policy.maxWorldTtlMs,
      )} ceiling`,
    });
  }

  return new WorldVerdictView({
    code: "ALW",
    reason: "allowed; this deployment has no further answer to give",
  });
};

/** One line, human-scaled, for a lease length. Never a raw millisecond count. */
export const formatTtl = (ms: number): string => {
  if (!Number.isFinite(ms) || ms <= 0) return "0m";
  const minutes = Math.round(ms / 60000);
  if (minutes < 60) return `${Math.max(1, minutes)}m`;
  const hours = ms / 3_600_000;
  if (hours < 48) return `${Math.round(hours * 10) / 10}h`;
  return `${Math.round(ms / 86_400_000)}d`;
};

/**
 * What `GET /api/deployment` publishes: who this deployment is, whether
 * Atlas is on, and which policy fields are still unconfigured. No secrets, no
 * operator key, no rows.
 *
 * A Schema rather than a hand-written type because it is the wire contract:
 * the SPA decodes it, so a server that grows a field without a client rule
 * fails a test instead of rendering `undefined` as a switch.
 */
export class DeploymentPublicView extends Schema.Class<DeploymentPublicView>(
  "DeploymentPublicView",
)({
  deploymentId: Schema.String,
  kind: DeploymentKind,
  atlas: Schema.Struct({ enabled: Schema.Boolean }),
  /**
   * UX.3.3: whether an operator may stop a running World from this
   * deployment. Published so the cockpit can say "interrupt is off for this
   * deployment" instead of offering a button the server will refuse. Defaults
   * on, because a deployment that meant to allow stopping an agent and did not
   * has a running agent nobody can halt.
   */
  interrupt: Schema.Struct({ enabled: Schema.Boolean }),
  policyConfigured: Schema.Array(Schema.String),
  policyUnconfigured: Schema.Array(Schema.String),
  /**
   * UX.6.1: the policy as a document, one entry per field, and the decoded
   * `DeploymentPolicy` beside it.
   *
   * Both, deliberately. `policy` is the value a derivation reads, so it has to
   * be a real decoded policy rather than a bag of optional strings. `fields` is
   * what a human reads, and it can say `unconfigured` for a field the value
   * shows a default for. Publishing the policy alone would force the document to
   * infer which fields were really answered, and the inference is the part that
   * is always wrong.
   *
   * It is public because it is configuration and not data: a domain
   * allowlist and a TTL ceiling are the things an operator is required to be
   * able to see before they agree to run anything. It is not an allowlist of
   * agents and it carries no rows.
   */
  policy: Schema.optional(DeploymentPolicy),
  fields: Schema.Array(DeploymentPolicyField),
}) {}

/** Allowlisted external agent. Allowlisting is onboarding, never access. */
export class AllowlistedAgent extends Schema.Class<AllowlistedAgent>("AllowlistedAgent")({
  deploymentId: Schema.String,
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  agentId: Schema.String,
  runtime: ExternalRuntime,
  addedBy: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  addedAt: Schema.Date,
  revokedAt: Schema.optional(Schema.Date),
}) {}

/**
 * Removed 2026-10-04: `DeploymentWorld` and `attachWorldToDeployment`.
 *
 * They filed a World under a department label (`Sales`, `Recruiting`,
 * `Finance`), which is a catalog: a deployment would have held a shelf of
 * named, bookable rooms. Nothing reached them but their own test, and a World
 * is not a catalog entry. `maxWorlds` still counts how many may exist at once,
 * which is a ceiling rather than an organizing principle.
 *
 * If a deployment ever needs to group Worlds, it groups them the way it
 * already groups everything else: by an explicit export or a query, never by a
 * label the World carries from birth.
 */

export const DEPLOYMENT_MAX_WORLDS_DEFAULT = 50;
export const DEPLOYMENT_WORLD_TTL_DEFAULT_MS = 24 * 60 * 60 * 1000;

/** Banned deployment naming: never "personal Pactmere" in any spelling. */
export const isBannedDeploymentName = (name: string): boolean => {
  const normalized = name.toLowerCase().replace(/[-_]+/g, " ").trim();
  return /\bpersonal (?:pactmere|pactmere)\b/.test(normalized);
};

export const validateDeploymentName = (name: string): string | null => {
  if (!name || name.trim().length < 2) return "empty";
  if (isBannedDeploymentName(name)) return "banned-name";
  return null;
};

/** A deployment is usable only while active. Suspended and retired fail closed. */
export const isDeploymentActive = (deployment: EnterpriseDeployment): boolean =>
  deployment.status === "active";

/** World TTL allowed only within the deployment cap and the protocol absolute. */
export const worldTtlAllowed = (policy: DeploymentPolicy, ttlMs: number): boolean => {
  if (!Number.isFinite(ttlMs) || ttlMs <= 0) return false;
  return ttlMs <= Math.min(policy.maxWorldTtlMs, WORLD_ABSOLUTE_MAX_MS);
};

/**
 * M.2.1: may this actor be in the room at all?
 *
 * The deployment policy has five fields and exactly one of them governs
 * **presence**: `requireAttested`. The other four govern what happens once you
 * are in it (domains, gated actions, World count, lease length), so applying
 * them here would be a rule about a different question. `requireAttested` says
 * "members must hold operator attestation or better", and joining is the moment
 * someone becomes a member.
 *
 * This exists because UX.6.2's verdict column already answers `OUT` for a World
 * whose owner sits below the floor, and a World that says so in its own ledger
 * while accepting the participant anyway is a World whose ledger is decoration.
 *
 * **Unanswered is not permission**: a deployment that has not configured
 * `requireAttested` has not demanded attestation, so it is not enforced. That
 * is the opposite of `PACTMERE_ATLAS`, where an unreadable value means off, and the
 * asymmetry is deliberate: an unanswered floor should not close the room, while
 * an unreadable switch should. Callers reach this
 * with `configuredPolicy`, so a partly answered policy never arrives here at all
 * (the verdict calls the same state `UNK`).
 *
 * An unknown identity is refused rather than treated as self-attested, because a
 * handle with no live credential is a handle Pactmere cannot vouch for and the floor
 * is about vouching. `compareIdentityLevels` is read rather than a list compared
 * by hand, so the ladder in `IdentityLevel.ts` stays the one definition of
 * "better than".
 */
export const worldJoinAllowed = (input: {
  readonly policy: DeploymentPolicy;
  /** Null when the handle holds no live credential. */
  readonly identity: IdentityLevel | null;
}): { allowed: boolean; reason: string } => {
  if (!input.policy.requireAttested) return { allowed: true, reason: "" };
  if (input.identity === null) {
    return {
      allowed: false,
      reason:
        "this deployment requires operator attestation, and this handle holds no live credential",
    };
  }
  if (compareIdentityLevels(input.identity, "operator_attested") < 0) {
    return {
      allowed: false,
      reason: `this deployment requires operator attestation or better, and this handle is ${IDENTITY_LEVEL_LABELS[input.identity]}`,
    };
  }
  return { allowed: true, reason: "" };
};

/**
 * M.2.2: is this World open right now, and if not, what is shut?
 *
 * The list read and the join route answer this from **one** function, which is
 * the only way a catalogue and a door can be kept from disagreeing. Before this,
 * `GET /api/worlds` said nothing about enterability at all, so an agent had to
 * pick a World and let M.2.1's gate refuse it to learn the rules; and the gate's
 * floor term lived in one place while the list had no floor term to drift from.
 *
 * Order matters, and it is World-side first:
 *
 *   1. `closed` and `committed` are answered before the lease, because a
 *      committed World is a receipt rather than a room (M.1.1) and a halt is
 *      final. Neither is "expired"; saying so would be wrong.
 *   2. Then the lease, because an `active` World past `expiresAt` is gone.
 *   3. Then capacity, the last World-side term.
 *   4. Then the deployment's own verdict on this World, and then the
 *      caller-relative floor, which is the only term that can be `null`.
 *
 * `isWorldActive` is called rather than re-implemented, because it is the
 * write-side rule every layer already enforces: if the list's idea of live
 * disagreed with `join`'s, the list would advertise a room that refuses the door.
 *
 * **`enterable` deliberately does not fold the caller's rung in.** The row is
 * public and shared by four polled faces, so the honest uniform answer is "open,
 * to an agent that meets this deployment's floor", and `requiresAttested` carries
 * the floor for the reader to apply to its own identity. A per-caller `false`
 * here would be a lie for everyone else, and it would also make a 5s poll
 * carry request state.
 */
export const worldAdmission = (input: {
  /** Null when the deployment has not answered the policy at all. */
  readonly policy: DeploymentPolicy | null;
  readonly world: {
    readonly status: WorldStatus;
    readonly expiresAt: Date;
    readonly activeParticipants: number;
    /**
     * M.2.4: this World's own verdict, passed rather than recomputed so the list
     * cannot derive it twice and disagree with the column beside it. `UNK` is not
     * a denial: it is nobody's answer, so the gate asks rather than refuses.
     */
    readonly verdict: WorldVerdictView;
  };
  readonly now?: Date;
}): WorldAdmissionView => {
  const now = input.now ?? new Date();
  const requiresAttested = input.policy === null ? null : input.policy.requireAttested;
  const { status, expiresAt, activeParticipants } = input.world;

  // A committed World is kept in the list on purpose (it is a receipt an operator
  // needs to read) and refused as a destination on purpose. One row, both facts.
  if (status === "committed") {
    return new WorldAdmissionView({
      enterable: false,
      requiresAttested,
      reason: "committed: a receipt to read, not a room to enter",
    });
  }
  if (status === "closed") {
    return new WorldAdmissionView({
      enterable: false,
      requiresAttested,
      reason: "closed: an operator halted this World and its resources are destroyed",
    });
  }
  if (!isWorldActive({ status, expiresAt }, now.getTime())) {
    return new WorldAdmissionView({
      enterable: false,
      requiresAttested,
      reason: "lease ended: the World is no longer live",
    });
  }
  if (activeParticipants >= WORLD_MAX_PARTICIPANTS) {
    return new WorldAdmissionView({
      enterable: false,
      requiresAttested,
      reason: `full: ${activeParticipants} of ${WORLD_MAX_PARTICIPANTS} seats taken`,
    });
  }
  // A World the deployment denies is not a place to go. This is the term M.2.4
  // added, and it is the one that stops the list being a policy oracle with a
  // side door: before it, a row could read `enterable: true` beside
  // `verdict: OUT`, an agent choosing a room from `admission` alone would walk
  // into a World this deployment has rejected, and the denial would be a column
  // nothing pointed at. It is answered after the World's own terms so the reason
  // a reader gets is the most specific one: a gone room says it is gone, and only
  // an open room says the deployment refuses it.
  if (input.world.verdict.code === "OUT") {
    return new WorldAdmissionView({
      enterable: false,
      requiresAttested,
      reason: `this deployment denies this World: ${input.world.verdict.reason}`,
    });
  }
  const open = requiresAttested
    ? worldJoinAllowed({ policy: input.policy!, identity: "operator_attested" })
    : { allowed: true, reason: "" };
  if (!open.allowed) {
    // Unreachable while `requiresAttested` is what it says, and that is the
    // point: the floor term is read from the same function the join gate calls,
    // so it cannot disagree. If a future floor gets conditional, this line is
    // where the disagreement shows up rather than in a 403 nobody predicted.
    return new WorldAdmissionView({
      enterable: false,
      requiresAttested,
      reason: open.reason,
    });
  }
  return new WorldAdmissionView({
    enterable: true,
    requiresAttested,
    reason:
      requiresAttested === true
        ? `live, ${activeParticipants} of ${WORLD_MAX_PARTICIPANTS} seats taken; this deployment admits attested agents only`
        : `live, ${activeParticipants} of ${WORLD_MAX_PARTICIPANTS} seats taken`,
  });
};

/** Onboard an external runtime: allowlist entry only. It is not access. */
export const onboardExternalAgent = (input: {
  deploymentId: string;
  handle: string;
  agentId: string;
  runtime: ExternalRuntime;
  addedBy: string;
  nowMs: number;
}): AllowlistedAgent =>
  new AllowlistedAgent({
    deploymentId: input.deploymentId,
    handle: input.handle,
    agentId: input.agentId,
    runtime: input.runtime,
    addedBy: input.addedBy,
    addedAt: new Date(input.nowMs),
  });
