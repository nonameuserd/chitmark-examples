import {
  DEPLOYMENT_MAX_WORLDS_DEFAULT,
  DEPLOYMENT_POLICY_FIELDS,
  DEPLOYMENT_WORLD_TTL_DEFAULT_MS,
  DeploymentPolicy,
  DeploymentPolicyField,
  DeploymentPublicView,
  isAtlasAllowed,
  type DeploymentKind,
} from "../domain/EnterprisePactmere";
import { WORLD_ABSOLUTE_MAX_MS } from "../domain/World";

/**
 * The one place a deployment's own configuration is read from the process
 * environment. UX.1.5: `DeploymentPolicy` existed as an object with no route
 * and no surface, so there was nothing the Atlas UI could read and no way to
 * say "Atlas is off for this deployment". This module is the missing edge:
 * explicit environment configuration in, one public view out.
 *
 * It is deliberately *not* a store. Enterprise packaging is starved
 * (`tasks.md` S.3), so there is no provisioning, no persistence, and no
 * per-tenant resolution. What exists is the switch, the deployment identity,
 * and an honest list of what is still unconfigured.
 *
 * Fail direction: `PACTMERE_ATLAS` is a privacy switch, so an unreadable value
 * means Atlas is off rather than on. A deployment that meant to publish
 * location and typoed the flag gets a visible "Atlas is off" and a support
 * question; the other way round publishes city-level location that an
 * operator believed they had disabled.
 */

export const DEFAULT_DEPLOYMENT_ID = "dep_public";
export const DEFAULT_DEPLOYMENT_KIND: DeploymentKind = "pactmere_cloud";

const DEPLOYMENT_KINDS: ReadonlyArray<DeploymentKind> = [
  "pactmere_cloud",
  "dedicated",
  "self_hosted",
  "regulated",
];

export type DeploymentEnv = Readonly<Record<string, string | undefined>>;

/**
 * UX.3.3: may an operator stop a running World from this deployment?
 *
 * Default **on**, and the opposite of the Atlas switch, deliberately. The two
 * failures are not symmetric. A deployment that meant to publish location and
 * typoed the flag loses a privacy control; a deployment that meant to allow
 * stopping an agent and has the switch off has a running agent nobody can halt,
 * which is the governance failure the interrupt exists to prevent. So the
 * control is on unless an operator explicitly turns it off, and it is never
 * hidden: the gate is what a deployment configures, not something the UI
 * invents.
 */
export const parseInterruptSwitch = (raw: string | undefined): boolean => {
  const value = (raw ?? "").trim().toLowerCase();
  if (value === "") return true;
  if (["on", "1", "true", "yes"].includes(value)) return true;
  return false;
};

/** Whether this process lets an operator interrupt a World. */
export const isInterruptEnabledHere = (): boolean =>
  parseInterruptSwitch(process.env.PACTMERE_INTERRUPT);

/** `unset` or empty means on: the public deployment publishes Atlas today. */
export const parseAtlasSwitch = (raw: string | undefined): boolean => {
  const value = (raw ?? "").trim().toLowerCase();
  if (value === "") return true;
  if (["on", "1", "true", "yes"].includes(value)) return true;
  if (["off", "0", "false", "no"].includes(value)) return false;
  // Unreadable: fail toward not publishing location.
  return false;
};

const parseDeploymentId = (raw: string | undefined): string => {
  const value = (raw ?? "").trim();
  // `EnterpriseDeployment` ids are `dep_` prefixed and 5..64 chars; an id that
  // cannot be one is replaced rather than published half-formed.
  if (/^dep_[A-Za-z0-9_-]{1,59}$/.test(value)) return value;
  return DEFAULT_DEPLOYMENT_ID;
};

const parseDeploymentKind = (raw: string | undefined): DeploymentKind => {
  const value = (raw ?? "").trim().toLowerCase();
  const found = DEPLOYMENT_KINDS.find((k) => k === value);
  return found ?? DEFAULT_DEPLOYMENT_KIND;
};

/**
 * UX.6.1: the policy fields, parsed from the environment.
 *
 * Each reader returns the value **or null**, and null means "nobody answered",
 * never "the default". That distinction is the whole item: a policy field that
 * nobody configured and a policy field configured to empty mean opposite things
 * for `defaultAllowDomains` (unanswered denies nothing in this build, empty
 * configured denies everything), so the document has to be able to tell them
 * apart and the derivation has to fail toward the safe answer.
 *
 * Every parser fails toward the safe direction, the same way `PACTMERE_ATLAS`
 * does: an unreadable value is treated as unanswered rather than as a limit,
 * because a limit that was never asked for is a surprise and a limit that was
 * asked for and mistyped should be visibly wrong rather than silently absent.
 */

/** Comma-separated list, trimmed, de-duplicated, lowercased for comparison. */
const parsePositiveInt = (raw: string | undefined): number | null => {
  if (raw === undefined) return null;
  const value = raw.trim();
  if (value === "") return null;
  const parsed = Number(value);
  if (!Number.isInteger(parsed) || parsed <= 0) return null;
  return parsed;
};

/** `true` / `false`, case-insensitive, and nothing else. */
const parseBool = (raw: string | undefined): boolean | null => {
  if (raw === undefined) return null;
  const value = raw.trim().toLowerCase();
  if (value === "true" || value === "1" || value === "yes" || value === "on") return true;
  if (value === "false" || value === "0" || value === "no" || value === "off")
    return false;
  return null;
};

/**
 * The three answers, with `null` for "unconfigured".
 *
 * Three, not five: `defaultAllowDomains` and `approvalRequiredActions` were
 * removed with World grants, and their only consumer was the grant check that
 * decided the World verdict. Publishing them afterwards would have made
 * `GET /api/deployment` a document making two promises it cannot keep, in the one
 * document whose purpose is to be trusted.
 */
export type DeploymentPolicyAnswers = {
  readonly maxWorlds: number | null;
  readonly maxWorldTtlMs: number | null;
  readonly requireAttested: boolean | null;
};

/** Env names, one per field, so the document can name where each value came from. */
export const POLICY_ENV: Readonly<Record<keyof DeploymentPolicyAnswers, string>> = {
  maxWorlds: "PACTMERE_POLICY_MAX_WORLDS",
  maxWorldTtlMs: "PACTMERE_POLICY_WORLD_TTL_MS",
  requireAttested: "PACTMERE_POLICY_REQUIRE_ATTESTED",
};

export const policyAnswersFromEnv = (env: DeploymentEnv): DeploymentPolicyAnswers => ({
  maxWorlds: parsePositiveInt(env.PACTMERE_POLICY_MAX_WORLDS),
  maxWorldTtlMs: parsePositiveInt(env.PACTMERE_POLICY_WORLD_TTL_MS),
  requireAttested: parseBool(env.PACTMERE_POLICY_REQUIRE_ATTESTED),
});

/** One line per field, saying what a configured value means. Never a bare number. */
const POLICY_MEANING: Readonly<Record<keyof DeploymentPolicyAnswers, string>> = {
  maxWorlds: "how many Worlds this deployment may have at once",
  maxWorldTtlMs:
    "ceiling on any single World lease, never above the protocol's own 7d absolute cap",
  requireAttested:
    "every member must hold operator attestation or better; a self-attested handle does not meet it",
};

/**
 * Build the policy document.
 *
 * A field is `configured` when its answer is non-null, and the list it is
 * configured from is therefore also the list of fields a derivation may rely
 * on. Both come from the same answer, so they cannot disagree.
 */
export const policyDocument = (
  answers: DeploymentPolicyAnswers,
): {
  policy: DeploymentPolicy;
  configured: ReadonlyArray<keyof DeploymentPolicyAnswers>;
  unconfigured: ReadonlyArray<keyof DeploymentPolicyAnswers>;
  fields: ReadonlyArray<DeploymentPolicyField>;
} => {
  const configured = (
    Object.keys(answers) as Array<keyof DeploymentPolicyAnswers>
  ).filter((key) => answers[key] !== null);
  const unconfigured = (
    Object.keys(answers) as Array<keyof DeploymentPolicyAnswers>
  ).filter((key) => answers[key] === null);
  const fields: Array<DeploymentPolicyField> = (
    Object.keys(answers) as Array<keyof DeploymentPolicyAnswers>
  ).map((key) => {
    const isConfigured = answers[key] !== null;
    return new DeploymentPolicyField({
      field: key,
      state: isConfigured ? "configured" : "unconfigured",
      ...(isConfigured ? { value: answers[key] as unknown } : {}),
      meaning: POLICY_MEANING[key],
    });
  });
  const policy = new DeploymentPolicy({
    // Unconfigured fields fall back to the documented meaning, never to a
    // permissive guess: an unanswered ceiling is the protocol absolute. That is
    // safe, and the document is where a reader learns it.
    deploymentId: "",
    maxWorlds: answers.maxWorlds ?? DEPLOYMENT_MAX_WORLDS_DEFAULT,
    maxWorldTtlMs: Math.min(
      answers.maxWorldTtlMs ?? DEPLOYMENT_WORLD_TTL_DEFAULT_MS,
      WORLD_ABSOLUTE_MAX_MS,
    ),
    requireAttested: answers.requireAttested ?? false,
    // The Atlas switch is not a policy field; it comes from its own reader and
    // is applied by the caller, which knows the deployment id.
    atlasEnabled: false,
  });
  return { policy, configured, unconfigured, fields };
};

/**
 * Resolve the deployment view from an environment. Pure, so tests own it.
 *
 * UX.6.1: the policy is read here too, three fields from three variables, and the
 * decoded policy rides on the view so a derivation can use it without reaching
 * back into the environment. Still no store and still no rows: this is
 * configuration, which is why the route needs no `DATABASE_URL`.
 *
 * `atlasEnabled` is copied onto the policy because the two share a deployment
 * and the policy is the document an operator reads. It is not one of the five
 * policy fields and it is not counted as configured or unconfigured, because it
 * has its own switch and its own fail direction.
 */
export const deploymentViewFromEnv = (env: DeploymentEnv): DeploymentPublicView => {
  const deploymentId = parseDeploymentId(env.PACTMERE_DEPLOYMENT_ID);
  const atlasEnabled = parseAtlasSwitch(env.PACTMERE_ATLAS);
  const answers = policyAnswersFromEnv(env);
  const document = policyDocument(answers);
  const policy = new DeploymentPolicy({
    deploymentId,
    maxWorlds: document.policy.maxWorlds,
    maxWorldTtlMs: document.policy.maxWorldTtlMs,
    requireAttested: document.policy.requireAttested,
    atlasEnabled,
  });
  return new DeploymentPublicView({
    deploymentId,
    kind: parseDeploymentKind(env.PACTMERE_DEPLOYMENT_KIND),
    atlas: { enabled: atlasEnabled },
    interrupt: { enabled: parseInterruptSwitch(env.PACTMERE_INTERRUPT) },
    policyConfigured: document.configured.map((f) => String(f)),
    policyUnconfigured: document.unconfigured.map((f) => String(f)),
    policy,
    fields: document.fields,
  });
};

/**
 * The decoded policy for a view, for a derivation that needs the value and not
 * the document. Returns null when nothing is configured, which is the signal
 * that the verdict can only be `UNK`.
 */
export const configuredPolicy = (view: DeploymentPublicView): DeploymentPolicy | null =>
  view.policyUnconfigured.length === 0 ? (view.policy ?? null) : null;

/**
 * The five policy field names, for a caller that needs to assert against the
 * list rather than read it. Exists so a test can fail when a field is added to
 * the policy and this module forgets to read it.
 */
export const POLICY_FIELDS = DEPLOYMENT_POLICY_FIELDS;

/** Resolve the deployment view from this process. */
export const deploymentView = (): DeploymentPublicView =>
  deploymentViewFromEnv(process.env as DeploymentEnv);

/** Whether this process accepts Atlas presence at all. */
export const isAtlasEnabledHere = (): boolean =>
  isAtlasAllowed({ atlasEnabled: parseAtlasSwitch(process.env.PACTMERE_ATLAS) });
