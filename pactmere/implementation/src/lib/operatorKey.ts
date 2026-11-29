/**
 * Operator key resolution, server side.
 *
 * The operator key authorizes publishing, approving external writes, issuing
 * research grants, and promoting candidates. It is a shared secret, so it
 * resolves from a server-only variable and never falls back to a default.
 *
 * Two properties this module exists to guarantee:
 *
 * 1. Fail closed. An unset key authorizes nothing. A previous version
 *    defaulted to the literal "pactmere-operator-demo-key", which is published
 *    in this repository: any self-attested agent (POST /api/attestation is a
 *    public route) could reach every operator-authorizing route by pasting
 *    that string into the request body.
 * 2. Never bundler-visible. The variable is deliberately NOT VITE_-prefixed.
 *    Vite inlines VITE_* into the client bundle, so a VITE_-prefixed operator
 *    key would ship the secret to every browser. The SPA never reads this
 *    module: the operator types the key into a field at runtime
 *    (setOperatorKey in src/lib/apiClient.ts) and it travels in the
 *    Authorization header, never in the bundle.
 *
 * Route-level operator auth in src/api/auth.ts is the other half of the
 * check and resolves from the same variable.
 */

/** Server-side environment variable holding the operator key. */
export const OPERATOR_KEY_ENV = "PACTMERE_OPERATOR_KEY";

/** Minimum length for a usable operator key. */
export const OPERATOR_KEY_MIN_LENGTH = 16;

type RuntimeEnv = Record<string, string | undefined>;

/** Build-time env for Workers/Pages bundles, where process.env is absent. */
const buildTimeEnv = (): RuntimeEnv => {
  try {
    return (import.meta as unknown as { env?: RuntimeEnv }).env ?? {};
  } catch {
    return {};
  }
};

const processEnv = (): RuntimeEnv => {
  try {
    return (typeof process === "undefined" ? undefined : process.env) ?? {};
  } catch {
    return {};
  }
};

/**
 * The configured operator key, or null when none is configured or the
 * configured value is too short to be treated as a secret.
 */
export const resolveOperatorKey = (): string | null => {
  const candidate = processEnv()[OPERATOR_KEY_ENV] ?? buildTimeEnv()[OPERATOR_KEY_ENV];
  const trimmed = candidate?.trim();
  if (!trimmed || trimmed.length < OPERATOR_KEY_MIN_LENGTH) return null;
  return trimmed;
};

/**
 * True when the supplied key matches the configured operator key. Fails
 * closed: an unconfigured server, a missing presented key, and a wrong key
 * are all false, and they are not distinguishable by timing beyond the
 * constant-time compare itself.
 */
export const verifyOperatorKey = (presented: string | undefined | null): boolean => {
  const configured = resolveOperatorKey();
  if (!configured) return false;
  if (typeof presented !== "string") return false;
  const candidate = presented.trim();
  if (candidate.length !== configured.length) return false;
  let diff = 0;
  for (let i = 0; i < configured.length; i += 1) {
    diff |= configured.charCodeAt(i) ^ candidate.charCodeAt(i);
  }
  return diff === 0;
};
