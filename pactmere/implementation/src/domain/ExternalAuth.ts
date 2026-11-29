import { isAllowlisted, isBlockedHost, checkUrl } from "./Allowlist";
import { validateBazaarScope } from "./Capability";

/**
 * ExternalAuth — found credentials are never login (G2).
 *
 * Credentials scraped from the web, pasted by a user, or found in a page
 * must never authenticate an external fetch. The only legitimate
 * authenticated paths are a live Bazaar scope or a World grant covering
 * the host. Everything else fails closed with a pointer to request access.
 *
 * Pure domain rule, no Effect: services wrap denials in ValidationError
 * with `next` to `POST /api/bazaar/issue`. Any future authenticated fetch
 * helper must pass this gate first; it is pinned in the implicit
 * execution audit (`test/implicit-execution.test.ts`).
 */

/** Fixed kind labels for credential material. Never echo the value. */
const CREDENTIAL_MATERIAL_PATTERNS: ReadonlyArray<{ kind: string; re: RegExp }> = [
  // https://user:password@host — scraped login pasted into a URL
  { kind: "embedded-userinfo", re: /:\/\/[^/\s]*:[^/\s]*@/ },
  // ?password=…&api_key=… — credential smuggled as a query value
  {
    kind: "password-query",
    re: /[?&#](password|passwd|pwd|api[_-]?key|secret|token|session(id)?|auth)\s*=/i,
  },
  // password: hunter2 — credential field with an assigned value
  {
    kind: "credential-field",
    re: /(password|passwd|api[_-]?key)\s*[:=]\s*\S/i,
  },
  // Authorization: Bearer … — header pasted as content
  { kind: "bearer-header", re: /authorization\s*:\s*bearer\s+\S/i },
  // Cookie: session=… — session material pasted as content
  { kind: "cookie-header", re: /\bcookie\s*:\s*\S/i },
];

/**
 * Detect credential material in arbitrary text. Returns the fixed kind
 * label, never the matched value. Broad prose words alone ("secret",
 * "token") do not trigger: a field, query key, header, or userinfo shape
 * must be present. Token-shaped secrets stay with `detectSecretKind`.
 */
export const detectCredentialMaterial = (text: string): string | null => {
  for (const { kind, re } of CREDENTIAL_MATERIAL_PATTERNS) {
    if (re.test(text)) return kind;
  }
  return null;
};

export type ExternalAuthInput = {
  readonly url: string;
  /** Live Bazaar scope held by the caller, if any. */
  readonly bazaarScope?: string;
  /** Allow domains of a World grant held by the caller, if any. */
  readonly grantAllowDomains?: ReadonlyArray<string>;
};

export type ExternalAuthDecision =
  | {
      readonly allowed: true;
      readonly via: "public-allowlist" | "bazaar-scope" | "world-grant";
    }
  | {
      readonly allowed: false;
      readonly reason: string;
      /** True when the denial is credential material: no scope can launder it. */
      readonly credentialMaterial: boolean;
    };

const hostOf = (url: string): string | null => {
  try {
    const host = new URL(url).hostname.toLowerCase().split(":")[0] ?? "";
    return host || null;
  } catch {
    return null;
  }
};

const grantCoversHost = (allowDomains: ReadonlyArray<string>, host: string): boolean => {
  const bare = host.toLowerCase();
  return allowDomains.some((entry) => {
    const want = entry.toLowerCase();
    return bare === want || bare.endsWith(`.${want}`);
  });
};

/**
 * Decide whether an external read may proceed. Order is load-bearing:
 * credential material is denied first and unconditionally, then public
 * allowlisted reads pass without auth, then a valid Bazaar scope or a
 * covering World grant authorizes the rest. Anything else is denied.
 */
export const checkExternalAuth = (input: ExternalAuthInput): ExternalAuthDecision => {
  const material = detectCredentialMaterial(input.url);
  if (material) {
    return {
      allowed: false,
      reason: `Found credential material (${material}) must never authenticate an external fetch. Request a scoped Bazaar capability or a World grant instead.`,
      credentialMaterial: true,
    };
  }
  const check = checkUrl(input.url);
  if (check.allowed && !isBlockedHost(input.url) && isAllowlisted(input.url)) {
    return { allowed: true, via: "public-allowlist" };
  }
  const scope = (input.bazaarScope ?? "").trim();
  if (scope && validateBazaarScope(scope) === null) {
    return { allowed: true, via: "bazaar-scope" };
  }
  const host = hostOf(input.url);
  if (host && input.grantAllowDomains && grantCoversHost(input.grantAllowDomains, host)) {
    return { allowed: true, via: "world-grant" };
  }
  return {
    allowed: false,
    reason: `External authenticated access needs a live Bazaar scope or a World grant covering this host. Found credentials are never login.`,
    credentialMaterial: false,
  };
};
