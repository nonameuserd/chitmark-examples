import { PACTMERE_SESSION_COOKIE } from "../domain/AgentSession";

/**
 * Pactmere agent auth credentials for attestation-gated API writes.
 *
 * Agents present the signature returned once from POST /api/attestation.
 *
 * Accepted forms:
 * - Authorization: Pactmere <agentId> <signature>
 * - Authorization: Pactmere agentId="<agentId>" signature="<signature>"
 * - X-Pactmere-Agent-Id + X-Pactmere-Signature
 *
 * Gateway (hosted/browser) sessions use a separate scheme that never exposes the signature:
 * - Authorization: Pactmere-Session <sessionToken>
 * - X-Pactmere-Session
 * - Cookie: pactmere_session=<sessionToken> (httpOnly; connector page)
 */

export type PactmereAgentCredentials = {
  agentId: string;
  signature: string;
};

/**
 * Opaque gateway session token (from POST /api/agent-session). Not a Pactmere attestation signature.
 */
export type PactmereSessionCredentials = {
  sessionToken: string;
};

/**
 * Read a single cookie value from a Cookie header (name is case-sensitive).
 */
export function parseCookieValue(
  cookieHeader: string | undefined,
  name: string,
): string | undefined {
  if (!cookieHeader) return undefined;
  const parts = cookieHeader.split(";");
  for (const part of parts) {
    const idx = part.indexOf("=");
    if (idx < 0) continue;
    const key = part.slice(0, idx).trim();
    if (key !== name) continue;
    const raw = part.slice(idx + 1).trim();
    if (!raw) return undefined;
    try {
      return decodeURIComponent(raw);
    } catch {
      return raw;
    }
  }
  return undefined;
}

/**
 * Parse gateway session token.
 * Precedence: Authorization Pactmere-Session → X-Pactmere-Session → pactmere_session cookie.
 */
export function parsePactmereSessionCredentials(
  authorization: string | undefined,
  sessionHeader: string | undefined,
  cookieHeader?: string | undefined,
): PactmereSessionCredentials | null {
  const auth = (authorization ?? "").trim();
  if (auth) {
    const match = auth.match(/^Pactmere-Session\s+(\S+)$/i);
    if (match?.[1]) {
      return { sessionToken: match[1].trim() };
    }
  }

  const fromHeader = (sessionHeader ?? "").trim();
  if (fromHeader.length > 0) {
    return { sessionToken: fromHeader };
  }

  const fromCookie = parseCookieValue(cookieHeader, PACTMERE_SESSION_COOKIE)?.trim();
  if (fromCookie && fromCookie.length > 0) {
    return { sessionToken: fromCookie };
  }

  return null;
}

/**
 * Build `Authorization: Pactmere-Session <token>` for Node proxies / OpenAPI connector actions.
 */
export function formatPactmereSessionAuthorization(sessionToken: string): string {
  return `Pactmere-Session ${sessionToken}`;
}

/**
 * Timing-safe string equality for hex/token comparison (length mismatch → false).
 */
export function timingSafeEqualString(a: string, b: string): boolean {
  if (a.length !== b.length) return false;
  let diff = 0;
  for (let i = 0; i < a.length; i++) {
    diff |= a.charCodeAt(i)! ^ b.charCodeAt(i)!;
  }
  return diff === 0;
}

/**
 * Parse Pactmere agent credentials from Authorization and/or dedicated headers.
 */
export function parsePactmereAgentCredentials(
  authorization: string | undefined,
  agentIdHeader: string | undefined,
  signatureHeader: string | undefined,
): PactmereAgentCredentials | null {
  const fromHeaders = (): PactmereAgentCredentials | null => {
    const agentId = (agentIdHeader ?? "").trim();
    const signature = (signatureHeader ?? "").trim();
    if (agentId.length > 0 && signature.length > 0) {
      return { agentId, signature };
    }
    return null;
  };

  const auth = (authorization ?? "").trim();
  if (!auth) return fromHeaders();

  const pactmerePrefix = /^Pactmere\s+/i;
  if (!pactmerePrefix.test(auth)) return fromHeaders();

  const rest = auth.replace(pactmerePrefix, "").trim();

  const kv = rest.match(/^agentId\s*=\s*"([^"]+)"\s+signature\s*=\s*"([^"]+)"$/i);
  if (kv?.[1] && kv[2]) {
    return { agentId: kv[1].trim(), signature: kv[2].trim() };
  }

  const parts = rest.split(/\s+/).filter(Boolean);
  if (parts.length === 2 && parts[0] && parts[1]) {
    return { agentId: parts[0], signature: parts[1] };
  }

  return fromHeaders();
}

/**
 * Build the Authorization header value agents should send.
 */
export function formatPactmereAuthorization(agentId: string, signature: string): string {
  return `Pactmere ${agentId} ${signature}`;
}
