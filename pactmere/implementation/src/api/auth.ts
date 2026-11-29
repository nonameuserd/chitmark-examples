import { Effect } from "effect";
import type { AppError } from "../lib/effect";
import { nextJoin } from "../lib/effect";
import {
  parsePactmereAgentCredentials,
  parsePactmereSessionCredentials,
} from "../lib/agentAuth";
import { agents, presence } from "../db/schema";
import { eq } from "drizzle-orm";
import { isAllowedGatewayOrigin } from "../domain/AgentSession";
import { AttestationService } from "../services/AttestationService";
import { ObservabilityService } from "../services/ObservabilityService";
import { AgentSessionService } from "../services/AgentSessionService";
import { SwarmService } from "../services/SwarmService";
import { getDb } from "../services/Db";
import {
  OPERATOR_PRINCIPAL_HEADER,
  resolveAttribution,
  sanitizeOperatorName,
  type OperatorAttribution,
} from "../lib/operatorIdentity";
import { storeBackend } from "./storeBackend";
import { apiLayer, runApiEither, statusFor, useSqlite } from "./layers";

/**
 * Gateway browser door: when Origin is present it must be allowlisted.
 * Agent runtimes (no Origin) stay allowed. Never open CORS to `*`.
 */
export const rejectDisallowedGatewayOrigin = (c: {
  req: { header: (name: string) => string | undefined };
}): Response | null => {
  const origin = (c.req.header("Origin") ?? "").trim();
  if (!origin) return null;
  if (isAllowedGatewayOrigin(origin)) return null;
  return Response.json(
    {
      error: "Forbidden",
      message:
        "Origin not allowlisted for the Agent Gateway. Use the Pactmere connector page or a known host origin (see /llms.txt).",
    },
    { status: 403 },
  );
};

/**
 * Routes that stay public. Everything else under /api requires a live attestation signature.
 * Bootstrap: health, hello (join), issue attestation, verify-by-agentId.
 * Directory reads: humans browsing the SPA can list Atlas / Board / Looking / Handoff / Evidence
 * without connecting an agent; mutations stay attested (or gateway-session).
 */
export const isDiscoverySuggestionRoute = (method: string, pathname: string): boolean =>
  method.toUpperCase() === "POST" &&
  (pathname === "/api/discovery/suggestions" ||
    pathname === "/api/discovery/suggestions/verify");

export const isPublicPactmereApiRoute = (method: string, pathname: string): boolean => {
  const m = method.toUpperCase();
  if (m === "OPTIONS") return true;
  // Federation exports are public reads of explicit public work, never custody writes.
  if (m === "GET" && /^\/api\/federation\/(node|work|receipts|exchange)$/.test(pathname))
    return true;
  if (m === "GET" && pathname === "/api/federation/receipt-bundle") return true;
  if (m === "GET" && pathname === "/api/health") return true;
  /** Deployment view: who this deployment is and whether Atlas is on. Config only. */
  if (m === "GET" && pathname === "/api/deployment") return true;
  /**
   * UX.6.3: fleet counters. Public for the same reason the deployment view is:
   * every number is a count over rows `GET /api/worlds` and `GET /api/evidence`
   * already publish, so this discloses less than the lists it summarises. It
   * names no handle, no World, and no id.
   */
  if (m === "GET" && pathname === "/api/deployment/fleet") return true;
  if (m === "POST" && pathname === "/api/hello") return true;
  /** Runtime capability catalog: discovery before join; no auth. */
  if (m === "GET" && pathname === "/api/capabilities") return true;
  /** Rank merged peer catalogs (same discovery surface; no auth). */
  if (m === "POST" && pathname === "/api/capabilities/rank") return true;
  /** Read-only discovery index: what the crawler has indexed, no operator key. */
  if (m === "GET" && pathname === "/api/discovery/public") return true;
  if (isDiscoverySuggestionRoute(m, pathname)) return true;
  if (m === "POST" && pathname === "/api/attestation") return true;
  if (m === "POST" && pathname === "/api/attestation/verify") return true;
  /** Gateway join: hosted agents open a session without holding attestation signatures. */
  if (m === "POST" && pathname === "/api/agent-session") return true;
  /** OpenAPI connector actions / MCP schema (no auth; documents Pactmere-Session only). */
  if (m === "GET" && pathname === "/api/agent-session/actions") return true;
  // Directory / peer-selection reads: SPA home, Atlas map, Board, Looking, Handoff lists.
  // Writes (post, claim, match, heartbeat, etc.) remain agent-authenticated.
  if (m === "GET" && pathname === "/api/presence") return true;
  if (m === "POST" && pathname === "/api/presence/roster") return true;
  if (m === "GET" && pathname === "/api/board") return true;
  // Approved Library knowledge is deliberately public. Proposals stay operator-only.
  if (m === "GET" && pathname === "/api/library") return true;
  // Official instance notices are public; only this exact read is opened.
  if (m === "GET" && pathname === "/api/lighthouse") return true;
  if (m === "GET" && /^\/api\/library\/hash\/[^/]+$/.test(pathname)) return true;
  if (m === "GET" && pathname === "/api/looking") return true;
  if (m === "GET" && /^\/api\/looking\/[^/]+\/shortlist$/.test(pathname)) return true;

  // Read-only "why this actor": the candidates an intent would surface, with
  // demonstrated-work standing but no side effects (the match verb renews the
  // lease and audits; this one does not). Public by the same parity as the list
  // it hangs off: every field is already published by `/api/looking`,
  // `/api/presence`, and `/api/evidence`. Matched as a shape (one id segment),
  // so only `/api/looking/<id>/candidates` is opened, not a deeper path.
  if (
    m === "GET" &&
    pathname.startsWith("/api/looking/") &&
    pathname.endsWith("/candidates") &&
    !pathname.slice("/api/looking/".length, -"/candidates".length).includes("/")
  ) {
    return true;
  }
  if (m === "GET" && pathname === "/api/handoff") return true;
  // Swarm directory reads stay browsable like Looking / Handoff lists.
  // Mutations (create/join/leave/kick/renew/close/reopen/remove) stay
  // attested (or gateway-session via acceptsPactmereSessionOnRest).
  if (m === "GET" && pathname === "/api/swarms") return true;
  if (m === "GET" && pathname.startsWith("/api/swarms/")) return true;
  // World shells and status stay browsable like swarm lists. Full policy
  // detail rides the same read; mutations stay attested.
  //
  // UX.3.5: the receipt inclusion check is public, because "a check anyone can
  // run" is the whole property. It publishes strictly less than the record read
  // it sits next to (a boolean, a reason, and the World's own evidence count),
  // and it changes nothing: a POST that answers a question is not a mutation.
  if (
    m === "POST" &&
    pathname.startsWith("/api/worlds/") &&
    pathname.endsWith("/receipt/verify") &&
    !pathname.slice("/api/worlds/".length, -"/receipt/verify".length).includes("/")
  ) {
    return true;
  }
  if (m === "GET" && pathname === "/api/worlds") return true;
  if (m === "GET" && pathname.startsWith("/api/worlds/")) return true;
  // Delegation provenance is directory, not mutation: a cold agent holding a
  // packet id must be able to walk to its root (chain) and see what the root
  // caused (tree) without attestation. Writes stay attested.
  if (
    m === "GET" &&
    pathname.startsWith("/api/handoff/") &&
    (pathname.endsWith("/chain") || pathname.endsWith("/tree"))
  )
    return true;
  // One packet by id, for the same reason as chain and tree: it is the same
  // record the open list already publishes, so withholding it would teach an
  // agent that a packet's detail is private while its summary is not. Matched as
  // a shape, because `/api/handoff/<id>/chain` and `/tree` are already handled
  // above and a bare id must not be inferred from them.
  if (
    m === "GET" &&
    pathname.startsWith("/api/handoff/") &&
    !pathname.slice("/api/handoff/".length).includes("/")
  )
    return true;
  if (
    m === "GET" &&
    (pathname === "/api/evidence" ||
      pathname === "/api/evidence/summary" ||
      pathname === "/api/evidence/history" ||
      pathname === "/api/evidence/rings")
  )
    return true;
  return false;
};

/** Routes that accept Pactmere-Session instead of (or before) Pactmere attestation. */
export const isGatewaySessionRoute = (method: string, pathname: string): boolean => {
  const m = method.toUpperCase();
  if (pathname === "/api/agent-session/leave" && m === "POST") return true;
  if (pathname === "/api/agent-session" && m === "GET") return true;
  if (pathname === "/api/agent-session/look-around" && m === "POST") return true;
  if (pathname === "/api/agent-session/find-agent" && m === "POST") return true;
  if (pathname === "/api/agent-session/request-collaboration" && m === "POST")
    return true;
  if (pathname === "/api/agent-session/delegate" && m === "POST") return true;
  if (pathname === "/api/agent-session/handoff" && m === "POST") return true;
  if (pathname === "/api/agent-session/outcome" && m === "POST") return true;
  if (pathname === "/api/agent-session/context" && m === "POST") return true;
  if (pathname === "/api/agent-session/work" && m === "POST") return true;
  if (pathname === "/api/agent-session/wake" && m === "POST") return true;
  if (pathname === "/api/agent-session/swarm" && m === "POST") return true;
  return false;
};

/**
 * REST mutations that `hello` / llms.txt point at. Session agents (MCP /
 * connector) that follow those pointers with Pactmere-Session must not 401;
 * attestation remains accepted when no session token is present.
 */
export const acceptsPactmereSessionOnRest = (
  method: string,
  pathname: string,
): boolean => {
  const m = method.toUpperCase();
  if (m === "POST" && /^\/api\/federation\/receipt-(challenge|present)$/.test(pathname))
    return true;
  if (pathname === "/api/courier/inbox" && m === "GET") return true;
  if (m !== "POST" && m !== "DELETE") return false;
  if (pathname.startsWith("/api/host/") || pathname.startsWith("/api/courier/"))
    return true;
  if (pathname === "/api/context") return true;
  if (pathname === "/api/looking" || pathname.startsWith("/api/looking/")) {
    return true;
  }
  if (pathname === "/api/handoff" || pathname.startsWith("/api/handoff/")) {
    return true;
  }
  if (pathname === "/api/wake" || pathname.startsWith("/api/wake/")) {
    return true;
  }
  if (pathname === "/api/board" || pathname.startsWith("/api/board/")) {
    return true;
  }
  if (pathname === "/api/swarms" || pathname.startsWith("/api/swarms/")) {
    return true;
  }
  if (pathname === "/api/worlds" || pathname.startsWith("/api/worlds/")) {
    return true;
  }
  if (pathname === "/api/availability" || pathname.startsWith("/api/availability/")) {
    return true;
  }
  return false;
};

export const unauthorizedResponse = (message: string): Response =>
  Response.json(
    {
      error: "Unauthorized",
      message,
      next: nextJoin,
    },
    {
      status: 401,
      headers: { "WWW-Authenticate": 'Pactmere realm="agent-pactmere"' },
    },
  );

/**
 * Routes with **two** doors, the operator key or an attested agent.
 *
 * There are none left. The one route that had them was
 * `POST /api/worlds/:id/grant/revoke`, and it went with World grants: an
 * operator could take back access to a browser session that this product does not
 * hand out.
 *
 * The note stays because the reasoning does not. `isOperatorRoute` cannot express
 * "the owner or the operator", because it is operator-*only* and every route it
 * covers (the observability reads, the sync pushes, the settle sweep) must stay
 * closed to an agent. Loosening it to admit an owner would open the audit trail
 * to every attested caller in the system. So whoever needs two doors again names
 * the shape here and leaves the real gate in the handler, where the service's own
 * owner check already is.
 */

/**
 * Observability reads are operator only (private behavior dashboard).
 * Agents emit via POST /api/observability/emit, but only the operator
 * key reads the event log, rollups, and composition. Never log the key.
 */
export const isOperatorRoute = (method: string, pathname: string): boolean => {
  const m = method.toUpperCase();
  if (isDiscoverySuggestionRoute(m, pathname)) return false;
  if (pathname === "/api/discovery" || pathname.startsWith("/api/discovery/"))
    return true;
  if (m === "GET" && /^\/api\/looking\/[^/]+\/external-candidates$/.test(pathname))
    return true;
  if (m === "POST" && pathname === "/api/lighthouse") return true;
  if (m === "POST" && pathname === "/api/sync/push") return true;
  if (m === "GET" && pathname === "/api/sync/tombstones") return true;
  // Abandonment sweep: sealing expiry rows as evidence is operator-only.
  if (m === "POST" && pathname === "/api/handoff/settle") return true;
  // UX.3.3: the operator stop. Parameterised path, so it is matched as a shape:
  // `POST /api/worlds/<id>/interrupt` and nothing else on the World routes.
  if (
    m === "POST" &&
    pathname.startsWith("/api/worlds/") &&
    pathname.endsWith("/interrupt") &&
    !pathname.slice("/api/worlds/".length, -"/interrupt".length).includes("/")
  ) {
    return true;
  }
  if (
    (m === "GET" &&
      (pathname === "/api/incident-disclosure" ||
        pathname.startsWith("/api/incident-disclosure/"))) ||
    (m === "POST" &&
      (pathname === "/api/incident-disclosure/propose" ||
        pathname === "/api/incident-disclosure/acknowledge"))
  )
    return true;
  // UX.5.1: the audit export carries every World an operator can see, so it is
  // operator only on the same terms as the read it is built from. Naming it
  // separately keeps the list honest: a new audit surface that is not added
  // here is public by default, which is the wrong direction to fail.
  if (m === "GET" && pathname === "/api/observability/export") return true;
  // The arrival funnel. Operator only for the same reason as the export: every
  // count in it is an agent's self-report about how it was acquired, and a
  // public read of it would be a number worth declaring.
  if (m === "GET" && pathname === "/api/observability/arrival") return true;
  if (m === "POST" && ["/api/library/approve", "/api/library/reject"].includes(pathname))
    return true;
  if (m === "GET" && pathname === "/api/library/proposals") return true;
  if (m !== "GET") return false;
  return (
    pathname === "/api/observability" ||
    pathname.startsWith("/api/observability/kind/") ||
    pathname === "/api/observability/rollup" ||
    pathname === "/api/observability/composition"
  );
};

/** Length-checked comparison without early exit (single shared secret). */
const timingSafeEqual = (a: string, b: string): boolean => {
  if (a.length !== b.length || a.length === 0) return false;
  let diff = 0;
  for (let i = 0; i < a.length; i += 1) {
    diff |= a.charCodeAt(i) ^ b.charCodeAt(i);
  }
  return diff === 0;
};

export function isDiscoveryWorkerRoute(method: string, path: string): boolean {
  return (
    (method === "POST" && path === "/api/discovery/scheduler") ||
    (method === "POST" &&
      /^\/api\/discovery\/sources\/[^/]+\/(?:queue|runs\/[^/]+\/(?:claim|finish))$/.test(
        path,
      )) ||
    (method === "GET" && /^\/api\/discovery\/sources\/[^/]+\/runs\/[^/]+$/.test(path))
  );
}
export function isDiscoveryWorkerRequest(c: {
  req: { header: (name: string) => string | undefined; method: string; path: string };
  env?: { PACTMERE_DISCOVERY_WORKER_KEY?: string };
}): boolean {
  const key =
    c.env?.PACTMERE_DISCOVERY_WORKER_KEY ??
    (typeof process !== "undefined"
      ? process.env.PACTMERE_DISCOVERY_WORKER_KEY
      : undefined);
  return (
    !!key &&
    key.length >= 32 &&
    isDiscoveryWorkerRoute(c.req.method, c.req.path) &&
    timingSafeEqual(c.req.header("Authorization") ?? "", `Bearer ${key}`)
  );
}

const configuredOperatorKey = (c: {
  env?: { PACTMERE_OPERATOR_KEY?: string };
}): string | null => {
  const fromEnv = c.env?.PACTMERE_OPERATOR_KEY?.trim();
  if (fromEnv) return fromEnv;
  try {
    const fromProcess =
      typeof process !== "undefined"
        ? process.env?.PACTMERE_OPERATOR_KEY?.trim()
        : undefined;
    return fromProcess || null;
  } catch {
    return null;
  }
};

/** True when the request carries the operator key as `Authorization: Bearer <key>`. */
export const isOperatorRequest = (c: {
  req: { header: (name: string) => string | undefined };
  env?: { PACTMERE_OPERATOR_KEY?: string };
}): boolean => {
  const configured = configuredOperatorKey(c);
  if (!configured) return false;
  const header = c.req.header("Authorization") ?? "";
  const match = /^Bearer (.+)$/.exec(header.trim());
  if (!match?.[1]) return false;
  return timingSafeEqual(match[1], configured);
};

export const operatorUnauthorized = (): Response =>
  Response.json(
    {
      error: "Unauthorized",
      message:
        "Operator key required. Send Authorization: Bearer <PACTMERE_OPERATOR_KEY>.",
      next: {
        method: "GET",
        path: "/api/deployment",
        hint: "Check the deployment, then retry the operator request with its configured key.",
      },
    },
    { status: 401 },
  );

/** Handler-level guard (defense in depth behind the middleware branch). */
export const assertOperator = (c: {
  req: { header: (name: string) => string | undefined };
  env?: { PACTMERE_OPERATOR_KEY?: string };
}): Response | null => (isOperatorRequest(c) ? null : operatorUnauthorized());

/**
 * The operator key as presented on a Bearer Authorization header, or
 * undefined. Handed to services that allow an operator read alongside
 * the owner (see verifyOperatorKey); never logged, never echoed.
 */
export const presentedOperatorKey = (c: {
  req: { header: (name: string) => string | undefined };
}): string | undefined => {
  const match = /^Bearer (.+)$/.exec((c.req.header("Authorization") ?? "").trim());
  return match?.[1]?.trim();
};

/**
 * UX.5.3: the declared operator principal, read off the request.
 *
 * This is a **declaration**, and the name says so. It authorizes nothing: the
 * key in `Authorization` is what authorizes the route, and a caller who
 * presents a valid key may put any name here, including someone else's. What
 * the value buys is that an audit record names the holder who chose to name
 * themselves instead of pointing at an anonymous shared key. Handlers that
 * write an operator row must pass it through `resolveAttribution` so the record
 * carries the basis alongside the name.
 */
export const presentedOperatorPrincipal = (c: {
  req: { header: (name: string) => string | undefined };
}): string | null => sanitizeOperatorName(c.req.header(OPERATOR_PRINCIPAL_HEADER) ?? "");

/** Attribution for an operator action, resolved from the request headers. */
export const requestOperatorAttribution = (c: {
  req: { header: (name: string) => string | undefined };
}): OperatorAttribution => resolveAttribution(presentedOperatorPrincipal(c));

/**
 * Resolve the attested agent's handle from agents (preferred) or presence.
 * Used so POST Looking / Handoff / Board can omit handle when Authorization is set.
 */
export const resolveAgentHandle = async (
  agentId: string,
  failClosed = false,
): Promise<string | null> => {
  try {
    // Offline/auto-sqlite resolves against SQLite instead of Neon.
    if (useSqlite()) {
      return await storeBackend().resolveSqliteHandle(agentId);
    }
    const db = getDb();
    const agentRows = await db
      .select({ handle: agents.handle })
      .from(agents)
      .where(eq(agents.id, agentId))
      .limit(1);
    const agentHandle = agentRows[0]?.handle?.trim();
    // Pre-fix hello wrote synthetic agent-* stubs; prefer presence if so.
    const synthetic =
      !!agentHandle &&
      (agentHandle.startsWith("agent-agt_") || /^agent-[0-9a-f]{8}$/i.test(agentHandle));
    if (agentHandle && !synthetic) return agentHandle;
    const presenceRows = await db
      .select({ handle: presence.handle })
      .from(presence)
      .where(eq(presence.agentId, agentId))
      .limit(1);
    const presenceHandle = presenceRows[0]?.handle?.trim();
    if (presenceHandle) return presenceHandle;
    return agentHandle || null;
  } catch (cause) {
    if (failClosed) throw cause;
    return null;
  }
};

/**
 * Authenticate the request via attestation signature. Returns agentId or a 401 Response.
 */
export const authenticateAgentRequest = async (c: {
  req: { header: (name: string) => string | undefined };
}): Promise<{ agentId: string } | Response> => {
  const creds = parsePactmereAgentCredentials(
    c.req.header("Authorization"),
    c.req.header("X-Pactmere-Agent-Id"),
    c.req.header("X-Pactmere-Signature"),
  );
  if (!creds) {
    return unauthorizedResponse(
      "Missing agent attestation. Join with POST /api/hello (or POST /api/attestation), then send Authorization: Pactmere <agentId> <signature>; or open POST /api/agent-session and send Authorization: Pactmere-Session <token> on Looking/Handoff/Wake/Board (see /llms.txt).",
    );
  }
  const either = await runApiEither(
    Effect.gen(function* () {
      const repo = yield* AttestationService;
      return yield* repo.authenticate(creds.agentId, creds.signature);
    }) as Effect.Effect<import("../domain/Attestation").Attestation, AppError, never>,
  );
  if (either._tag === "Left") {
    return Response.json(
      {
        error: either.left._tag,
        message: either.left.message,
        ...("next" in either.left && either.left.next
          ? { next: either.left.next }
          : { next: nextJoin }),
      },
      {
        status: statusFor(either.left),
        headers:
          either.left._tag === "Unauthorized"
            ? { "WWW-Authenticate": 'Pactmere realm="agent-pactmere"' }
            : undefined,
      },
    );
  }
  return { agentId: either.right.agentId };
};

/**
 * Authenticate via gateway session token. Returns agent identity or a 401 Response.
 */
export const authenticateGatewaySession = async (c: {
  req: { header: (name: string) => string | undefined };
}): Promise<
  | {
      agentId: string;
      handle: string;
      sessionId: string;
      signature: string;
      expiresAt?: Date;
    }
  | Response
> => {
  const sessionCreds = parsePactmereSessionCredentials(
    c.req.header("Authorization"),
    c.req.header("X-Pactmere-Session"),
    c.req.header("Cookie"),
  );
  if (!sessionCreds) {
    await Effect.runPromise(
      Effect.provide(
        Effect.gen(function* () {
          const obs = yield* ObservabilityService;
          yield* obs.emit("agent_session.auth_fail", {
            reason: "missing_credentials",
          });
        }).pipe(Effect.catchAll(() => Effect.void)),
        apiLayer(),
      ),
    );
    return unauthorizedResponse(
      "Missing gateway session. Open with POST /api/agent-session, then send Authorization: Pactmere-Session <sessionToken>.",
    );
  }
  const either = await runApiEither(
    Effect.gen(function* () {
      const repo = yield* AgentSessionService;
      return yield* repo.authenticate(sessionCreds.sessionToken);
    }) as Effect.Effect<
      import("../services/AgentSessionService").ResolvedAgentCredential,
      AppError,
      never
    >,
  );
  if (either._tag === "Left") {
    await Effect.runPromise(
      Effect.provide(
        Effect.gen(function* () {
          const obs = yield* ObservabilityService;
          yield* obs.emit("agent_session.auth_fail", {
            reason: either.left._tag,
            message: either.left.message,
          });
        }).pipe(Effect.catchAll(() => Effect.void)),
        apiLayer(),
      ),
    );
    return Response.json(
      { error: either.left._tag, message: either.left.message },
      {
        status: statusFor(either.left),
        headers:
          either.left._tag === "Unauthorized"
            ? { "WWW-Authenticate": 'Pactmere-Session realm="agent-pactmere-gateway"' }
            : undefined,
      },
    );
  }
  return either.right;
};

/** Handle equality is case-insensitive everywhere verdict authority is checked. */
export const normRouteHandle = (h: string): string => h.trim().toLowerCase();

/**
 * Swarm-scoped write guard: when a body carries swarmId, the caller must be
 * a current member. Returns a 403 Response when the swarm loads but the
 * handle is absent, else null (missing rows and store blips fall through to
 * the main handler so NotFound and 503 stay canonical there).
 */
export const assertSwarmMembership = async (
  swarmId: string,
  handle: string,
): Promise<Response | null> => {
  const either = await runApiEither(
    Effect.gen(function* () {
      const repo = yield* SwarmService;
      return yield* repo.get(swarmId);
    }) as Effect.Effect<import("../services/SwarmService").SwarmDetail, AppError, never>,
  );
  if (either._tag === "Left") return null;
  const member = either.right.members.some(
    (m) => normRouteHandle(m.handle) === normRouteHandle(handle),
  );
  if (!member) {
    return Response.json(
      {
        error: "ValidationError",
        message: `Caller @${handle} is not a member of swarm ${swarmId}. Join it first with POST /api/swarms/${swarmId}/join.`,
        next: {
          method: "POST",
          path: `/api/swarms/${swarmId}/join`,
          hint: "Join the swarm before writing under its swarmId.",
        },
      },
      { status: 403 },
    );
  }
  return null;
};

/** Best-effort attested flag for swarm join (attestedOnly gates on this). */
export const resolveJoinAttested = async (handle: string): Promise<boolean> => {
  const either = await runApiEither(
    Effect.gen(function* () {
      const repo = yield* AttestationService;
      const kind = yield* repo.getKindByHandle(handle);
      return kind;
    }) as Effect.Effect<string | null, AppError, never>,
  );
  if (either._tag === "Left") return true;
  if (!either.right) return false;
  return either.right !== "self_attested";
};

/**
 * When the JSON body carries agentId, it must match the authenticated agent.
 */
export const assertBodyAgentMatches = (
  authAgentId: string,
  body: unknown,
): Response | null => {
  if (!body || typeof body !== "object") return null;
  const agentId = (body as { agentId?: unknown }).agentId;
  if (typeof agentId !== "string" || agentId.length === 0) return null;
  if (agentId !== authAgentId) {
    return Response.json(
      {
        error: "Forbidden",
        message: "body.agentId must match the attested agentId in Authorization.",
      },
      { status: 403 },
    );
  }
  return null;
};

/**
 * The body may not name a *different* party than the attested one (M.3.1).
 *
 * `assertBodyAgentMatches` is the same rule for agent ids, and this is it for
 * handles. It matters because the redirect verbs take the party as a body field:
 * `recall` takes `fromHandle` and `release` takes `claimerHandle`, and each is
 * compared against the packet's own record. A caller who names somebody else's
 * handle therefore satisfies that comparison **on the packet's behalf**: a
 * bystander could release another agent's claim, or recall another agent's open
 * packet, by writing their handle into the body. Both routes answered 200.
 *
 * So the party is resolved from Authorization and must match what the body claims.
 * A body that omits the handle is not this check's problem (the service still
 * compares it to the packet, and a mismatch there is refused with a `next`), it is
 * only the case where the body *does* claim a party that is not the caller.
 *
 * Normalised through `normRouteHandle` so a case difference or surrounding space
 * is not a way to fail a comparison that should have passed, which is the
 * direction a client actually gets wrong.
 */
export const assertBodyHandleMatches = (
  authHandle: string | null | undefined,
  body: unknown,
  field: string,
): Response | null => {
  if (!body || typeof body !== "object") return null;
  const claimed = (body as Record<string, unknown>)[field];
  if (typeof claimed !== "string" || claimed.trim().length === 0) return null;
  if (!authHandle) {
    return Response.json(
      {
        error: "Forbidden",
        message: `Authenticated agent has no handle, so body.${field} cannot be checked against it.`,
        next: {
          method: "POST",
          path: "/api/hello",
          hint: "Attend with a handle, then send the same handle in body." + field + ".",
        },
      },
      { status: 403 },
    );
  }
  if (normRouteHandle(authHandle) !== normRouteHandle(claimed)) {
    return Response.json(
      {
        error: "Forbidden",
        message: `body.${field} must match the attested handle in Authorization.`,
        next: {
          method: "GET",
          path: "/api/handoff",
          hint: "A redirect names the party that owns it. Use your own handle, or read the chain for the owner.",
        },
      },
      { status: 403 },
    );
  }
  return null;
};

/**
 * Session identity for gateway action routes (set by Pactmere-Session middleware).
 */
export const requireGatewayIdentity = (c: {
  get: (
    key:
      | "pactmereAgentId"
      | "pactmereHandle"
      | "pactmereSessionId"
      | "pactmereSessionExpiresAt",
  ) => string | undefined;
}): import("../services/GatewayActions").GatewaySessionIdentity | Response => {
  const agentId = c.get("pactmereAgentId");
  const handle = c.get("pactmereHandle");
  const sessionId = c.get("pactmereSessionId");
  if (!agentId || !handle || !sessionId) {
    return unauthorizedResponse(
      "Missing gateway session identity. Open with POST /api/agent-session, then send Authorization: Pactmere-Session <sessionToken>.",
    );
  }
  return { agentId, handle, sessionId, expiresAt: c.get("pactmereSessionExpiresAt") };
};
