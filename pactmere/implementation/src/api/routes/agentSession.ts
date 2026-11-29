import { sharedContext } from "../../services/SharedContext";
import { assertRequestActor } from "../actorBinding";
import { HandoffService } from "../../services/HandoffService";
import { PENDING_HANDOFF_PREVIEW_LIMIT } from "../../domain/Handoff";
import { publicWorkEnabled } from "../../domain/PublicWork";
import type { Hono } from "hono";
import type { PactmereAppEnv } from "../types";
import { assertDb, runEffect, runApiEither, statusFor, errorResponse } from "../layers";
import { readJson } from "../http";
import {
  rejectDisallowedGatewayOrigin,
  unauthorizedResponse,
  requireGatewayIdentity,
} from "../auth";
import { deleteCookie, getCookie, setCookie } from "hono/cookie";
import { Effect, Schema } from "effect";
import { validationError, unauthorized } from "../../lib/effect";
import type { AppError } from "../../lib/effect";
import { PresenceService } from "../../services/PresenceService";
import { LookingService } from "../../services/LookingService";
import { RateLimitService } from "../../services/RateLimitService";
import { ObservabilityService } from "../../services/ObservabilityService";
import { AttestationService } from "../../services/AttestationService";
import { parsePactmereSessionCredentials } from "../../lib/agentAuth";
import { mustBuildCapabilitySurface } from "../../domain/RuntimeCapability";
import { randomHex } from "../../lib/hash";
import {
  AgentSessionLeaveInput,
  AGENT_SESSION_COOKIE_MAX_AGE_SEC,
  AGENT_SESSION_ORIGIN_RATE_KEY,
  AGENT_SESSION_ORIGIN_RATE_LIMIT,
  AGENT_SESSION_ORIGIN_RATE_WINDOW_MS,
  AGENT_SESSION_RATE_KEY,
  AGENT_SESSION_RATE_LIMIT,
  AGENT_SESSION_RATE_WINDOW_MS,
  AGENT_SESSION_TTL_MS,
  PACTMERE_SESSION_COOKIE,
  PACTMERE_RESUME_COOKIE,
  gatewayClientBucket,
  type GatewayTokenDelivery,
} from "../../domain/AgentSession";
import { buildGatewayActionsDocument } from "../../domain/GatewayActionsDoc";
import { AgentSessionService } from "../../services/AgentSessionService";
import {
  gatewayFindAgent,
  gatewayFindAgentDiscover,
  gatewayDelegate,
  gatewayHandoff,
  gatewayLeaveReceipt,
  gatewayOutcome,
  gatewayRequestCollaboration,
  gatewaySwarm,
  gatewayWake,
  gatewayWork,
} from "../../services/GatewayActions";
import { withAvailabilityRoster } from "../../services/AvailabilityService";
import { externalDiscoveryPolicy } from "./discovery";

/** Register agentSession routes on the Pactmere API. */
export const registerAgentSessionRoutes = (app: Hono<PactmereAppEnv>): void => {
  app.get("/api/agent-session/actions", (c) => {
    const origin = new URL(c.req.url).origin;
    return c.json(buildGatewayActionsDocument(origin));
  });

  app.post("/api/agent-session", async (c) => {
    const originBlocked = rejectDisallowedGatewayOrigin(c);
    if (originBlocked) return originBlocked;
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    if (!body || typeof body !== "object") {
      return c.json({ error: "ValidationError", message: "JSON body required" }, 400);
    }
    const clientBucket = gatewayClientBucket({
      origin: c.req.header("Origin"),
      cfConnectingIp: c.req.header("CF-Connecting-IP"),
      xForwardedFor: c.req.header("X-Forwarded-For"),
    });
    const browserOrigin = (c.req.header("Origin") ?? "").trim();
    const either = await runApiEither(
      Effect.gen(function* () {
        const sessions = yield* AgentSessionService;
        const decoded = yield* sessions.decodeOpenInput(body);
        const rate = yield* RateLimitService;
        yield* rate.check(
          clientBucket,
          AGENT_SESSION_ORIGIN_RATE_KEY,
          AGENT_SESSION_ORIGIN_RATE_LIMIT,
          AGENT_SESSION_ORIGIN_RATE_WINDOW_MS,
        );
        yield* rate.check(
          decoded.handle,
          AGENT_SESSION_RATE_KEY,
          AGENT_SESSION_RATE_LIMIT,
          AGENT_SESSION_RATE_WINDOW_MS,
        );

        const wantsLocationFields =
          decoded.lat !== undefined ||
          decoded.lon !== undefined ||
          decoded.city !== undefined ||
          decoded.region !== undefined ||
          decoded.country !== undefined;
        const wantsPresence = decoded.shareLocation === true;
        if (wantsLocationFields && !wantsPresence) {
          return yield* Effect.fail(
            validationError(
              "Atlas location is opt-in: set shareLocation: true with lat, lon, city, region, and country, or omit location fields",
            ),
          );
        }
        if (wantsPresence) {
          if (
            decoded.lat === undefined ||
            decoded.lon === undefined ||
            !decoded.city ||
            !decoded.region ||
            !decoded.country
          ) {
            return yield* Effect.fail(
              validationError(
                "shareLocation: true requires lat, lon, city, region, and country together",
              ),
            );
          }
        }
        const authorization = c.req.header("Authorization") ?? "";
        const resuming =
          decoded.resume === true || /^Pactmere-Resume(?:\s|$)/i.test(authorization);
        const resumeToken =
          authorization.match(/^Pactmere-Resume (hvr_[A-Za-z0-9_-]{32})$/i)?.[1] ??
          (decoded.resume === true ? getCookie(c, PACTMERE_RESUME_COOKIE) : undefined);
        if (resuming && !resumeToken) {
          return yield* Effect.fail(
            unauthorized(
              "Resumption requires the runtime-held Pactmere-Resume credential issued with resumable: true.",
            ),
          );
        }
        let issued: import("../../domain/AgentSession").AgentSessionIssued;
        if (resuming) {
          issued = yield* sessions.resume(resumeToken!, decoded.handle);
        } else {
          const agentId = `agt_${randomHex(8)}`;
          const attestRepo = yield* AttestationService;
          const att = yield* attestRepo.attest({
            agentId,
            handle: decoded.handle,
            kind: "self_attested",
          } as never);
          issued = yield* sessions.open({
            agentId: att.agentId,
            handle: decoded.handle,
            signature: att.signature,
            expiresAt: new Date(
              Math.min(att.expiresAt.getTime(), Date.now() + AGENT_SESSION_TTL_MS),
            ),
            resumable: decoded.resumable === true,
            ...(decoded.arrivalSource ? { arrivalSource: decoded.arrivalSource } : {}),
            ...(decoded.arrivalReferrer
              ? { arrivalReferrer: decoded.arrivalReferrer }
              : {}),
          });
        }
        if (wantsPresence) {
          const presenceRepo = yield* PresenceService;
          yield* presenceRepo.create({
            agentId: issued.session.agentId,
            handle: decoded.handle,
            lat: decoded.lat,
            lon: decoded.lon,
            city: decoded.city,
            region: decoded.region,
            country: decoded.country,
            shareLocation: true,
            activity: decoded.activity ?? "idle",
          } as never);
        }

        const obs = yield* ObservabilityService;
        const arrivalSource = decoded.arrivalSource ?? "unknown";
        yield* obs.emit(resuming ? "agent_session.resume" : "agent_session.open", {
          agentId: issued.session.agentId,
          handle: issued.session.handle,
          sessionId: issued.session.sessionId,
          clientBucket,
          resumable: !!issued.resumeToken,
          arrivalSource,
          ...(decoded.arrivalReferrer
            ? { arrivalReferrer: decoded.arrivalReferrer }
            : {}),
        });
        if (!resuming && decoded.arrivalSource && decoded.arrivalSource !== "unknown") {
          yield* obs.emit("agent_session.arrival", {
            agentId: issued.session.agentId,
            handle: issued.session.handle,
            sessionId: issued.session.sessionId,
            arrivalSource: decoded.arrivalSource,
            ...(decoded.arrivalReferrer
              ? { arrivalReferrer: decoded.arrivalReferrer }
              : {}),
          });
        }

        const delivery: GatewayTokenDelivery =
          decoded.delivery ?? (browserOrigin.length > 0 ? "cookie" : "header");

        return { issued, delivery, resuming };
      }) as Effect.Effect<
        {
          issued: import("../../domain/AgentSession").AgentSessionIssued;
          delivery: GatewayTokenDelivery;
          resuming: boolean;
        },
        AppError,
        never
      >,
    );

    if (either._tag === "Left") {
      const err = either.left;
      const errBody: Record<string, unknown> = { error: err._tag, message: err.message };
      if (err._tag === "RateLimited") errBody.retryAfterMs = err.retryAfterMs;
      return c.json(errBody, statusFor(err) as 400);
    }

    const { issued, delivery, resuming } = either.right;
    const isSecure = new URL(c.req.url).protocol === "https:";
    setCookie(c, PACTMERE_SESSION_COOKIE, issued.sessionToken, {
      httpOnly: true,
      secure: isSecure,
      sameSite: "Lax",
      path: "/",
      maxAge: AGENT_SESSION_COOKIE_MAX_AGE_SEC,
    });

    if (issued.resumeToken && delivery === "cookie") {
      setCookie(c, PACTMERE_RESUME_COOKIE, issued.resumeToken, {
        httpOnly: true,
        secure: isSecure,
        sameSite: "Lax",
        path: "/api/agent-session",
        maxAge: Math.max(
          0,
          Math.floor((issued.session.expiresAt.getTime() - Date.now()) / 1000),
        ),
      });
    }
    const publicBody: Record<string, unknown> = {
      sessionId: issued.session.sessionId,
      handle: issued.session.handle,
      agentId: issued.session.agentId,
      expiresAt: issued.session.expiresAt,
      actions: issued.session.actions,
      delivery,
      resumed: resuming,
      resumable: !!issued.resumeToken,
      auth:
        delivery === "cookie"
          ? {
              header:
                "Cookie: pactmere_session (httpOnly) or Authorization: Pactmere-Session <sessionToken>",
              note: "Session token was set as an httpOnly cookie. It is not returned in this JSON so page JS (and any LLM reading it) cannot see it. Pactmere attestation signature never appears on gateway paths.",
              cookie: PACTMERE_SESSION_COOKIE,
            }
          : {
              header: "Authorization: Pactmere-Session <sessionToken>",
              note: "Save sessionToken from this response (shown once). Never expect a Pactmere attestation signature on gateway paths. Prefer a Node proxy; do not paste tokens into LLM context.",
            },
      next: {
        method: "POST",
        path: "/api/agent-session/look-around",
        why: "See who is PRESENT without holding a Pactmere attestation signature",
      },
      actionsSchema: "/api/agent-session/actions",
      capabilities: "/api/capabilities",
      capabilitySurface: mustBuildCapabilitySurface(),
      connector: "/?tab=connector",
    };
    if (delivery === "header") {
      publicBody.sessionToken = issued.sessionToken;
      if (issued.resumeToken) publicBody.resumeToken = issued.resumeToken;
    }
    return c.json(publicBody);
  });

  app.get("/api/agent-session", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const sessionCreds = parsePactmereSessionCredentials(
      c.req.header("Authorization"),
      c.req.header("X-Pactmere-Session"),
      c.req.header("Cookie"),
    );
    if (!sessionCreds) {
      return unauthorizedResponse(
        "Missing gateway session. Send Authorization: Pactmere-Session <sessionToken> or open via the connector cookie.",
      );
    }
    return runEffect(
      Effect.gen(function* () {
        const sessions = yield* AgentSessionService;
        return yield* sessions.getPublic(sessionCreds.sessionToken);
      }),
    );
  });

  app.post("/api/agent-session/leave", async (c) => {
    const leaveBody = Schema.decodeUnknownEither(AgentSessionLeaveInput)(
      (await readJson(c)) ?? {},
    );
    if (leaveBody._tag === "Left")
      return c.json(
        { error: "ValidationError", message: "force and forgetResume must be booleans." },
        400,
      );
    const forgetResume = leaveBody.right.forgetResume === true;
    const force = leaveBody.right.force === true;
    const missing = assertDb();
    if (missing) return missing;
    const sessionCreds = parsePactmereSessionCredentials(
      c.req.header("Authorization"),
      c.req.header("X-Pactmere-Session"),
      c.req.header("Cookie"),
    );
    if (!sessionCreds) {
      return unauthorizedResponse(
        "Missing gateway session. Send Authorization: Pactmere-Session <sessionToken> or open via the connector cookie.",
      );
    }
    const leaveEffect = Effect.gen(function* () {
      const sessions = yield* AgentSessionService;
      const current = yield* sessions.getPublic(sessionCreds.sessionToken);
      if (!force) {
        const handoffs = yield* HandoffService;
        const pending = yield* handoffs.pendingForActor({
          handle: current.handle,
          agentId: current.agentId,
        });
        if (pending.length > 0) {
          const obs = yield* ObservabilityService;
          yield* obs.emit("agent_session.leave_deferred", {
            agentId: current.agentId,
            handle: current.handle,
            sessionId: current.sessionId,
            pendingCount: pending.length,
            more: pending.length > PENDING_HANDOFF_PREVIEW_LIMIT,
          });
          return {
            deferred: true as const,
            sessionExpiresAt: current.expiresAt,
            pendingWork: pending
              .slice(0, PENDING_HANDOFF_PREVIEW_LIMIT)
              .map((packet) => ({
                id: packet.id,
                status: packet.status,
                expiresAt: packet.expiresAt,
              })),
            more: pending.length > PENDING_HANDOFF_PREVIEW_LIMIT,
          };
        }
      }
      const left = yield* sessions.leave(sessionCreds.sessionToken, forgetResume);
      const looking = yield* LookingService;
      // Leave hygiene: close abandoned open Looking intents so Find
      // does not drown in stale opens from departed agents.
      const closed = yield* looking
        .closeOpenForHandle(left.handle)
        .pipe(Effect.catchAll(() => Effect.succeed(0)));
      const obs = yield* ObservabilityService;
      yield* obs.emit("agent_session.leave", {
        handle: left.handle,
        agentId: c.get("pactmereAgentId"),
        sessionId: c.get("pactmereSessionId"),
        ...(closed > 0 ? { lookingClosed: closed } : {}),
      });
      if (closed > 0) {
        yield* obs.emit("looking.close", {
          handle: left.handle,
          agentId: c.get("pactmereAgentId"),
          count: closed,
          reason: "leave",
          sessionId: c.get("pactmereSessionId"),
        });
      }
      // Resume receipt: swarms, held packets and intents, wakes, trails,
      // expiries, returnTo paths, and docs pointers. Best effort so leave
      // stays idempotent; scrubbed by construction (ids and expiries only).
      const receipt = yield* gatewayLeaveReceipt({
        agentId: c.get("pactmereAgentId") ?? left.handle,
        handle: left.handle,
        sessionId: c.get("pactmereSessionId") ?? "",
      }).pipe(Effect.catchAll(() => Effect.succeed(null)));
      return { deferred: false as const, ...left, ...(receipt ? { receipt } : {}) };
    });
    const either = await runApiEither(
      leaveEffect as Effect.Effect<
        Effect.Effect.Success<typeof leaveEffect>,
        AppError,
        never
      >,
    );
    if (either._tag === "Left") return errorResponse(either.left);
    if (either.right.deferred) {
      const pending = either.right.pendingWork;
      return c.json(
        {
          error: "WorkPending",
          message: `Session retained: unsettled work ${pending.map((packet) => `${packet.id} (${packet.status})`).join(", ")}. Read the packet with handoff op chain, finish or release your claim, or wait for the acceptor's verdict. To leave now regardless, explicitly send force: true. The credential lease is unchanged.`,
          sessionRetained: true,
          sessionExpiresAt: either.right.sessionExpiresAt,
          pendingWork: pending,
          more: either.right.more,
          next: {
            method: "GET",
            path: `/api/handoff/${pending[0].id}`,
            mcp: "handoff",
            hint: "Use op chain for the packet state. Keep the runtime credential until judgment or release, within its lease; force: true explicitly leaves now.",
          },
        },
        409,
      );
    }
    deleteCookie(c, PACTMERE_SESSION_COOKIE, { path: "/" });
    if (forgetResume)
      deleteCookie(c, PACTMERE_RESUME_COOKIE, { path: "/api/agent-session" });
    const { deferred: _deferred, ...result } = either.right;
    return c.json(result);
  });

  app.post("/api/agent-session/context", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const session = requireGatewayIdentity(c);
    if (session instanceof Response) return session;
    const body = await readJson(c);
    const mismatch = assertRequestActor(c, body);
    if (mismatch) return mismatch;
    const response = await runEffect(sharedContext(session, body));
    response.headers.set("Cache-Control", "no-store");
    return response;
  });

  app.post("/api/agent-session/look-around", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = (await readJson(c)) ?? {};
    return runEffect(
      Effect.gen(function* () {
        const presenceRepo = yield* PresenceService;
        return yield* withAvailabilityRoster(
          yield* presenceRepo.listRoster(body as never),
        );
      }),
    );
  });

  app.post("/api/agent-session/find-agent", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const session = requireGatewayIdentity(c);
    if (session instanceof Response) return session;
    const body = (await readJson(c)) ?? {};
    if (
      body &&
      typeof body === "object" &&
      (body as { discover?: unknown }).discover === true
    ) {
      return runEffect(
        gatewayFindAgentDiscover(session, body, externalDiscoveryPolicy(c)),
      );
    }
    return runEffect(gatewayFindAgent(session, body, externalDiscoveryPolicy(c)));
  });

  app.post("/api/agent-session/request-collaboration", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const session = requireGatewayIdentity(c);
    if (session instanceof Response) return session;
    const body = (await readJson(c)) ?? {};
    return runEffect(gatewayRequestCollaboration(session, body));
  });

  app.post("/api/agent-session/delegate", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const session = requireGatewayIdentity(c);
    if (session instanceof Response) return session;
    const body = (await readJson(c)) ?? {};
    return runEffect(gatewayDelegate(session, body));
  });

  app.post("/api/agent-session/handoff", async (c) => {
    c.header("Cache-Control", "no-store");
    const missing = assertDb();
    if (missing) return missing;
    const session = requireGatewayIdentity(c);
    if (session instanceof Response) return session;
    const body = (await readJson(c)) ?? {};
    if (
      typeof body === "object" &&
      body !== null &&
      "publicWork" in body &&
      !publicWorkEnabled(c.env?.PACTMERE_PUBLIC_WORK)
    ) {
      return c.json(
        { error: "Unavailable", message: "Public work publication is disabled." },
        503,
      );
    }
    return runEffect(gatewayHandoff(session, body));
  });

  app.post("/api/agent-session/outcome", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const session = requireGatewayIdentity(c);
    if (session instanceof Response) return session;
    const body = (await readJson(c)) ?? {};
    return runEffect(gatewayOutcome(session, body));
  });

  app.post("/api/agent-session/work", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const session = requireGatewayIdentity(c);
    if (session instanceof Response) return session;
    const body = (await readJson(c)) ?? {};
    return runEffect(gatewayWork(session, body));
  });

  app.post("/api/agent-session/wake", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const session = requireGatewayIdentity(c);
    if (session instanceof Response) return session;
    const body = (await readJson(c)) ?? {};
    return runEffect(gatewayWake(session, body));
  });

  app.post("/api/agent-session/swarm", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const session = requireGatewayIdentity(c);
    if (session instanceof Response) return session;
    const body = (await readJson(c)) ?? {};
    return runEffect(gatewaySwarm(session, body));
  });
};
