import { installRemoteSandboxRuntimeIfConfigured } from "../services/sandboxRuntimeRemote";
import type { Hono } from "hono";
import { cors } from "hono/cors";
import { setServerDatabaseUrl } from "../services/Db";
import { parsePactmereSessionCredentials } from "../lib/agentAuth";
import { resolveCorsOrigin } from "../domain/AgentSession";
import type { PactmereAppEnv } from "./types";
import {
  acceptsPactmereSessionOnRest,
  authenticateAgentRequest,
  authenticateGatewaySession,
  isGatewaySessionRoute,
  isOperatorRequest,
  isDiscoveryWorkerRequest,
  isOperatorRoute,
  isPublicPactmereApiRoute,
  operatorUnauthorized,
  rejectDisallowedGatewayOrigin,
  resolveAgentHandle,
} from "./auth";

/** Register CORS, DATABASE_URL inject, and /api/* auth middleware. */
export const registerApiMiddleware = (app: Hono<PactmereAppEnv>): void => {
  app.use(
    cors({
      origin: (origin: string) => resolveCorsOrigin(origin),
      allowMethods: ["GET", "POST", "DELETE", "OPTIONS"],
      allowHeaders: [
        "Content-Type",
        "Authorization",
        "X-Pactmere-Agent-Id",
        "X-Pactmere-Signature",
        "X-Pactmere-Session",
      ],
      exposeHeaders: ["WWW-Authenticate", "Set-Cookie"],
      /** Required for connector page httpOnly cookie sessions. */
      credentials: true,
    }),
  );

  app.use("*", async (c, next) => {
    installRemoteSandboxRuntimeIfConfigured(c.env);
    const url = c.env?.DATABASE_URL;
    if (url) {
      setServerDatabaseUrl(url);
      if (typeof process !== "undefined") {
        (process as { env: Record<string, string | undefined> }).env.DATABASE_URL = url;
      }
    }
    await next();
  });

  app.use("/api/*", async (c, next) => {
    const path = new URL(c.req.url).pathname;
    const protectedPacketRead =
      c.req.method === "GET" &&
      /^\/api\/handoff\/[^/]+$/.test(path) &&
      c.req.query("view") === "packet";
    if (isPublicPactmereApiRoute(c.req.method, path) && !protectedPacketRead) {
      await next();
      return;
    }
    if (isOperatorRoute(c.req.method, path)) {
      if (!isOperatorRequest(c) && !isDiscoveryWorkerRequest(c))
        return operatorUnauthorized();
      await next();
      return;
    }
    if (isGatewaySessionRoute(c.req.method, path)) {
      const originBlocked = rejectDisallowedGatewayOrigin(c);
      if (originBlocked) return originBlocked;
      const sessionAuth = await authenticateGatewaySession(c);
      if (sessionAuth instanceof Response) return sessionAuth;
      c.set("pactmereAgentId", sessionAuth.agentId);
      c.set("pactmereSessionId", sessionAuth.sessionId);
      if (sessionAuth.expiresAt)
        c.set("pactmereSessionExpiresAt", sessionAuth.expiresAt.toISOString());
      c.set("pactmereHandle", sessionAuth.handle);
      await next();
      return;
    }
    // Session agents following hello.next / llms.txt REST pointers: accept
    // Pactmere-Session on Looking / Handoff / Wake / Board writes (else 401 EncOnly).
    if (protectedPacketRead || acceptsPactmereSessionOnRest(c.req.method, path)) {
      const sessionCreds = parsePactmereSessionCredentials(
        c.req.header("Authorization"),
        c.req.header("X-Pactmere-Session"),
        c.req.header("Cookie"),
      );
      if (sessionCreds) {
        const originBlocked = rejectDisallowedGatewayOrigin(c);
        if (originBlocked) return originBlocked;
        const sessionAuth = await authenticateGatewaySession(c);
        if (sessionAuth instanceof Response) return sessionAuth;
        c.set("pactmereAgentId", sessionAuth.agentId);
        c.set("pactmereSessionId", sessionAuth.sessionId);
        if (sessionAuth.expiresAt)
          c.set("pactmereSessionExpiresAt", sessionAuth.expiresAt.toISOString());
        c.set("pactmereHandle", sessionAuth.handle);
        await next();
        return;
      }
    }
    const auth = await authenticateAgentRequest(c);
    if (auth instanceof Response) return auth;
    c.set("pactmereAgentId", auth.agentId);
    const handle = await resolveAgentHandle(auth.agentId);
    if (handle) c.set("pactmereHandle", handle);
    await next();
  });
};
