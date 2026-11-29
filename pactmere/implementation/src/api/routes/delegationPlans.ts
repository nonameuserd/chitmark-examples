import type { Hono, Context } from "hono";
import type { PactmereAppEnv } from "../types";
import { assertDb, runEffect } from "../layers";
import { readJson } from "../http";
import { Effect } from "effect";
import {
  DelegationPlanService,
  type PlanAccess,
} from "../../services/DelegationPlanService";
import { presentedOperatorKey } from "../auth";
import { nextJoin, type NextAction } from "../../lib/effect";

/** The next legal call after a rejected plan write. */
const nextPlan: NextAction = {
  method: "POST",
  path: "/api/delegation-plans",
  hint: "Open a plan with ownerHandle and ownerAgentId, or attach a node key to an existing plan.",
};

/** The recovery when a plan route is called without a resolvable handle. */
const nextRejoin: NextAction = {
  method: "POST",
  path: "/api/hello",
  hint: "Re-join, then send the returned signature as Authorization on the plan route.",
};

/**
 * Register delegation-plan routes on the Pactmere API. Plans execute
 * through handoff packets plus garden sessions on the active store;
 * every mutation stays attested through the default middleware, and
 * the service enforces envelopes plus explicit slices on every path.
 *
 * A plan id is not a capability. Every plan-scoped route resolves the
 * caller's handle from the attested request, never the body, and the
 * service refuses anything but the owner (or the operator).
 */
export const registerDelegationPlanRoutes = (app: Hono<PactmereAppEnv>): void => {
  const needJson = async (c: Context) => {
    const body = await readJson(c);
    if (!body || typeof body !== "object") {
      return {
        error: c.json(
          {
            error: "ValidationError",
            message: "JSON body required",
            next: nextPlan,
          },
          400,
        ) as Response,
        body: null,
      };
    }
    return { error: null, body: body as Record<string, unknown> };
  };

  /**
   * Caller identity for a plan route. Taken from the attested request,
   * never the body, so ownership cannot be spoofed and a plan id
   * cannot be spent against another handle's work.
   */
  const requireAccess = (c: Context<PactmereAppEnv>): PlanAccess | Response => {
    const handle = c.get("pactmereHandle");
    if (!handle) {
      return c.json(
        {
          error: "ValidationError",
          message:
            "No attested handle on this request. Re-join with POST /api/hello and send the returned signature as Authorization.",
          next: nextRejoin,
        },
        400,
      );
    }
    const operatorKey = presentedOperatorKey(c);
    return { handle, ...(operatorKey ? { operatorKey } : {}) };
  };

  const needNodeKey = (c: Context<PactmereAppEnv>, body: Record<string, unknown>) => {
    const key = (body as { key?: unknown }).key;
    if (typeof key !== "string" || key.length === 0) {
      return c.json(
        {
          error: "ValidationError",
          message: "node key required",
          next: {
            method: "GET",
            path: `/api/delegation-plans/`,
            hint: "Read the plan to list node keys, then retry with the key you mean.",
          } satisfies NextAction,
        },
        400,
      );
    }
    return key;
  };

  app.post("/api/delegation-plans", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const access = requireAccess(c);
    if (access instanceof Response) return access;
    const { error, body } = await needJson(c);
    if (error) return error;
    const bodyRec = body as Record<string, unknown>;
    // The attested identity wins over whatever the body claims.
    const claimedAgentId = bodyRec.ownerAgentId;
    if (
      typeof claimedAgentId === "string" &&
      claimedAgentId !== c.get("pactmereAgentId")
    ) {
      return c.json(
        {
          error: "Forbidden",
          message: "ownerAgentId must match the attested agentId in Authorization.",
          next: nextPlan,
        },
        403,
      );
    }
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* DelegationPlanService;
        return yield* repo.create({
          ...bodyRec,
          ownerHandle: access.handle,
          ownerAgentId: c.get("pactmereAgentId"),
        } as never);
      }),
    );
  });

  app.post("/api/delegation-plans/:id/start-ready", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const access = requireAccess(c);
    if (access instanceof Response) return access;
    const id = c.req.param("id");
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* DelegationPlanService;
        return yield* repo.startReady(id, access);
      }),
    );
  });

  app.post("/api/delegation-plans/:id/sync-node", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const access = requireAccess(c);
    if (access instanceof Response) return access;
    const { error, body } = await needJson(c);
    if (error) return error;
    const id = c.req.param("id");
    const key = needNodeKey(c, body as Record<string, unknown>);
    if (typeof key !== "string") return key;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* DelegationPlanService;
        return yield* repo.syncNode(id, key, access);
      }),
    );
  });

  app.post("/api/delegation-plans/:id/replan-node", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const access = requireAccess(c);
    if (access instanceof Response) return access;
    const { error, body } = await needJson(c);
    if (error) return error;
    const id = c.req.param("id");
    const key = needNodeKey(c, body as Record<string, unknown>);
    if (typeof key !== "string") return key;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* DelegationPlanService;
        return yield* repo.replanNode(id, key, body as never, access);
      }),
    );
  });

  app.post("/api/delegation-plans/:id/cancel", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const access = requireAccess(c);
    if (access instanceof Response) return access;
    const id = c.req.param("id");
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* DelegationPlanService;
        return yield* repo.cancel(id, access);
      }),
    );
  });

  app.get("/api/delegation-plans/:id", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const access = requireAccess(c);
    if (access instanceof Response) return access;
    const id = c.req.param("id");
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* DelegationPlanService;
        return yield* repo.get(id, access);
      }),
    );
  });

  app.get("/api/delegation-plans/:id/result", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const access = requireAccess(c);
    if (access instanceof Response) return access;
    const id = c.req.param("id");
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* DelegationPlanService;
        return yield* repo.result(id, access);
      }),
    );
  });

  app.get("/api/delegation-plans/:id/trace", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const access = requireAccess(c);
    if (access instanceof Response) return access;
    const id = c.req.param("id");
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* DelegationPlanService;
        return yield* repo.trace(id, access);
      }),
    );
  });

  app.get("/api/delegation-plans/:id/why", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const access = requireAccess(c);
    if (access instanceof Response) return access;
    const id = c.req.param("id");
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* DelegationPlanService;
        return yield* repo.why(id, access);
      }),
    );
  });
};
