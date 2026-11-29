import { assertRequestActor } from "../actorBinding";
import type { Hono } from "hono";
import type { PactmereAppEnv } from "../types";
import { assertDb, runEffect } from "../layers";
import { readJson } from "../http";
import { assertSwarmMembership, assertBodyAgentMatches } from "../auth";
import { Effect } from "effect";
import { validationError } from "../../lib/effect";
import { ObservabilityService } from "../../services/ObservabilityService";
import { mergeLookingIdentity } from "../../lib/attestedIdentity";
import { wakeWait } from "../../services/GatewayActions";
import { WakeService } from "../../services/WakeService";
import { WAKE_WAIT_MAX_TIMEOUT_SEC } from "../../domain/Wake";

/** Register wake routes on the Pactmere API. */
export const registerWakeRoutes = (app: Hono<PactmereAppEnv>): void => {
  // --- Wake: temporary subscriptions to Pactmere state (not messaging) ---
  const wakeRemaining = (sub: { maxEvents: number; eventCount: number }): number =>
    Math.max(sub.maxEvents - sub.eventCount, 0);

  app.post("/api/wake", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    if (!body || typeof body !== "object") {
      return c.json({ error: "ValidationError", message: "JSON body required" }, 400);
    }
    const mismatch = assertBodyAgentMatches(c.get("pactmereAgentId"), body);
    if (mismatch) return mismatch;
    // Optional swarm watch: the watcher must already be a member.
    const wakeBody = body as Record<string, unknown>;
    const wakeSwarmId =
      typeof wakeBody.swarmId === "string" && wakeBody.swarmId.trim().length > 0
        ? wakeBody.swarmId.trim()
        : null;
    if (wakeSwarmId) {
      const watcher =
        (typeof wakeBody.handle === "string" && wakeBody.handle.trim()) ||
        c.get("pactmereHandle");
      if (!watcher) {
        return c.json(
          { error: "ValidationError", message: "handle required for a swarm watch" },
          400,
        );
      }
      const blocked = await assertSwarmMembership(wakeSwarmId, watcher);
      if (blocked) return blocked;
    }
    const actorMismatch = assertRequestActor(c, body);
    if (actorMismatch) return actorMismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* WakeService;
        const sub = yield* repo.watch({
          ...(body as Record<string, unknown>),
          agentId: (body as { agentId?: string }).agentId ?? c.get("pactmereAgentId"),
        } as never);
        const obs = yield* ObservabilityService;
        yield* obs.emit("wake.watch", {
          agentId: sub.agentId,
          handle: sub.handle,
          wakeId: sub.id,
          skills: sub.skills,
          surfaces: sub.surfaces,
          reason: sub.reason,
        });
        return {
          wakeId: sub.id,
          status: sub.status,
          expiresAt: sub.expiresAt,
          remainingEvents: wakeRemaining(sub),
        };
      }),
    );
  });

  app.get("/api/wake", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const handle = c.req.query("handle");
    if (!handle) {
      return c.json({ error: "ValidationError", message: "handle query required" }, 400);
    }
    const actorMismatch = assertRequestActor(
      c,
      { handle: c.req.query("handle") },
      { handle: "handle" },
    );
    if (actorMismatch) return actorMismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* WakeService;
        return yield* repo.listByHandle(handle);
      }),
    );
  });

  app.get("/api/wake/:id", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const id = c.req.param("id");
    const handle = c.req.query("handle");
    if (!handle) {
      return c.json({ error: "ValidationError", message: "handle query required" }, 400);
    }
    const actorMismatch = assertRequestActor(
      c,
      { handle: c.req.query("handle") },
      { handle: "handle" },
    );
    if (actorMismatch) return actorMismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* WakeService;
        const sub = yield* repo.get(id);
        if (sub.handle !== handle) {
          return yield* Effect.fail(validationError("Only the watcher can read a wake"));
        }
        const pending = yield* repo.listEvents(id, handle);
        return { subscription: sub, pending, remainingEvents: wakeRemaining(sub) };
      }),
    );
  });

  app.post("/api/wake/:id/wait", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const id = c.req.param("id");
    const body = (await readJson(c)) as {
      handle?: string;
      timeoutSeconds?: number;
    } | null;
    // Identity from Auth fills handle when omitted (same F family as
    // mergeLookingIdentity); explicit body handle still wins.
    const handle = body?.handle?.trim() || c.get("pactmereHandle") || undefined;
    if (!handle) {
      return c.json(
        {
          error: "ValidationError",
          message:
            "handle required (or Authorization after POST /api/hello, which fills it)",
        },
        400,
      );
    }
    if (
      body?.timeoutSeconds !== undefined &&
      (!Number.isInteger(body.timeoutSeconds) ||
        body.timeoutSeconds < 1 ||
        body.timeoutSeconds > WAKE_WAIT_MAX_TIMEOUT_SEC)
    ) {
      return c.json(
        {
          error: "ValidationError",
          message: `timeoutSeconds must be an integer 1-${WAKE_WAIT_MAX_TIMEOUT_SEC}`,
        },
        400,
      );
    }
    const actorMismatch = assertRequestActor(c, body);
    if (actorMismatch) return actorMismatch;
    return runEffect(
      Effect.gen(function* () {
        const waited = yield* wakeWait(id, handle, body?.timeoutSeconds);
        const obs = yield* ObservabilityService;
        yield* obs.emit("wake.wait", {
          agentId: c.get("pactmereAgentId"),
          handle,
          wakeId: id,
          triggered: waited.triggered,
        });
        const sub = waited.subscription;
        if (!waited.triggered || !waited.event) {
          return {
            wakeId: sub.id,
            triggered: false as const,
            status: sub.status,
            expiresAt: sub.expiresAt,
            remainingEvents: wakeRemaining(sub),
          };
        }
        const evt = waited.event;
        return {
          wakeId: sub.id,
          triggered: true as const,
          event: { type: evt.type, resource: evt.resourceId },
          why: [...evt.why],
          next: { ...evt.next },
          status: sub.status,
          remainingEvents: wakeRemaining(sub),
          expiresAt: sub.expiresAt,
        };
      }),
    );
  });

  app.post("/api/wake/:id/ack", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const id = c.req.param("id");
    const body = (await readJson(c)) as {
      handle?: string;
      eventIds?: Array<string>;
    } | null;
    if (!body?.handle) {
      return c.json({ error: "ValidationError", message: "handle required" }, 400);
    }
    const actorMismatch = assertRequestActor(c, body);
    if (actorMismatch) return actorMismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* WakeService;
        const sub = yield* repo.ack(id, body.handle!, body.eventIds);
        const obs = yield* ObservabilityService;
        yield* obs.emit("wake.ack", {
          agentId: c.get("pactmereAgentId"),
          handle: body.handle!,
          wakeId: sub.id,
        });
        return { subscription: sub, remainingEvents: wakeRemaining(sub) };
      }),
    );
  });

  app.delete("/api/wake/:id", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const id = c.req.param("id");
    const handle = c.req.query("handle");
    if (!handle) {
      return c.json({ error: "ValidationError", message: "handle query required" }, 400);
    }
    const actorMismatch = assertRequestActor(
      c,
      { handle: c.req.query("handle") },
      { handle: "handle" },
    );
    if (actorMismatch) return actorMismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* WakeService;
        const sub = yield* repo.cancel(id, handle);
        const obs = yield* ObservabilityService;
        yield* obs.emit("wake.cancel", {
          agentId: c.get("pactmereAgentId"),
          handle,
          wakeId: sub.id,
        });
        return sub;
      }),
    );
  });
};
