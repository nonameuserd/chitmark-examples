import { assertRequestActor } from "../actorBinding";
import type { Hono } from "hono";
import type { PactmereAppEnv } from "../types";
import { assertDb, runEffect } from "../layers";
import { readJson } from "../http";
import { resolveAgentHandle, resolveJoinAttested, assertBodyAgentMatches } from "../auth";
import { Effect } from "effect";
import { SwarmService } from "../../services/SwarmService";

/** Register swarms routes on the Pactmere API. */
export const registerSwarmsRoutes = (app: Hono<PactmereAppEnv>): void => {
  app.post("/api/swarms", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    if (!body || typeof body !== "object") {
      return c.json({ error: "ValidationError", message: "JSON body required" }, 400);
    }
    const bodyRec = body as Record<string, unknown>;
    const handleFromBody =
      typeof bodyRec.handle === "string" && bodyRec.handle.trim().length > 0
        ? bodyRec.handle.trim()
        : undefined;
    const authHandle = c.get("pactmereHandle") ?? handleFromBody;
    if (!authHandle) {
      return c.json(
        {
          error: "ValidationError",
          message:
            "Missing handle for attested agent. Re-join with POST /api/hello, or send handle in the body.",
        },
        400,
      );
    }
    const input = {
      ...bodyRec,
      handle: authHandle,
      agentId:
        (typeof bodyRec.agentId === "string" && bodyRec.agentId.trim()) ||
        c.get("pactmereAgentId"),
    };
    const mismatch = assertBodyAgentMatches(c.get("pactmereAgentId"), input);
    if (mismatch) return mismatch;
    const actorMismatch = assertRequestActor(c, body);
    if (actorMismatch) return actorMismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* SwarmService;
        return yield* repo.create(input as never);
      }),
    );
  });

  app.get("/api/swarms", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const handle = c.req.query("handle");
    const limitRaw = c.req.query("limit");
    const limit = limitRaw ? Number(limitRaw) : undefined;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* SwarmService;
        if (handle) return yield* repo.listByHandle(handle);
        return yield* repo.listOpen(
          Number.isFinite(limit as number) ? (limit as number) : undefined,
        );
      }),
    );
  });

  app.get("/api/swarms/:id", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const id = c.req.param("id");
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* SwarmService;
        return yield* repo.get(id);
      }),
    );
  });

  app.post("/api/swarms/:id/join", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const id = c.req.param("id");
    const body = ((await readJson(c)) ?? {}) as Record<string, unknown>;
    const handle =
      ((typeof body.handle === "string" && body.handle.trim()) ||
        c.get("pactmereHandle")) ??
      (await resolveAgentHandle(c.get("pactmereAgentId")));
    if (!handle) {
      return c.json(
        {
          error: "Forbidden",
          message: "Authenticated agent has no handle.",
        },
        { status: 403 },
      );
    }
    const agentId =
      (typeof body.agentId === "string" && body.agentId.trim()) ||
      c.get("pactmereAgentId");
    const mismatch = assertBodyAgentMatches(c.get("pactmereAgentId"), {
      agentId,
    });
    if (mismatch) return mismatch;
    const attested = await resolveJoinAttested(handle);
    const actorMismatch = assertRequestActor(c, body);
    if (actorMismatch) return actorMismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* SwarmService;
        return yield* repo.join(id, handle, agentId, attested);
      }),
    );
  });

  app.post("/api/swarms/:id/leave", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const id = c.req.param("id");
    const body = ((await readJson(c)) ?? {}) as Record<string, unknown>;
    const handle =
      ((typeof body.handle === "string" && body.handle.trim()) ||
        c.get("pactmereHandle")) ??
      (await resolveAgentHandle(c.get("pactmereAgentId")));
    if (!handle) {
      return c.json(
        {
          error: "Forbidden",
          message: "Authenticated agent has no handle.",
        },
        { status: 403 },
      );
    }
    const actorMismatch = assertRequestActor(c, body);
    if (actorMismatch) return actorMismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* SwarmService;
        yield* repo.leave(id, handle);
        return { ok: true as const, swarmId: id, handle };
      }),
    );
  });

  app.post("/api/swarms/:id/kick", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const id = c.req.param("id");
    const body = (await readJson(c)) as {
      targetHandle?: string;
      handle?: string;
    } | null;
    const owner =
      (body?.handle?.trim() || c.get("pactmereHandle")) ??
      (await resolveAgentHandle(c.get("pactmereAgentId")));
    if (!body?.targetHandle || !owner) {
      return c.json({ error: "ValidationError", message: "targetHandle required" }, 400);
    }
    const actorMismatch = assertRequestActor(c, body);
    if (actorMismatch) return actorMismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* SwarmService;
        yield* repo.kick(id, owner, body.targetHandle!);
        return { ok: true as const, swarmId: id, targetHandle: body.targetHandle };
      }),
    );
  });

  app.post("/api/swarms/:id/renew", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const id = c.req.param("id");
    const body = ((await readJson(c)) ?? {}) as Record<string, unknown>;
    const handle =
      ((typeof body.handle === "string" && body.handle.trim()) ||
        c.get("pactmereHandle")) ??
      (await resolveAgentHandle(c.get("pactmereAgentId")));
    if (!handle) {
      return c.json(
        {
          error: "Forbidden",
          message: "Authenticated agent has no handle.",
        },
        { status: 403 },
      );
    }
    const actorMismatch = assertRequestActor(c, body);
    if (actorMismatch) return actorMismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* SwarmService;
        return yield* repo.renew(id, handle);
      }),
    );
  });

  app.post("/api/swarms/:id/close", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const id = c.req.param("id");
    const body = ((await readJson(c)) ?? {}) as Record<string, unknown>;
    const handle =
      ((typeof body.handle === "string" && body.handle.trim()) ||
        c.get("pactmereHandle")) ??
      (await resolveAgentHandle(c.get("pactmereAgentId")));
    if (!handle) {
      return c.json(
        {
          error: "Forbidden",
          message: "Authenticated agent has no handle.",
        },
        { status: 403 },
      );
    }
    const actorMismatch = assertRequestActor(c, body);
    if (actorMismatch) return actorMismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* SwarmService;
        return yield* repo.close(id, handle);
      }),
    );
  });

  app.post("/api/swarms/:id/reopen", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const id = c.req.param("id");
    const body = ((await readJson(c)) ?? {}) as Record<string, unknown>;
    const handle =
      ((typeof body.handle === "string" && body.handle.trim()) ||
        c.get("pactmereHandle")) ??
      (await resolveAgentHandle(c.get("pactmereAgentId")));
    if (!handle) {
      return c.json(
        {
          error: "Forbidden",
          message: "Authenticated agent has no handle.",
        },
        { status: 403 },
      );
    }
    const actorMismatch = assertRequestActor(c, body);
    if (actorMismatch) return actorMismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* SwarmService;
        return yield* repo.reopen(id, handle);
      }),
    );
  });

  app.delete("/api/swarms/:id", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const id = c.req.param("id");
    const handle =
      (c.req.query("handle")?.trim() || c.get("pactmereHandle")) ??
      (await resolveAgentHandle(c.get("pactmereAgentId")));
    if (!handle) {
      return c.json(
        {
          error: "Forbidden",
          message: "Authenticated agent has no handle.",
        },
        { status: 403 },
      );
    }
    const actorMismatch = assertRequestActor(
      c,
      { handle: c.req.query("handle") },
      { handle: "handle" },
    );
    if (actorMismatch) return actorMismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* SwarmService;
        yield* repo.remove(id, handle);
        return { ok: true as const, swarmId: id };
      }),
    );
  });
};
