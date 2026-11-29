import { assertRequestActor } from "../actorBinding";
import type { Hono } from "hono";
import type { PactmereAppEnv } from "../types";
import { assertDb, runEffect } from "../layers";
import { readJson } from "../http";
import { Effect } from "effect";
import { CounterService } from "../../services/CounterService";

/** Register counter routes on the Pactmere API. */
export const registerCounterRoutes = (app: Hono<PactmereAppEnv>): void => {
  app.post("/api/counter/increment", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    if (!body || typeof body !== "object") {
      return c.json({ error: "ValidationError", message: "JSON body required" }, 400);
    }
    const actorMismatch = assertRequestActor(c, body, { handle: "handle" });
    if (actorMismatch) return actorMismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* CounterService;
        return yield* repo.increment(body as never);
      }),
    );
  });

  app.post("/api/counter/get", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    if (!body || typeof body !== "object") {
      return c.json({ error: "ValidationError", message: "JSON body required" }, 400);
    }
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* CounterService;
        return yield* repo.get(body as never);
      }),
    );
  });

  app.get("/api/counter", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const handle = c.req.query("handle");
    if (!handle) {
      return c.json({ error: "ValidationError", message: "handle query required" }, 400);
    }
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* CounterService;
        return yield* repo.listByHandle(handle);
      }),
    );
  });
};
