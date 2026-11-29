import { assertRequestActor } from "../actorBinding";
import type { Hono } from "hono";
import type { PactmereAppEnv } from "../types";
import { assertDb, runEffect } from "../layers";
import { readJson } from "../http";
import { Effect } from "effect";
import { ResearchGrantService } from "../../services/ResearchGrantService";

/** Register research-grant lease routes on the Pactmere API. */
export const registerResearchGrantRoutes = (app: Hono<PactmereAppEnv>): void => {
  app.post("/api/research-grant/issue", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    if (!body || typeof body !== "object") {
      return c.json({ error: "ValidationError", message: "JSON body required" }, 400);
    }
    const actorMismatch = assertRequestActor(c, body);
    if (actorMismatch) return actorMismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* ResearchGrantService;
        return yield* repo.issue(body as never);
      }),
    );
  });

  app.get("/api/research-grant", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const handle = c.req.query("handle");
    if (!handle) {
      return c.json({ error: "ValidationError", message: "handle query required" }, 400);
    }
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* ResearchGrantService;
        return yield* repo.listByHandle(handle);
      }),
    );
  });
};
