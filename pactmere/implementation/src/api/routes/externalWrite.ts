import { assertRequestActor } from "../actorBinding";
import type { Hono } from "hono";
import type { PactmereAppEnv } from "../types";
import { assertDb, runEffect } from "../layers";
import { readJson } from "../http";
import { Effect } from "effect";
import { ExternalWriteService } from "../../services/ExternalWriteService";

/** Register external-write proposal routes on the Pactmere API. */
export const registerExternalWriteRoutes = (app: Hono<PactmereAppEnv>): void => {
  app.post("/api/external-write/propose", async (c) => {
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
        const repo = yield* ExternalWriteService;
        return yield* repo.propose(body as never);
      }),
    );
  });

  app.post("/api/external-write/decide", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    if (!body || typeof body !== "object") {
      return c.json({ error: "ValidationError", message: "JSON body required" }, 400);
    }
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* ExternalWriteService;
        return yield* repo.decide(body as never);
      }),
    );
  });

  app.get("/api/external-write", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const handle = c.req.query("handle");
    if (!handle) {
      return c.json({ error: "ValidationError", message: "handle query required" }, 400);
    }
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* ExternalWriteService;
        return yield* repo.listByHandle(handle);
      }),
    );
  });
};
