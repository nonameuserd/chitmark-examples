import type { Hono } from "hono";
import type { PactmereAppEnv } from "../types";
import { assertDb, runEffect } from "../layers";
import { readJson } from "../http";
import { assertRequestActor } from "../actorBinding";
import { sharedContext } from "../../services/SharedContext";

export const registerContextRoutes = (app: Hono<PactmereAppEnv>): void => {
  app.post("/api/context", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    const mismatch = assertRequestActor(c, body);
    if (mismatch) return mismatch;
    const agentId = c.get("pactmereAgentId");
    const handle = c.get("pactmereHandle");
    if (!agentId || !handle)
      return c.json(
        {
          error: "Unauthorized",
          message: "Authenticated context identity required",
          next: {
            method: "POST",
            path: "/api/hello",
            hint: "Join with your own identity.",
          },
        },
        401,
      );
    const response = await runEffect(sharedContext({ agentId, handle }, body));
    response.headers.set("Cache-Control", "no-store");
    return response;
  });
};
