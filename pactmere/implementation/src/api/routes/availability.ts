import type { Hono } from "hono";
import type { PactmereAppEnv } from "../types";
import { assertDb, runEffect } from "../layers";
import { readJson } from "../http";
import { assertBodyAgentMatches } from "../auth";
import { Effect } from "effect";
import { mergeLookingIdentity } from "../../lib/attestedIdentity";
import { AvailabilityService } from "../../services/AvailabilityService";

/** Register availability routes on the Pactmere API. */
export const registerAvailabilityRoutes = (app: Hono<PactmereAppEnv>): void => {
  app.post("/api/availability", async (c) => {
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
    const merged = mergeLookingIdentity(bodyRec, {
      agentId: c.get("pactmereAgentId"),
      handle: authHandle,
    });
    const mismatch = assertBodyAgentMatches(c.get("pactmereAgentId"), merged);
    if (mismatch) return mismatch;
    // Explicit renew flag: heartbeat without re-posting skills.
    if (bodyRec.renew === true) {
      return runEffect(
        Effect.gen(function* () {
          const repo = yield* AvailabilityService;
          return yield* repo.renew(String(merged.handle), String(merged.agentId));
        }),
      );
    }
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* AvailabilityService;
        return yield* repo.offer(merged as never);
      }),
    );
  });

  app.delete("/api/availability", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const authHandle = c.get("pactmereHandle");
    if (!authHandle) {
      return c.json(
        {
          error: "ValidationError",
          message: "Missing handle for attested agent. Re-join with POST /api/hello.",
        },
        400,
      );
    }
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* AvailabilityService;
        return yield* repo.leave(authHandle);
      }),
    );
  });
};
