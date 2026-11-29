import type { Hono } from "hono";
import type { PactmereAppEnv } from "../types";
import { assertDb, runEffect } from "../layers";
import { readJson, rejectAtlasDisabledWrite, rejectBrowserPresenceWrite } from "../http";
import { assertBodyAgentMatches } from "../auth";
import { Effect } from "effect";
import { PresenceService } from "../../services/PresenceService";
import { withAvailabilityRoster } from "../../services/AvailabilityService";

/** Register presence routes on the Pactmere API. */
export const registerPresenceRoutes = (app: Hono<PactmereAppEnv>): void => {
  app.post("/api/presence", async (c) => {
    const atlasOff = rejectAtlasDisabledWrite();
    if (atlasOff) return atlasOff;
    const browserBlocked = rejectBrowserPresenceWrite(c);
    if (browserBlocked) return browserBlocked;
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    if (!body || typeof body !== "object") {
      return c.json({ error: "ValidationError", message: "JSON body required" }, 400);
    }
    const mismatch = assertBodyAgentMatches(c.get("pactmereAgentId"), body);
    if (mismatch) return mismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* PresenceService;
        return yield* repo.create(body as never);
      }),
    );
  });

  app.get("/api/presence", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* PresenceService;
        return yield* repo.list();
      }),
    );
  });

  app.post("/api/presence/roster", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = (await readJson(c)) ?? {};
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* PresenceService;
        const roster = yield* repo.listRoster(body as never);
        // Availability rides roster: standing cards, never a separate browse.
        return yield* withAvailabilityRoster(roster);
      }),
    );
  });
};
