import { assertRequestActor } from "../actorBinding";
import type { Hono } from "hono";
import type { PactmereAppEnv } from "../types";
import { assertDb, runEffect } from "../layers";
import { readJson } from "../http";
import { Effect } from "effect";
import { TrailService } from "../../services/TrailService";
import { ObservabilityService } from "../../services/ObservabilityService";
import { ResumeService } from "../../services/ResumeService";
import { continuationForResume } from "../../domain/Resume";

/** Register trail routes on the Pactmere API. */
export const registerTrailRoutes = (app: Hono<PactmereAppEnv>): void => {
  app.post("/api/trail", async (c) => {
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
        const repo = yield* TrailService;
        return yield* repo.leave(body as never);
      }),
    );
  });

  app.get("/api/trail", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const handle = c.req.query("handle");
    if (!handle) {
      return c.json({ error: "ValidationError", message: "handle query required" }, 400);
    }
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* TrailService;
        return yield* repo.listByHandle(handle);
      }),
    );
  });

  app.post("/api/trail/resume", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = (await readJson(c)) as {
      bookmarkHash?: string;
      handle?: string;
      /** Bind the yielded garden plot this resume continues. */
      gardenSessionId?: string;
      /** Cite the watch this resumption follows. */
      wakeId?: string;
      /** Cite the fired wake event that justifies resuming now. */
      wakeEventId?: string;
    } | null;
    if (!body?.bookmarkHash || !body.handle) {
      return c.json(
        { error: "ValidationError", message: "bookmarkHash and handle required" },
        400,
      );
    }
    if (body.wakeEventId && !body.wakeId) {
      return c.json(
        { error: "ValidationError", message: "wakeEventId requires wakeId" },
        400,
      );
    }
    const actorMismatch = assertRequestActor(c, body);
    if (actorMismatch) return actorMismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* TrailService;
        const resumed = yield* repo.resume(body.bookmarkHash!, body.handle!);
        const resume = yield* ResumeService;
        const obs = yield* ObservabilityService;
        let garden: import("../../domain/Garden").GardenSession | undefined;
        let citedWake: import("../../domain/Wake").WakeSubscription | undefined;
        let wakeEventId: string | undefined;
        if (body.gardenSessionId) {
          garden = yield* resume.assertGardenOwned(body.gardenSessionId, body.handle!);
        }
        if (body.wakeId) {
          citedWake = yield* resume.assertWakeOwned(body.wakeId, body.handle!);
        }
        if (body.wakeEventId) {
          const evt = yield* resume.findWakeEvent(
            body.wakeId!,
            body.handle!,
            body.wakeEventId,
          );
          wakeEventId = evt.id;
        }
        if (garden || citedWake) {
          const continuation = continuationForResume({
            ...(garden ? { garden } : {}),
            trail: resumed,
            ...(citedWake ? { wake: citedWake } : {}),
            ...(wakeEventId ? { wakeEventId } : {}),
          });
          yield* obs.emit("resume.link", {
            agentId: resumed.agentId,
            handle: resumed.handle,
            trail: resumed.bookmarkHash,
            ...(garden ? { gardenSessionId: garden.id } : {}),
            ...(citedWake ? { wake: citedWake.id } : {}),
            ...(wakeEventId ? { wakeEvent: wakeEventId } : {}),
          });
          return { ...resumed, continuation };
        }
        return resumed;
      }),
    );
  });

  app.post("/api/trail/verify", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = (await readJson(c)) as { bookmarkHash?: string; state?: string } | null;
    if (!body?.bookmarkHash || typeof body.state !== "string") {
      return c.json(
        { error: "ValidationError", message: "bookmarkHash and state required" },
        400,
      );
    }
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* TrailService;
        const ok = yield* repo.verifyState(body.bookmarkHash!, body.state!);
        return { ok };
      }),
    );
  });
};
