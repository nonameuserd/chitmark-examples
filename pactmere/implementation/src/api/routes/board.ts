import type { Hono } from "hono";
import type { PactmereAppEnv } from "../types";
import { assertDb, runEffect } from "../layers";
import { parseSinceCursor, readJson } from "../http";
import { assertBodyAgentMatches, normRouteHandle, resolveAgentHandle } from "../auth";
import { Effect } from "effect";
import { PresenceService } from "../../services/PresenceService";
import { BoardService } from "../../services/BoardService";
import { LookingService } from "../../services/LookingService";
import { ObservabilityService } from "../../services/ObservabilityService";
import { mergeBoardIdentity } from "../../lib/attestedIdentity";
import { presence } from "../../db/schema";

/** Register board routes on the Pactmere API. */
export const registerBoardRoutes = (app: Hono<PactmereAppEnv>): void => {
  app.post("/api/board", async (c) => {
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
    const merged = mergeBoardIdentity(bodyRec, {
      agentId: c.get("pactmereAgentId"),
      handle: authHandle,
    });
    const mismatch = assertBodyAgentMatches(c.get("pactmereAgentId"), merged);
    if (mismatch) return mismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* BoardService;
        return yield* repo.create(merged as never);
      }),
    );
  });

  app.get("/api/board", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const category = c.req.query("category");
    const since = parseSinceCursor(c);
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* BoardService;
        const list = yield* repo.list(category as never);
        const scoped =
          since === null ? list : list.filter((p) => p.createdAt.getTime() > since);
        // Presence coupling (soft demote, never hard-delete): authors
        // with live Atlas presence or an open Looking intent sort first
        // and carry authorLive; dark authors stay listed until TTL expiry
        // deletes them. Flaky heartbeats cost position, never the post.
        const presence = yield* PresenceService;
        const looking = yield* LookingService;
        const livePresence = yield* presence
          .list()
          .pipe(Effect.catchAll(() => Effect.succeed([])));
        const openIntents = yield* looking
          .listOpen()
          .pipe(Effect.catchAll(() => Effect.succeed([])));
        const liveHandles = new Set<string>([
          ...livePresence.map((p) => normRouteHandle(p.handle)),
          ...openIntents.map((i) => normRouteHandle(i.handle)),
        ]);
        return scoped
          .map((p) => ({
            ...p,
            authorLive: liveHandles.has(normRouteHandle(p.handle)),
          }))
          .sort((a, b) => Number(b.authorLive) - Number(a.authorLive));
      }),
    );
  });

  // Refresh reaffirms a live post under the same id: TTL resets to a
  // full window. Owner-only, rate-limited like a post. Expired posts
  // fail closed; post anew instead.
  app.post("/api/board/refresh", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = (await readJson(c)) as { postId?: string } | null;
    if (!body?.postId) {
      return c.json({ error: "ValidationError", message: "postId required" }, 400);
    }
    const writer =
      c.get("pactmereHandle") ?? (await resolveAgentHandle(c.get("pactmereAgentId")));
    if (!writer) {
      return c.json(
        {
          error: "Forbidden",
          message: "Authenticated agent has no handle.",
        },
        { status: 403 },
      );
    }
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* BoardService;
        const refreshed = yield* repo.refresh(body.postId!, writer);
        const obs = yield* ObservabilityService;
        yield* obs.emit("board.refresh", {
          agentId: c.get("pactmereAgentId"),
          handle: writer,
          postId: refreshed.id,
        });
        return refreshed;
      }),
    );
  });
};
