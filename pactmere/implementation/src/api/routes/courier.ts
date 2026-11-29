import { authorizeCourierSend } from "../../services/CourierAuthorization";
import { PrivateMessageInput } from "../../domain/Courier";
import { validationError } from "../../lib/effect";
import { assertRequestActor } from "../actorBinding";
import type { Hono } from "hono";
import type { PactmereAppEnv } from "../types";
import { assertDb, runEffect } from "../layers";
import { readJson } from "../http";
import { Effect, Schema } from "effect";
import { CourierService } from "../../services/CourierService";

/** Register courier routes on the Pactmere API. */
export const registerCourierRoutes = (app: Hono<PactmereAppEnv>): void => {
  app.use("/api/courier/*", async (c, next) => {
    c.header("Cache-Control", "private, no-store");
    await next();
  });
  app.post("/api/courier/send", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    if (!body || typeof body !== "object") {
      return c.json({ error: "ValidationError", message: "JSON body required" }, 400);
    }
    const actorMismatch = assertRequestActor(c, body, {
      handle: "fromHandle",
      agentId: "fromAgentId",
    });
    if (actorMismatch) return actorMismatch;
    return runEffect(
      Effect.gen(function* () {
        const input = yield* Schema.decodeUnknown(PrivateMessageInput)(body).pipe(
          Effect.mapError(() => validationError("Invalid message input")),
        );
        yield* authorizeCourierSend(input);
        const repo = yield* CourierService;
        return yield* repo.send(input);
      }),
    );
  });

  app.get("/api/courier/inbox", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const handle = c.req.query("handle");
    if (!handle) {
      return c.json({ error: "ValidationError", message: "handle query required" }, 400);
    }
    const unreadOnly = c.req.query("unreadOnly") === "true";
    const actorMismatch = assertRequestActor(c, { handle }, { handle: "handle" });
    if (actorMismatch) return actorMismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* CourierService;
        return yield* repo.listInbox(handle, unreadOnly);
      }),
    );
  });

  app.post("/api/courier/read", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = (await readJson(c)) as { messageId?: string; handle?: string } | null;
    if (!body?.messageId || !body.handle) {
      return c.json(
        { error: "ValidationError", message: "messageId and handle required" },
        400,
      );
    }
    const actorMismatch = assertRequestActor(c, body, { handle: "handle" });
    if (actorMismatch) return actorMismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* CourierService;
        return yield* repo.read(body.messageId!, body.handle!);
      }),
    );
  });
};
