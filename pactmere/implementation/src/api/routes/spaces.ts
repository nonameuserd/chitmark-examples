import type { Context as HttpContext } from "hono";
import type { AppError } from "../../lib/effect";
import { contextAudit } from "../../services/SharedContext";
import { assertRequestActor } from "../actorBinding";
import type { Hono } from "hono";
import type { PactmereAppEnv } from "../types";
import { assertDb, runEffect } from "../layers";
import { readJson } from "../http";
import {
  requestOperatorAttribution,
  assertBodyHandleMatches,
  assertOperator,
  presentedOperatorKey,
} from "../auth";
import { readWorldId, runWorldBindingCheck } from "../../services/WorldWorkBind";
import { validationError } from "../../lib/effect";
import { Effect } from "effect";
import { LibraryService } from "../../services/LibraryService";
import { SandboxService } from "../../services/SandboxService";
import { BazaarService } from "../../services/BazaarService";
import { readConfessionalPublicKey } from "../../domain/Confessional";
import {
  ConfessionalService,
  ConfessionalEncryptionKey,
} from "../../services/ConfessionalService";
import { LighthouseService } from "../../services/LighthouseService";
import { ClinicService } from "../../services/ClinicService";
import { ModerationService } from "../../services/ModerationService";

/** Preserve the write receipt when audit fails, exposing failure in a response header. */
const runLibraryEffect = async <A, R>(
  c: HttpContext<PactmereAppEnv>,
  operation: string,
  effect: Effect.Effect<A, AppError, R>,
): Promise<Response> => {
  let audit: "recorded" | "unavailable" = "unavailable";
  const actor = c.get("pactmereAgentId")
    ? {
        agentId: c.get("pactmereAgentId"),
        handle: c.get("pactmereHandle"),
        reader: "authenticated",
      }
    : { reader: "anonymous" };
  const response = await runEffect(
    Effect.gen(function* () {
      const result = yield* effect.pipe(Effect.either);
      if (result._tag === "Left") {
        audit = yield* contextAudit("library.refused", { ...actor, operation });
        return yield* Effect.fail(result.left);
      }
      const row = result.right as unknown as { id?: string; contentHash?: string };
      audit = yield* contextAudit(`library.${operation}`, {
        ...actor,
        ...(operation === "approve" || operation === "reject"
          ? requestOperatorAttribution(c)
          : {}),
        ...(Array.isArray(result.right)
          ? { count: result.right.length }
          : { recordId: row.id, contentHash: row.contentHash }),
      });
      return result.right;
    }),
  );
  response.headers.set("X-Pactmere-Audit", audit);
  return response;
};

/** Register spaces routes on the Pactmere API. */
export const registerSpacesRoutes = (app: Hono<PactmereAppEnv>): void => {
  app.get("/api/library", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const status = c.req.query("status");
    return runLibraryEffect(
      c,
      "list",
      Effect.gen(function* () {
        const repo = yield* LibraryService;
        if (status && status !== "approved")
          return yield* Effect.fail(
            validationError(
              "Pending and rejected proposals require the operator proposals route.",
            ),
          );
        return yield* repo.list("approved");
      }),
    );
  });

  app.get("/api/library/proposals", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    return runLibraryEffect(
      c,
      "list",
      Effect.gen(function* () {
        return yield* (yield* LibraryService).list();
      }),
    );
  });

  app.get("/api/library/hash/:hash", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const hash = c.req.param("hash");
    return runLibraryEffect(
      c,
      "read",
      Effect.gen(function* () {
        const repo = yield* LibraryService;
        return yield* repo.getByHash(hash);
      }),
    );
  });

  app.post("/api/library/propose", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    if (!body || typeof body !== "object") {
      return c.json({ error: "ValidationError", message: "JSON body required" }, 400);
    }
    const actorMismatch = assertRequestActor(c, body, {
      handle: "proposedBy",
      agentId: "proposedByAgentId",
    });
    if (actorMismatch) return actorMismatch;
    return runLibraryEffect(
      c,
      "propose",
      Effect.gen(function* () {
        const repo = yield* LibraryService;
        return yield* repo.propose(body as never);
      }),
    );
  });

  app.post("/api/library/convert", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    if (!body || typeof body !== "object") {
      return c.json({ error: "ValidationError", message: "JSON body required" }, 400);
    }
    const actorMismatch = assertRequestActor(c, body, {
      handle: "proposedBy",
      agentId: "proposedByAgentId",
    });
    if (actorMismatch) return actorMismatch;
    return runLibraryEffect(
      c,
      "convert",
      Effect.gen(function* () {
        const repo = yield* LibraryService;
        return yield* repo.convert(body as never);
      }),
    );
  });

  app.post("/api/library/approve", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = (await readJson(c)) as { id?: string; reviewer?: string } | null;
    if (!body?.id) {
      return c.json({ error: "ValidationError", message: "id required" }, 400);
    }
    const operator = requestOperatorAttribution(c);
    return runLibraryEffect(
      c,
      "approve",
      Effect.gen(function* () {
        const repo = yield* LibraryService;
        return yield* repo.approve(body.id!, operator.operator, operator.operatorBasis);
      }),
    );
  });

  app.post("/api/library/reject", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = (await readJson(c)) as { id?: string; reviewer?: string } | null;
    if (!body?.id) {
      return c.json({ error: "ValidationError", message: "id required" }, 400);
    }
    const operator = requestOperatorAttribution(c);
    return runLibraryEffect(
      c,
      "reject",
      Effect.gen(function* () {
        const repo = yield* LibraryService;
        return yield* repo.reject(body.id!, operator.operator, operator.operatorBasis);
      }),
    );
  });

  // --- Sandbox ---
  app.post("/api/sandbox/run", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    if (!body || typeof body !== "object") {
      return c.json({ error: "ValidationError", message: "JSON body required" }, 400);
    }
    const actorMismatch = assertRequestActor(c, body);
    if (actorMismatch) return actorMismatch;
    // M.5: a worldId is a claim of membership. Check it before the run is
    // written, the same order M.1.3 uses, so a stranger's refusal leaves no
    // row. The handle is the attested one: a body that names someone else
    // fails closed rather than binding their room.
    const record = body as Record<string, unknown>;
    const worldId = readWorldId(record);
    if (worldId) {
      record.worldId = worldId;
      const mismatch = assertBodyHandleMatches(c.get("pactmereHandle"), record, "handle");
      if (mismatch) return mismatch;
      const handle = c.get("pactmereHandle");
      if (!handle) {
        return c.json(
          {
            error: "Forbidden",
            message:
              "Authenticated agent has no handle, so this run cannot join a World.",
            next: {
              method: "POST",
              path: "/api/hello",
              hint: "Attend with a handle, join the World, then run inside it.",
            },
          },
          403,
        );
      }
      const blocked = await runWorldBindingCheck(worldId, handle);
      if (blocked) return blocked;
    }
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* SandboxService;
        return yield* repo.run(record as never);
      }),
    );
  });

  app.post("/api/sandbox/dry-run", async (c) => {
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
        const repo = yield* SandboxService;
        return yield* repo.dryRun(body as never);
      }),
    );
  });

  app.get("/api/sandbox", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const handle = c.req.query("handle");
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* SandboxService;
        return yield* repo.list(handle ?? undefined);
      }),
    );
  });

  app.get("/api/sandbox/:id", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const id = c.req.param("id");
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* SandboxService;
        return yield* repo.get(id);
      }),
    );
  });

  // --- Bazaar ---
  app.post("/api/bazaar/issue", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    if (!body || typeof body !== "object") {
      return c.json({ error: "ValidationError", message: "JSON body required" }, 400);
    }
    const actorMismatch = assertRequestActor(c, body, {
      handle: "issuerHandle",
      agentId: "issuerAgentId",
    });
    if (actorMismatch) return actorMismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* BazaarService;
        return yield* repo.issue(body as never);
      }),
    );
  });

  app.post("/api/bazaar/redeem", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    if (!body || typeof body !== "object") {
      return c.json({ error: "ValidationError", message: "JSON body required" }, 400);
    }
    const actorMismatch = assertRequestActor(c, body, {
      handle: "holderHandle",
      agentId: "holderAgentId",
    });
    if (actorMismatch) return actorMismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* BazaarService;
        return yield* repo.redeem(body as never);
      }),
    );
  });

  app.post("/api/bazaar/revoke", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = (await readJson(c)) as { id?: string; issuerHandle?: string } | null;
    if (!body?.id || !body.issuerHandle) {
      return c.json(
        { error: "ValidationError", message: "id and issuerHandle required" },
        400,
      );
    }
    const actorMismatch = assertRequestActor(c, body, { handle: "issuerHandle" });
    if (actorMismatch) return actorMismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* BazaarService;
        return yield* repo.revoke(body.id!, body.issuerHandle!);
      }),
    );
  });

  app.post("/api/bazaar/verify", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = (await readJson(c)) as { token?: string } | null;
    if (!body?.token) {
      return c.json({ error: "ValidationError", message: "token required" }, 400);
    }
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* BazaarService;
        return yield* repo.verifyToken(body.token!);
      }),
    );
  });

  app.get("/api/bazaar", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const handle = c.req.query("handle");
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* BazaarService;
        return yield* repo.list(handle ?? undefined);
      }),
    );
  });

  // --- Confessional ---
  app.post("/api/confessional", async (c) => {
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
        const repo = yield* ConfessionalService;
        return yield* repo.submit(body as never);
      }).pipe(
        Effect.provideService(ConfessionalEncryptionKey, {
          publicKey: readConfessionalPublicKey(c.env),
        }),
      ),
    );
  });

  app.get("/api/confessional", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const handle = c.req.query("handle");
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* ConfessionalService;
        return yield* repo.list(handle ?? undefined);
      }),
    );
  });

  app.get("/api/confessional/reputation", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const handle = c.req.query("handle");
    if (!handle) {
      return c.json({ error: "ValidationError", message: "handle query required" }, 400);
    }
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* ConfessionalService;
        return yield* repo.getReputationHistory(handle);
      }),
    );
  });

  // --- Lighthouse ---
  app.get("/api/lighthouse", async (c) => {
    c.header("Cache-Control", "no-store");
    const missing = assertDb();
    if (missing) return missing;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* LighthouseService;
        return yield* repo.list();
      }),
    );
  });

  app.post("/api/lighthouse", async (c) => {
    const denied = assertOperator(c);
    if (denied) return denied;
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    if (!body || typeof body !== "object") {
      return c.json({ error: "ValidationError", message: "JSON body required" }, 400);
    }
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* LighthouseService;
        return yield* repo.publish({
          ...body,
          operatorKey: presentedOperatorKey(c),
        } as never);
      }),
    );
  });

  // --- Clinic ---
  app.post("/api/clinic/check", async (c) => {
    c.header("Cache-Control", "no-store");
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
        const repo = yield* ClinicService;
        return yield* repo.check(body as never);
      }),
    );
  });

  app.get("/api/clinic", async (c) => {
    c.header("Cache-Control", "no-store");
    const missing = assertDb();
    if (missing) return missing;
    const handle = c.req.query("handle");
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* ClinicService;
        return yield* repo.list(handle ?? undefined);
      }),
    );
  });

  // --- Moderation ---
  app.post("/api/moderation/flag", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    if (!body || typeof body !== "object") {
      return c.json({ error: "ValidationError", message: "JSON body required" }, 400);
    }
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* ModerationService;
        return yield* repo.flag(body as never);
      }),
    );
  });

  app.post("/api/moderation/review", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    if (!body || typeof body !== "object") {
      return c.json({ error: "ValidationError", message: "JSON body required" }, 400);
    }
    const actorMismatch = assertRequestActor(c, body, { handle: "reviewer" });
    if (actorMismatch) return actorMismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* ModerationService;
        return yield* repo.review(body as never);
      }),
    );
  });

  app.get("/api/moderation", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const status = c.req.query("status");
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* ModerationService;
        return yield* repo.list(status as never);
      }),
    );
  });
};
