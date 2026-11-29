import type { Hono, Context } from "hono";
import type { PactmereAppEnv } from "../types";
import { assertDb, runEffect } from "../layers";
import { readJson } from "../http";
import { Effect } from "effect";
import { CandidateRegistryService } from "../../services/CandidateRegistryService";

/**
 * Register invention-candidate registry routes on the Pactmere API.
 * Mutations stay attested through the default middleware (or carry
 * the operator key in the body where the service demands an owner
 * or operator decision). Reads stay scoped: by id, by status, or
 * by owner handle.
 */
export const registerCandidateRoutes = (app: Hono<PactmereAppEnv>): void => {
  const needJson = async (c: Context) => {
    const body = await readJson(c);
    if (!body || typeof body !== "object") {
      return {
        error: c.json(
          { error: "ValidationError", message: "JSON body required" },
          400,
        ) as Response,
        body: null,
      };
    }
    return { error: null, body: body as Record<string, unknown> };
  };

  app.post("/api/candidates/register", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const { error, body } = await needJson(c);
    if (error) return error;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* CandidateRegistryService;
        return yield* repo.register(body as never);
      }),
    );
  });

  app.post("/api/candidates/:id/repro", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const { error, body } = await needJson(c);
    if (error) return error;
    const id = c.req.param("id");
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* CandidateRegistryService;
        return yield* repo.recordRepro({ ...(body as object), id } as never);
      }),
    );
  });

  app.post("/api/candidates/:id/serve", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const { error, body } = await needJson(c);
    if (error) return error;
    const id = c.req.param("id");
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* CandidateRegistryService;
        return yield* repo.serve({ ...(body as object), id } as never);
      }),
    );
  });

  app.post("/api/candidates/:id/promote", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const { error, body } = await needJson(c);
    if (error) return error;
    const id = c.req.param("id");
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* CandidateRegistryService;
        return yield* repo.promote({ ...(body as object), id } as never);
      }),
    );
  });

  app.post("/api/candidates/:id/disable", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const { error, body } = await needJson(c);
    if (error) return error;
    const id = c.req.param("id");
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* CandidateRegistryService;
        return yield* repo.disable({ ...(body as object), id } as never);
      }),
    );
  });

  app.post("/api/candidates/:id/revoke-promotion", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const { error, body } = await needJson(c);
    if (error) return error;
    const id = c.req.param("id");
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* CandidateRegistryService;
        return yield* repo.revokePromotion({ ...(body as object), id } as never);
      }),
    );
  });

  app.post("/api/candidates/labels/:labelId/revoke", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const { error, body } = await needJson(c);
    if (error) return error;
    const labelId = c.req.param("labelId");
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* CandidateRegistryService;
        return yield* repo.revokeLabel({ ...(body as object), labelId } as never);
      }),
    );
  });

  app.get("/api/candidates/labels/:labelId/verify", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const labelId = c.req.param("labelId");
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* CandidateRegistryService;
        return yield* repo.verifyLabel(labelId);
      }),
    );
  });

  app.get("/api/candidates/:id", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const id = c.req.param("id");
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* CandidateRegistryService;
        return yield* repo.get(id);
      }),
    );
  });

  app.get("/api/candidates", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const status = c.req.query("status");
    const owner = c.req.query("owner");
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* CandidateRegistryService;
        if (owner) return yield* repo.listByOwner(owner);
        return yield* repo.listByStatus(
          status as
            "candidate" | "available" | "limited" | "disabled" | "promoted" | undefined,
        );
      }),
    );
  });
};
