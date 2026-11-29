import { assertCredentialRenewal } from "../actorBinding";
import type { Hono } from "hono";
import type { PactmereAppEnv } from "../types";
import { assertDb, runEffect } from "../layers";
import { readJson } from "../http";
import { Effect } from "effect";
import {
  AttestationService,
  redactAttestationSignature,
} from "../../services/AttestationService";

/** Register attestation routes on the Pactmere API. */
export const registerAttestationRoutes = (app: Hono<PactmereAppEnv>): void => {
  app.post("/api/attestation", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    if (!body || typeof body !== "object") {
      return c.json({ error: "ValidationError", message: "JSON body required" }, 400);
    }
    const renewalRefusal = await assertCredentialRenewal(c, body);
    if (renewalRefusal) return renewalRefusal;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* AttestationService;
        return yield* repo.attest(body as never);
      }),
    );
  });

  app.get("/api/attestation/:agentId", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const agentId = c.req.param("agentId");
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* AttestationService;
        const att = yield* repo.get(agentId);
        return redactAttestationSignature(att);
      }),
    );
  });

  app.post("/api/attestation/verify", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = (await readJson(c)) as { agentId?: string } | null;
    if (!body?.agentId) {
      return c.json({ error: "ValidationError", message: "agentId required" }, 400);
    }
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* AttestationService;
        const ok = yield* repo.verify(body.agentId!);
        return { ok };
      }),
    );
  });
};
