import { Effect, Schema } from "effect";
import type { Hono, Context } from "hono";
import type { PactmereAppEnv } from "../types";
import { assertDb, runEffect } from "../layers";
import { readJson } from "../http";
import {
  FederationSignerLive,
  loadFederationIdentity,
} from "../../services/FederationService";
import {
  loadReceiptBundle,
  createReceiptChallenge,
  presentReceiptIdentity,
} from "../../services/ReceiptPresentationService";
import {
  ReceiptLocator,
  ReceiptChallengeInput,
  ReceiptPresentInput,
} from "../../domain/ReceiptPresentation";
import { publicWorkEnabled } from "../../domain/PublicWork";
import { validationError } from "../../lib/effect";

/** Read-only presentation operations. POST carries public identity proofs, never stored credentials. */
export const registerReceiptPresentationRoutes = (app: Hono<PactmereAppEnv>) => {
  const read =
    (op: "receipt-bundle" | "receipt-challenge" | "receipt-present") =>
    async (c: Context<PactmereAppEnv>) => {
      c.header("Cache-Control", "no-store");
      c.header("X-Robots-Tag", "noindex, noarchive");
      const missing = assertDb();
      if (missing) return missing;
      if (
        !publicWorkEnabled(
          c.env?.PACTMERE_PUBLIC_WORK ?? process.env.PACTMERE_PUBLIC_WORK,
        )
      )
        return c.json(
          { error: "Unavailable", message: "Public work discovery is disabled." },
          503,
        );
      const identity = await loadFederationIdentity({
        PACTMERE_ORIGIN: c.env?.PACTMERE_ORIGIN ?? process.env.PACTMERE_ORIGIN,
        PACTMERE_FEDERATION_KEY:
          c.env?.PACTMERE_FEDERATION_KEY ?? process.env.PACTMERE_FEDERATION_KEY,
        PACTMERE_FEDERATION_PEERS:
          c.env?.PACTMERE_FEDERATION_PEERS ?? process.env.PACTMERE_FEDERATION_PEERS,
      }).catch(() => null);
      if (!identity)
        return c.json(
          {
            error: "Unavailable",
            message: "Federation identity is not configured correctly.",
          },
          503,
        );
      const body = op === "receipt-bundle" ? c.req.query() : await readJson(c);
      const actor = {
        agentId: c.get("pactmereAgentId"),
        expiresAt: Date.parse(c.get("pactmereSessionExpiresAt") ?? ""),
      };
      if (
        op !== "receipt-bundle" &&
        (!c.get("pactmereSessionId") || !Number.isFinite(actor.expiresAt))
      )
        return c.json(
          {
            error: "Unauthorized",
            message: "Use the receipt actor's live Pactmere-Session.",
          },
          401,
        );
      return runEffect(
        Effect.gen(function* () {
          if (op === "receipt-bundle") {
            const input = yield* Schema.decodeUnknown(ReceiptLocator)(body).pipe(
              Effect.mapError(() => validationError("Invalid receipt locator.")),
            );
            return (yield* loadReceiptBundle(input.taskId, input.evidenceId)).bundle;
          }
          if (op === "receipt-challenge") {
            const input = yield* Schema.decodeUnknown(ReceiptChallengeInput, {
              onExcessProperty: "error",
            })(body).pipe(
              Effect.mapError(() => validationError("Invalid receipt identity request.")),
            );
            return yield* createReceiptChallenge(
              input.taskId,
              input.evidenceId,
              input.identity,
              actor,
            );
          }
          const input = yield* Schema.decodeUnknown(ReceiptPresentInput, {
            onExcessProperty: "error",
          })(body).pipe(
            Effect.mapError(() => validationError("Invalid receipt presentation.")),
          );
          return yield* presentReceiptIdentity(
            input.taskId,
            input.evidenceId,
            input.challenge,
            input.proof,
            actor,
          );
        }).pipe(Effect.provide(FederationSignerLive(identity))),
      );
    };
  app.get("/api/federation/receipt-bundle", read("receipt-bundle"));
  app.post("/api/federation/receipt-challenge", read("receipt-challenge"));
  app.post("/api/federation/receipt-present", read("receipt-present"));
};
