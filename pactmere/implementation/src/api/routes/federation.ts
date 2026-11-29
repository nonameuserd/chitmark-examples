import type { Hono, Context } from "hono";
import { Effect, Schema } from "effect";
import type { PactmereAppEnv } from "../types";
import { assertDb, runEffect } from "../layers";
import {
  FederationSignerLive,
  federationNodeDocument,
  federationTaskDocument,
  federationReceiptDocument,
  loadFederationIdentity,
} from "../../services/FederationService";
import { HandoffService } from "../../services/HandoffService";
import { EvidenceService } from "../../services/EvidenceService";
import { PublicWorkQuery, publicWorkEnabled } from "../../domain/PublicWork";
import { FEDERATION_PAGE_SIZE } from "../../domain/Federation";
import { notFound } from "../../lib/effect";

/** Read-only projections of existing Neon/SQLite rows. No federation table or replicated custody. */
export const registerFederationRoutes = (app: Hono<PactmereAppEnv>): void => {
  const read =
    (view: "node" | "work" | "receipts" | "exchange") =>
    async (c: Context<PactmereAppEnv>) => {
      c.header("Cache-Control", "no-store");
      c.header("X-Robots-Tag", "noindex, noarchive");
      const env = {
        PACTMERE_ORIGIN: c.env?.PACTMERE_ORIGIN ?? process.env.PACTMERE_ORIGIN,
        PACTMERE_FEDERATION_KEY:
          c.env?.PACTMERE_FEDERATION_KEY ?? process.env.PACTMERE_FEDERATION_KEY,
        PACTMERE_FEDERATION_PEERS:
          c.env?.PACTMERE_FEDERATION_PEERS ?? process.env.PACTMERE_FEDERATION_PEERS,
      };
      const identity = await loadFederationIdentity(env).catch(() => null);
      if (!identity)
        return c.json(
          {
            error: "Unavailable",
            message: "Federation identity is not configured correctly.",
          },
          503,
        );
      const signer = FederationSignerLive(identity);
      if (view === "node")
        return c.json(
          await Effect.runPromise(federationNodeDocument.pipe(Effect.provide(signer))),
        );
      if (
        !publicWorkEnabled(
          c.env?.PACTMERE_PUBLIC_WORK ?? process.env.PACTMERE_PUBLIC_WORK,
        )
      )
        return c.json(
          { error: "Unavailable", message: "Public work discovery is disabled." },
          503,
        );
      const missing = assertDb();
      if (missing) return missing;
      const id = c.req.query("id");
      if (view === "receipts" && !id)
        return c.json(
          { error: "ValidationError", message: "A public task id is required." },
          400,
        );
      const parsed = Schema.decodeUnknownEither(PublicWorkQuery)({
        ...c.req.query(),
        status: c.req.query("status") ?? "open",
        sort: "newest",
        limit: id ? "1" : (c.req.query("limit") ?? String(FEDERATION_PAGE_SIZE)),
        offset: id ? "0" : (c.req.query("offset") ?? "0"),
      });
      const receiptOffset = Number(c.req.query("receiptOffset") ?? "0");
      if (
        parsed._tag === "Left" ||
        !Number.isSafeInteger(receiptOffset) ||
        receiptOffset < 0 ||
        receiptOffset > 10_000
      )
        return c.json(
          {
            error: "ValidationError",
            message: "Invalid federation pagination or filters.",
          },
          400,
        );
      const query = parsed.right;
      return runEffect(
        Effect.gen(function* () {
          const handoffs = yield* HandoffService;
          const rows = yield* handoffs.listPublicWork(query);
          const packets = rows.slice(0, query.limit);
          const tasks = (yield* Effect.forEach(packets, federationTaskDocument)).filter(
            (task) => task !== null,
          );
          if (id && !tasks.length)
            return yield* Effect.fail(notFound("Public work is unavailable."));
          const nextOffset =
            rows.length > query.limit && query.offset + query.limit <= 980
              ? query.offset + query.limit
              : null;
          if (view === "work") return { items: tasks, nextOffset };
          const evidence = yield* EvidenceService;
          const entries = yield* evidence.listByReferences(
            tasks.map((task) => task.payload.taskId),
          );
          const byId = new Map(packets.map((packet) => [packet.id, packet]));
          const eligible = entries.filter(
            (entry) =>
              entry.contract &&
              entry.referenceId &&
              byId.has(entry.referenceId) &&
              +entry.expiresAt > Date.now(),
          );
          const receipts = (yield* Effect.forEach(
            eligible.slice(receiptOffset, receiptOffset + 100),
            (entry) => federationReceiptDocument(byId.get(entry.referenceId!)!, entry),
          )).filter((receipt) => receipt !== null);
          const nextReceiptOffset =
            eligible.length > receiptOffset + 100 && receiptOffset < 10_000
              ? receiptOffset + 100
              : null;
          if (view === "receipts") return { items: receipts, nextReceiptOffset };
          const node = yield* federationNodeDocument;
          return { node, tasks, receipts, nextOffset, nextReceiptOffset };
        }).pipe(Effect.provide(signer)),
      );
    };
  app.get("/api/federation/node", read("node"));
  app.get("/api/federation/work", read("work"));
  app.get("/api/federation/receipts", read("receipts"));
  app.get("/api/federation/exchange", read("exchange"));
};
