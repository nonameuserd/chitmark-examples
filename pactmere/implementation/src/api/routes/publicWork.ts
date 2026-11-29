import { Effect, Schema } from "effect";
import type { Context } from "hono";
import {
  PUBLIC_WORK_MAX_OFFSET,
  PublicWorkQuery,
  publicWorkEnabled,
} from "../../domain/PublicWork";
import { notFound } from "../../lib/effect";
import { HandoffService } from "../../services/HandoffService";
import { ObservabilityService } from "../../services/ObservabilityService";
import { projectPublicWork } from "../../services/PublicWork";
import { assertDb, runEffect } from "../layers";
import type { PactmereAppEnv } from "../types";

// One small, bounded burst allowance per isolate. The Cloudflare-supplied
// client bucket is never included in the public-work audit trail.
const buckets = new Map<string, number>();
let minute = 0;
let requests = 0;

export const readPublicWork = (
  c: Context<PactmereAppEnv>,
): Response | Promise<Response> => {
  c.header("Cache-Control", "no-store");
  c.header("X-Robots-Tag", "noindex, noarchive");
  if (!publicWorkEnabled(c.env?.PACTMERE_PUBLIC_WORK)) {
    return c.json(
      { error: "Unavailable", message: "Public work discovery is disabled." },
      503,
    );
  }
  const missing = assertDb();
  if (missing) {
    const headers = new Headers(missing.headers);
    headers.set("Cache-Control", "no-store");
    headers.set("X-Robots-Tag", "noindex, noarchive");
    return new Response(missing.body, { status: missing.status, headers });
  }
  const params = c.req.query();
  const parsed = Schema.decodeUnknownEither(PublicWorkQuery)({
    ...params,
    status: params.status ?? "open",
    sort: params.sort ?? "newest",
    limit: params.id ? "1" : (params.limit ?? "20"),
    offset: params.id ? "0" : (params.offset ?? "0"),
  });
  if (parsed._tag === "Left") {
    return c.json(
      { error: "ValidationError", message: "Invalid public work filters or pagination." },
      400,
    );
  }
  const query = parsed.right;
  const window = Math.floor(Date.now() / 60_000);
  if (window !== minute) {
    minute = window;
    buckets.clear();
    requests = 0;
  }
  const client = (c.req.header("CF-Connecting-IP") ?? "local").slice(0, 64);
  const reads = buckets.get(client) ?? 0;
  if (requests >= 600 || reads >= 60) {
    c.header("Retry-After", String(60 - (Math.floor(Date.now() / 1000) % 60)));
    return c.json(
      { error: "RateLimited", message: "Try the public work feed again shortly." },
      429,
    );
  }
  ++requests;
  buckets.set(client, reads + 1);
  return runEffect(
    Effect.gen(function* () {
      const handoffs = yield* HandoffService;
      const rows = yield* handoffs.listPublicWork(query);
      const items = rows.slice(0, query.limit).flatMap((row) => {
        const item = projectPublicWork(row);
        return item && item.expiresAt.getTime() > Date.now() ? [item] : [];
      });
      const more =
        rows.length > query.limit && query.offset + query.limit <= PUBLIC_WORK_MAX_OFFSET;
      const obs = yield* ObservabilityService;
      yield* obs.emit("handoff.public_work.read", {
        view: query.id ? "detail" : "list",
        status: query.status,
        searched: Boolean(query.q),
        ...(query.skill ? { skill: query.skill } : {}),
        ...(query.id && items.length ? { handoffId: query.id } : {}),
        count: items.length,
      });
      if (query.id && !items.length)
        return yield* Effect.fail(notFound("Public work is unavailable."));
      return {
        items,
        nextOffset: more ? query.offset + query.limit : null,
      };
    }),
  );
};
