import { HandoffService } from "../../services/HandoffService";
import type { Hono } from "hono";
import type { PactmereAppEnv } from "../types";
import { assertDb, errorResponse, runApiEither, runEffect, toJson } from "../layers";
import type { AppError } from "../../lib/effect";
import { readJson } from "../http";
import { assertOperator } from "../auth";
import { Effect } from "effect";
import { ObservabilityQuery } from "../../domain/Observability";
import { ObservabilityService } from "../../services/ObservabilityService";
import { NetworkCompositionService } from "../../services/NetworkCompositionService";
import { ArrivalFunnelService } from "../../services/ArrivalFunnel";
import {
  AUDIT_MAX_EVENTS,
  buildWorldAudit,
  type WorldAuditExportDoc,
} from "../../services/WorldAudit";
import { WORLD_AUDIT_KINDS } from "../../domain/Observability";
import { requestOperatorAttribution } from "../auth";

/** Default page size. A first page an operator can scan, not a data dump. */
const DEFAULT_LIMIT = 50;

/**
 * Parse the audit query. Returns either a decoded `ObservabilityQuery` or the
 * reason it could not be one.
 *
 * Only `limit` can fail: a nonsensical `limit` has no sensible fallback because
 * every other value is a filter, and silently reading the whole log for
 * `?limit=abc` would be the one input that makes the read unbounded. Filters
 * that are simply absent are left absent, which is what an operator clicking
 * "no kind" means.
 */
const readObservabilityQuery = (c: {
  req: { query: (k: string) => string | undefined };
}):
  | { query: ObservabilityQuery; error?: undefined }
  | { error: string; query?: undefined } => {
  const rawLimit = c.req.query("limit");
  let limit = DEFAULT_LIMIT;
  if (rawLimit !== undefined) {
    const parsed = Number(rawLimit);
    if (!Number.isInteger(parsed) || parsed < 1 || parsed > 200) {
      return { error: "limit must be an integer between 1 and 200" };
    }
    limit = parsed;
  }
  const instant = (key: "since" | "until"): Date | undefined => {
    const raw = c.req.query(key);
    if (!raw) return undefined;
    const at = new Date(raw);
    return Number.isNaN(at.getTime()) ? undefined : at;
  };
  const kind = c.req.query("kind");
  const handle = c.req.query("handle");
  const cursor = c.req.query("cursor");
  const since = instant("since");
  const until = instant("until");
  return {
    query: new ObservabilityQuery({
      limit,
      ...(cursor ? { cursor } : {}),
      ...(kind ? { kind } : {}),
      ...(handle ? { handle } : {}),
      ...(since ? { since } : {}),
      ...(until ? { until } : {}),
    }),
  };
};

/** Register observability routes on the Pactmere API. */
export const registerObservabilityRoutes = (app: Hono<PactmereAppEnv>): void => {
  /**
   * UX.5.1: the audit read. Filtered, cursor-paged, and the same read the
   * export is built from, so a document cannot disagree with the screen that
   * produced it.
   *
   * `limit`, `cursor`, `kind`, `handle`, `since`, `until`. Every filter is
   * optional and an unreadable one is dropped rather than refused: an operator
   * following a `?limit=900` link from a colleague should get the newest page,
   * not a 4xx that teaches them the log is fragile. The bounds that matter are
   * enforced in the schema (`limit` is 1..200), because a 10,000-row page is not
   * a page.
   */
  app.get("/api/observability", async (c) => {
    const op = assertOperator(c);
    if (op) return op;
    const missing = assertDb();
    if (missing) return missing;
    if (c.req.query("view") === "public-work") {
      c.header("Cache-Control", "no-store");
      return runEffect(
        Effect.gen(function* () {
          const handoffs = yield* HandoffService;
          return yield* handoffs.publicWorkCounts();
        }),
      );
    }
    const q = readObservabilityQuery(c);
    if ("error" in q) {
      return c.json(
        {
          error: "ValidationError",
          message: q.error,
          next: {
            method: "GET",
            path: "/api/observability",
            hint: "Use limit (1..200), an event id cursor, and ISO instants for since/until.",
          },
        },
        { status: 400 },
      );
    }
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* ObservabilityService;
        return yield* repo.query(q.query);
      }),
    );
  });

  app.post("/api/observability/emit", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = (await readJson(c)) as {
      kind?: string;
      meta?: Record<string, unknown>;
    } | null;
    if (!body?.kind) {
      return c.json({ error: "ValidationError", message: "kind required" }, 400);
    }
    if (typeof body.kind !== "string" || body.kind.startsWith("discovery.")) {
      return c.json(
        {
          error: "ValidationError",
          message: "This event kind is reserved.",
          next: {
            method: "POST",
            path: "/api/observability/emit",
            hint: "Use an agent event kind.",
          },
        },
        400,
      );
    }
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* ObservabilityService;
        return yield* repo.emit(body.kind!, body.meta as never);
      }),
    );
  });

  /**
   * UX.5.1: the audit export `docs/enterprise-pactmere.md` 7.5 promises.
   *
   * Operator key, same as every other read here. The document carries the four
   * facts (who entered which World, what they accessed under which grant, what
   * evidence survived COMMIT, what was destroyed) and states what its operator
   * field is worth, in the data, because the data is what gets forwarded to
   * somebody who will not read this comment.
   *
   * It honours the same `kind`/`handle`/`since`/`until` filters as the audit
   * read, and pages internally through `repo.query` rather than holding the
   * whole log in memory. `partial: true` is set when the event ceiling stops the
   * read, because an export that silently truncated is the same lie as an audit
   * log that never recorded the entry.
   *
   * Content type is JSON and the body is a document, not a download. The sink is
   * an operator decision (the contract says so) and `?format=csv` is where that
   * decision gets made; guessing a CSV here would mean guessing a column order
   * an incident review has to trust.
   */
  app.get("/api/observability/export", async (c) => {
    const op = assertOperator(c);
    if (op) return op;
    const missing = assertDb();
    if (missing) return missing;
    const q = readObservabilityQuery(c);
    if ("error" in q) {
      return c.json(
        {
          error: "ValidationError",
          message: q.error,
          next: {
            method: "GET",
            path: "/api/observability/export",
            hint: "Use limit (1..200), an event id cursor, and ISO instants for since/until.",
          },
        },
        { status: 400 },
      );
    }
    // `runApiEither` rather than `runEffect`: this handler needs to set its own
    // headers (`no-store`, the attachment name), and `runEffect` wraps a value
    // in `Response.json` on the way out, which would discard them.
    const result = await runApiEither(
      Effect.gen(function* () {
        const repo = yield* ObservabilityService;
        const who = requestOperatorAttribution(c);
        const events = [];
        let cursor = q.query.cursor;
        let partial = false;
        for (;;) {
          const page = yield* repo.query({ ...q.query, cursor });
          events.push(...page.events);
          if (!page.hasMore || !page.nextCursor) break;
          cursor = page.nextCursor;
          if (events.length >= AUDIT_MAX_EVENTS) {
            partial = true;
            break;
          }
        }
        const doc = buildWorldAudit({
          events,
          ...(q.query.since ? { since: q.query.since } : {}),
          ...(q.query.until ? { until: q.query.until } : {}),
          exportedBy: who.operator,
          operatorBasis: who.operatorBasis,
          ...(partial
            ? {
                truncated: `Stopped at the ${AUDIT_MAX_EVENTS}-event ceiling. Narrow the range for a complete export.`,
              }
            : {}),
        });
        return Response.json(toJson(doc), {
          headers: {
            "Content-Disposition": 'attachment; filename="pactmere-world-audit.json"',
            "Cache-Control": "no-store",
          },
        });
      }) as Effect.Effect<Response, AppError, never>,
    );
    if (result._tag === "Left") return errorResponse(result.left);
    return result.right;
  });

  app.get("/api/observability/kind/:kind", async (c) => {
    const op = assertOperator(c);
    if (op) return op;
    const missing = assertDb();
    if (missing) return missing;
    const kind = c.req.param("kind");
    const limitRaw = c.req.query("limit");
    const limit = limitRaw ? Number(limitRaw) : 100;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* ObservabilityService;
        return yield* repo.listByKind(kind, Number.isFinite(limit) ? limit : 100);
      }),
    );
  });

  app.get("/api/observability/rollup", async (c) => {
    const op = assertOperator(c);
    if (op) return op;
    const missing = assertDb();
    if (missing) return missing;
    const windowRaw = c.req.query("windowMs");
    const windowMs = windowRaw ? Number(windowRaw) : 24 * 60 * 60 * 1000;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* ObservabilityService;
        return yield* repo.getFleetRollup(
          Number.isFinite(windowMs) ? windowMs : 24 * 60 * 60 * 1000,
        );
      }),
    );
  });

  /**
   * The arrival funnel, so the question "how do agents find Pactmere" has a read
   * rather than an opinion.
   *
   * Composed from rows the two join doors already write (`agent_session.open`
   * from the gateway, `agent_session.arrival` from either door when the caller
   * named a source), which is why it takes `assertDb` like its siblings: with
   * no store there are no arrival rows, and a zero would be a lie about a
   * window rather than an answer about it.
   *
   * Operator only, and it stays that way. Every count here is self-reported,
   * and a public arrival score would be an incentive to declare a source for
   * the score rather than because it is true.
   */
  app.get("/api/observability/arrival", async (c) => {
    const op = assertOperator(c);
    if (op) return op;
    const missing = assertDb();
    if (missing) return missing;
    const windowRaw = c.req.query("windowMs");
    const windowMs = windowRaw ? Number(windowRaw) : 24 * 60 * 60 * 1000;
    if (!Number.isFinite(windowMs) || windowMs < 60_000) {
      return c.json(
        {
          error: "ValidationError",
          message: "windowMs must be a positive number of milliseconds (minimum 60000)",
          next: {
            method: "GET",
            path: "/api/observability/arrival",
            hint: "Use an ISO-ish duration in milliseconds, for example 86400000 for one day.",
          },
        },
        { status: 400 },
      );
    }
    return runEffect(
      Effect.gen(function* () {
        const funnel = yield* ArrivalFunnelService;
        return yield* funnel.funnel({ windowMs });
      }),
    );
  });

  // Phase 2 pilot: network composition, not activity. Evidence-backed
  // completions only; a mislabeled bot invalidates the external share;
  // the abuse gate decides whether scaling seeded bots is allowed.
  // Operator only like the other observability reads.
  app.get("/api/observability/composition", async (c) => {
    const op = assertOperator(c);
    if (op) return op;
    const missing = assertDb();
    if (missing) return missing;
    const windowRaw = c.req.query("windowMs");
    const windowMs = windowRaw ? Number(windowRaw) : 24 * 60 * 60 * 1000;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* NetworkCompositionService;
        return yield* repo.compose({
          windowMs: Number.isFinite(windowMs) ? windowMs : 24 * 60 * 60 * 1000,
        });
      }),
    );
  });
};
