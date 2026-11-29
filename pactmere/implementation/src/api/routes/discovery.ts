import { Effect, Schema } from "effect";
import { bodyLimit } from "hono/body-limit";
import type { Context, Hono } from "hono";
import {
  discoveryEnabled,
  DISCOVERY_HEARTBEAT_TTL,
  discoveryHealth,
  discoveryQuality,
  discoveryStale,
  DiscoverySuggestion,
  externalLooking,
  type DiscoveryHeartbeat,
} from "../../domain/Discovery";
import { DiscoveryService } from "../../services/DiscoveryService";
import { LookingService } from "../../services/LookingService";
import {
  assertOperator,
  isDiscoverySuggestionRoute,
  isDiscoveryWorkerRequest,
  requestOperatorAttribution,
} from "../auth";
import { readJson } from "../http";
import { ObservabilityService } from "../../services/ObservabilityService";
import { RateLimitService } from "../../services/RateLimitService";
import { gatewayClientBucket } from "../../domain/AgentSession";
import {
  discoveryDnsInstructions,
  discoverySuggestionUrl,
  verifyDiscoveryDns,
} from "../../lib/discoveryDns";
import { notFound, validationError } from "../../lib/effect";
import { assertDb, runEffect } from "../layers";
import type { PactmereAppEnv } from "../types";

const next = { method: "GET", path: "/api/discovery" } as const;
const dnsWindowMs = 15 * 60_000;
const enabled = (c: Context<PactmereAppEnv>) =>
  discoveryEnabled(c.env?.PACTMERE_DISCOVERY);
const actor = (c: Context<PactmereAppEnv>) =>
  isDiscoveryWorkerRequest(c)
    ? "Discovery scheduler"
    : requestOperatorAttribution(c).operator;
const access = (c: Context<PactmereAppEnv>) =>
  isDiscoveryWorkerRequest(c) ? null : assertOperator(c);
const excluded = (c: Context<PactmereAppEnv>) =>
  new Set(
    (
      c.env?.PACTMERE_DISCOVERY_BLOCK_HOSTS ??
      (typeof process !== "undefined"
        ? process.env.PACTMERE_DISCOVERY_BLOCK_HOSTS
        : "") ??
      ""
    )
      .toLowerCase()
      .split(",")
      .map((host) => host.trim())
      .filter(Boolean),
  );
export const externalDiscoveryPolicy = (c: Context<PactmereAppEnv>) => ({
  enabled: enabled(c),
  excluded: excluded(c),
});
const schedulerBody = Schema.Struct({
  scheduledAt: Schema.Number,
  status: Schema.Literal("started", "finished", "failed", "paused"),
  runs: Schema.optional(Schema.Int.pipe(Schema.between(0, 10))),
  requests: Schema.optional(Schema.Int.pipe(Schema.between(0, 200))),
  indexed: Schema.optional(Schema.Int.pipe(Schema.between(0, 200))),
  failed: Schema.optional(Schema.Int.pipe(Schema.between(0, 10))),
});
const readMeta = (meta: string | null | undefined) => {
  try {
    return meta ? JSON.parse(meta) : null;
  } catch {
    return null;
  }
};
const state = Effect.gen(function* () {
  const obs = yield* ObservabilityService;
  const pulses = yield* obs.listByKind("discovery.scheduler", 12);
  const current = pulses
    .map((event) => readMeta(event.meta) as DiscoveryHeartbeat | null)
    .filter(
      (event) =>
        event && (event.expiresAt ?? event.at + DISCOVERY_HEARTBEAT_TTL) > Date.now(),
    );
  const [pulse] = current;
  const completed =
    current.find((event) => event?.status === "finished" && (event.runs ?? 0) > 0) ??
    null;
  const [control] = yield* obs.listByKind("discovery.control", 1);
  const settings = readMeta(control?.meta);
  const controlCurrent =
    settings &&
    (settings.expiresAt ??
      (control?.createdAt.getTime() ?? 0) + DISCOVERY_HEARTBEAT_TTL) > Date.now();
  return {
    pulse: pulse ?? null,
    completed,
    paused: controlCurrent && settings.paused === true,
  };
});
const withService = <A, E extends import("../../lib/effect").AppError, R>(
  f: (service: typeof DiscoveryService.Service) => Effect.Effect<A, E, R>,
) => runEffect(DiscoveryService.pipe(Effect.flatMap(f)));

export function registerDiscoveryRoutes(app: Hono<PactmereAppEnv>): void {
  app.use("/api/discovery/*", async (c, proceed) => {
    const path = new URL(c.req.url).pathname;
    if (
      (c.req.method === "GET" && path === "/api/discovery/public") ||
      isDiscoverySuggestionRoute(c.req.method, path)
    ) {
      c.header("Cache-Control", "no-store");
      return await proceed();
    }
    const denied = access(c);
    if (denied) return denied;
    c.header("Cache-Control", "no-store");
    await proceed();
  });
  app.use("/api/discovery/*", (c, proceed) =>
    bodyLimit({
      maxSize: isDiscoverySuggestionRoute(c.req.method, c.req.path) ? 2048 : 1_500_000,
      onError: (c) =>
        c.json(
          {
            error: "ValidationError",
            message: "Discovery payload exceeds the size limit.",
            next,
          },
          413,
        ),
    })(c, proceed),
  );
  const guard = (c: Context<PactmereAppEnv>) =>
    access(c) ??
    (!enabled(c)
      ? c.json({ error: "NotFound", message: "Discovery is disabled.", next }, 404)
      : assertDb());

  app.get("/api/discovery", (c) => {
    c.header("Cache-Control", "no-store");
    const denied = assertOperator(c);
    if (denied) return denied;
    return (
      assertDb() ??
      withService((service) =>
        Effect.gen(function* () {
          const { pulse, paused, completed } = yield* state;
          const on = enabled(c);
          return {
            enabled: on,
            paused,
            pulse,
            completed,
            status: discoveryHealth(on, paused, pulse, Date.now()),
            sources: (yield* service.list()).map((source) =>
              excluded(c).has(new URL(source.seed).hostname)
                ? { ...source, paused: true, blocked: true }
                : source,
            ),
          };
        }),
      )
    );
  });

  /** Public, read-only discovery index: what the crawler has indexed, no operator
   *  key required. Records carry only declared metadata and endpoint reachability;
   *  they are not an endorsement, and a listed agent is not trusted or authorized. */
  app.get("/api/discovery/public", (c) => {
    c.header("Cache-Control", "no-store");
    return (
      assertDb() ??
      withService((service) =>
        Effect.gen(function* () {
          const blocked = excluded(c);
          const on = enabled(c);
          const sources = on
            ? (yield* service.list()).filter(
                (source) =>
                  !source.blocked && !blocked.has(new URL(source.seed).hostname),
              )
            : [];
          const now = Date.now();
          return {
            enabled: on,
            quality: discoveryQuality(sources, now),
            sources: sources.map((source) => ({
              id: source.id,
              seed: source.seed,
              sourceKind: source.sourceKind,
              publisherVerifiedAt: source.publisherVerifiedAt,
              paused: source.paused,
              blocked: source.blocked,
              lastSuccessfulAt: source.lastSuccessfulAt,
              nextAt: source.nextAt,
              discoveredFrom: source.discoveredFrom,
              expiresAt: source.expiresAt,
              records: source.records.map((row) => ({
                id: row.id,
                source: row.source,
                name: row.name,
                kind: row.kind,
                classification: row.classification,
                declaredId: row.key,
                validation: row.validation,
                endpointPublication: row.endpointPublication,
                metadataVersion: row.metadataVersion,
                artifactUrl: row.artifactUrl,
                documentationUrl: row.documentationUrl,
                publisher: row.publisher,
                description: row.description,
                tags: row.tags,
                skills: row.skills,
                capabilities: row.capabilities,
                endpoints: row.endpoints.map((e) => ({
                  address: e.address,
                  binding: e.binding,
                  version: e.version,
                  observation: e.observation,
                  status: e.status,
                  checkedAt: e.checkedAt,
                  reason: e.reason,
                  method: e.method,
                  allow: e.allow,
                  checkedAddress: e.checkedAddress,
                  redirects: e.redirects,
                  redirectStop: e.redirectStop,
                  lastSuccessfulAt: e.lastSuccessfulAt,
                  consecutiveFailures: e.consecutiveFailures,
                })),
                authDeclared: row.authDeclared,
                firstSeenAt: row.firstSeenAt,
                lastSeenAt: row.lastSeenAt,
                changedAt: row.changedAt,
                expiresAt: row.expiresAt,
                stale: discoveryStale(row, now),
                review: row.review,
              })),
            })),
          };
        }),
      )
    );
  });

  const suggestion = (c: Context<PactmereAppEnv>, verify: boolean) =>
    !enabled(c)
      ? c.json({ error: "NotFound", message: "Discovery is disabled.", next }, 404)
      : (assertDb() ??
        runEffect(
          Effect.gen(function* () {
            const input = yield* Schema.decodeUnknown(DiscoverySuggestion)(
              yield* Effect.promise(() => readJson(c)),
            ).pipe(
              Effect.mapError(() =>
                validationError("Enter a public HTTPS metadata URL."),
              ),
            );
            const url = discoverySuggestionUrl(input.url);
            if (!url)
              return yield* Effect.fail(
                validationError(
                  "Use a public HTTPS URL without credentials, a query, or a custom port.",
                ),
              );
            if (excluded(c).has(url.hostname))
              return yield* Effect.fail(
                validationError("Discovery for this hostname is blocked."),
              );
            const proof = yield* Effect.promise(() => discoveryDnsInstructions(url));
            if (!verify) return proof;
            if ((yield* state).paused)
              return yield* Effect.fail(
                validationError("Discovery is paused. Try again later."),
              );
            const rate = yield* RateLimitService;
            const client = gatewayClientBucket({
              cfConnectingIp: c.req.header("CF-Connecting-IP"),
            });
            yield* rate.check(client, "discovery-dns", 10, dnsWindowMs);
            yield* rate.check("global", "discovery-dns", 60, dnsWindowMs);
            const verified = yield* Effect.tryPromise({
              try: () => verifyDiscoveryDns(proof, c.req.raw.signal),
              catch: () =>
                validationError(
                  "DNS verification is temporarily unavailable. Try again later.",
                ),
            });
            if (!verified)
              return yield* Effect.fail(
                validationError(
                  "The TXT record has not appeared yet. Check its name and value, then try again.",
                ),
              );
            const result = yield* (yield* DiscoveryService).registerPublisher(url);
            if (result.created)
              yield* (yield* ObservabilityService).emit("discovery.publisher", {
                sourceId: result.id,
                origin: url.origin,
              });
            return { status: result.created ? "registered" : "already_registered" };
          }),
        ));
  app.post("/api/discovery/suggestions", (c) => suggestion(c, false));
  app.post("/api/discovery/suggestions/verify", (c) => suggestion(c, true));

  app.post(
    "/api/discovery/control/:action",
    (c) =>
      assertOperator(c) ??
      assertDb() ??
      runEffect(
        Effect.gen(function* () {
          const action = c.req.param("action");
          if (!["pause", "resume", "run"].includes(action))
            return yield* Effect.fail(
              validationError("Unknown discovery control.", undefined, next),
            );
          const current = yield* state;
          if (action === "run") {
            if (!enabled(c) || current.paused)
              return yield* Effect.fail(
                validationError("Resume Discovery to request a cycle.", undefined, next),
              );
            const service = yield* DiscoveryService;
            const eligible = (yield* service.list()).filter(
              (source) =>
                !source.paused &&
                source.nextAt <= Date.now() &&
                !excluded(c).has(new URL(source.seed).hostname),
            );
            const runs = yield* Effect.forEach(eligible.slice(0, 3), (source) =>
              service.queue(source.id, actor(c)),
            );
            return { paused: false, queued: runs.length };
          }
          const paused = action === "pause";
          yield* (yield* ObservabilityService).emit("discovery.control", {
            paused,
            expiresAt: Date.now() + DISCOVERY_HEARTBEAT_TTL,
          });
          return { paused };
        }),
      ),
  );
  app.post(
    "/api/discovery/scheduler",
    async (c) =>
      access(c) ??
      assertDb() ??
      withService((service) =>
        Effect.gen(function* () {
          const body = yield* Schema.decodeUnknown(schedulerBody)(
            yield* Effect.promise(() => readJson(c)),
          ).pipe(
            Effect.mapError(() =>
              validationError("Invalid scheduler heartbeat.", undefined, next),
            ),
          );
          const on = enabled(c);
          const { paused } = yield* state;
          const blocked = excluded(c);
          if (on && !paused && body.status === "started")
            yield* service.bootstrap(blocked);
          if (on)
            yield* (yield* ObservabilityService).emit("discovery.scheduler", {
              ...body,
              at: Date.now(),
              expiresAt: Date.now() + DISCOVERY_HEARTBEAT_TTL,
              status: paused ? "paused" : body.status,
            });
          return {
            enabled: on,
            paused,
            sources:
              on && !paused && body.status === "started"
                ? (yield* service.list())
                    .filter((source) => !blocked.has(new URL(source.seed).hostname))
                    .map(({ records, ...source }) => source)
                : [],
          };
        }),
      ),
  );

  const duringCrawl = <A>(
    c: Context<PactmereAppEnv>,
    work: (
      service: typeof DiscoveryService.Service,
    ) => Effect.Effect<A, import("../../lib/effect").AppError>,
  ) =>
    guard(c) ??
    withService((service) =>
      Effect.gen(function* () {
        if ((yield* state).paused)
          return yield* Effect.fail(notFound("Discovery is paused.", next));
        const blocked = excluded(c);
        if (
          blocked.size &&
          (yield* service.list()).some(
            (source) =>
              source.id === c.req.param("id") &&
              blocked.has(new URL(source.seed).hostname),
          )
        ) {
          return yield* Effect.fail(
            notFound("Source is blocked by configuration.", next),
          );
        }
        return yield* work(service);
      }),
    );

  app.post(
    "/api/discovery/sources/:id/resume",
    (c) => guard(c) ?? withService((service) => service.resume(c.req.param("id"))),
  );
  app.post(
    "/api/discovery/sources/:id/block",
    (c) =>
      guard(c) ?? withService((service) => service.stop(c.req.param("id"), false, true)),
  );
  app.post(
    "/api/discovery/sources/:id/stop",
    (c) => guard(c) ?? withService((service) => service.stop(c.req.param("id"), false)),
  );
  app.delete(
    "/api/discovery/sources/:id",
    (c) => guard(c) ?? withService((service) => service.stop(c.req.param("id"), true)),
  );
  app.post("/api/discovery/sources/:id/queue", async (c) => {
    const denied = guard(c);
    if (denied) return denied;
    const body = (await readJson(c)) ?? {};
    return withService((service) => service.queue(c.req.param("id"), actor(c), body));
  });
  app.get("/api/discovery/sources/:id/runs/:run", (c) =>
    duringCrawl(c, (service) =>
      service.checkLease(c.req.param("id"), c.req.param("run")),
    ),
  );
  app.post("/api/discovery/sources/:id/runs/:run/claim", (c) =>
    duringCrawl(c, (service) => service.claim(c.req.param("id"), c.req.param("run"))),
  );
  app.post("/api/discovery/sources/:id/runs/:run/finish", (c) =>
    duringCrawl(c, (service) =>
      Effect.promise(() => readJson(c)).pipe(
        Effect.flatMap((report) =>
          service.finish(c.req.param("id"), c.req.param("run"), report, excluded(c)),
        ),
      ),
    ),
  );
  app.post(
    "/api/discovery/sources/:id/resources/:resource/review",
    (c) =>
      guard(c) ??
      withService((service) =>
        Effect.promise(() => readJson(c)).pipe(
          Effect.flatMap((input) => {
            const body = input as { fingerprint?: unknown; decision?: unknown } | null;
            return service.review(
              c.req.param("id"),
              c.req.param("resource"),
              typeof body?.fingerprint === "string" ? body.fingerprint : "",
              body?.decision,
              actor(c),
            );
          }),
        ),
      ),
  );
  app.get("/api/looking/:id/external-candidates", (c) => {
    c.header("Cache-Control", "no-store");
    const denied = assertOperator(c);
    if (denied) return denied;
    const id = c.req.param("id");
    if (!enabled(c)) return c.json({ intentId: id, reason: "disabled", candidates: [] });
    return (
      assertDb() ??
      runEffect(
        Effect.gen(function* () {
          const intent = yield* (yield* LookingService).getById(id).pipe(
            Effect.catchTag("NotFound", () =>
              Effect.fail(
                notFound("Looking request is absent.", {
                  method: "GET",
                  path: "/api/looking",
                }),
              ),
            ),
          );
          if (externalLooking(intent, []).reason === "assurance_required")
            return externalLooking(intent, []);
          const sources = (yield* (yield* DiscoveryService).list()).filter(
            (source) => !excluded(c).has(new URL(source.seed).hostname),
          );
          return externalLooking(intent, sources);
        }),
      )
    );
  });
}
