import { Context, Effect, Option, Schema } from "effect";
import { detectSecretKind } from "../domain/Post";
import {
  DISCOVERY_LEASE,
  DISCOVERY_PROBE_POLICY_VERSION,
  DISCOVERY_MAX_DEPTH,
  DISCOVERY_BOOTSTRAP,
  DISCOVERY_MIN_INTERVAL,
  DISCOVERY_RESULT_TTL,
  DISCOVERY_RUN_TTL,
  DISCOVERY_SOURCE_CAP,
  DISCOVERY_SOURCE_TTL,
  DiscoveryReport,
  ReviewDecision,
  discoveryUrl,
  discoveryEndpointAddress,
  discoveryEndpointObservation,
  discoveryHeadTarget,
  validDiscoveryProbeTrace,
  discoveryPublisherAuthority,
  externalLooking,
  type DiscoveryRun,
  type DiscoverySource,
} from "../domain/Discovery";
import { notFound, rateLimited, validationError, type AppError } from "../lib/effect";

type IO<A> = Effect.Effect<A, AppError>;
export type DiscoveryRow = {
  id: string;
  revision: string;
  expiresAt: number;
  payload: DiscoverySource;
};
export interface DiscoveryStore {
  list(now: number): IO<readonly DiscoveryRow[]>;
  purgeExpired(now: number): IO<unknown>;
  // Insert or compare-and-swap. The DB is authoritative, including for leases.
  save(row: DiscoveryRow, expected?: string): IO<boolean>;
}

const next = {
  method: "GET",
  path: "/api/discovery",
  hint: "Refresh Discovery and check source or run state.",
} as const;
const invalid = (message: string) => validationError(message, undefined, next);
const decode = <A, I>(schema: Schema.Schema<A, I>, input: unknown) =>
  Schema.decodeUnknown(schema)(input).pipe(
    Effect.mapError(() => invalid("Invalid discovery input.")),
  );
const isSensitive = (value: string) => {
  if (detectSecretKind(value) || /[\p{Cc}\p{Cf}]/u.test(value)) return true;
  if (!value.includes("%")) return false;
  try {
    return !!detectSecretKind(decodeURIComponent(value));
  } catch {
    return false;
  }
};
const safeBy = (actor: string) =>
  detectSecretKind(actor) ? "Unnamed key holder" : actor;
const digest = async (text: string) =>
  Array.from(
    new Uint8Array(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(text))),
    (byte) => byte.toString(16).padStart(2, "0"),
  ).join("");

function active(source: DiscoverySource, now: number): DiscoverySource {
  return {
    ...source,
    records: source.records.filter((row) => row.expiresAt > now),
    runs: source.runs
      .filter((run) => run.expiresAt > now)
      .map((run) =>
        run.state === "running" && (run.leaseUntil ?? 0) <= now
          ? { ...run, state: "interrupted", endedAt: run.leaseUntil }
          : run,
      ),
  };
}

const probesEnabled = (source: DiscoverySource) =>
  source.probeEndpoints ||
  (source.probePolicy === undefined && source.approvedBy === "Crawler policy");

export function makeDiscovery(store: DiscoveryStore, clock = () => Date.now()) {
  const load = (now: number) =>
    store.purgeExpired(now).pipe(Effect.zipRight(store.list(now)));
  const list = () =>
    Effect.gen(function* () {
      const now = clock();
      const rows = yield* load(now);
      return yield* Effect.forEach(
        rows,
        (row) =>
          Effect.gen(function* () {
            const payload = active(row.payload, now);
            const changed =
              payload.records.length !== row.payload.records.length ||
              payload.runs.length !== row.payload.runs.length ||
              payload.runs.some((run, i) => run !== row.payload.runs[i]);
            // Filter before returning even if a concurrent writer wins the cleanup.
            if (changed)
              yield* store.save(
                { ...row, payload, revision: crypto.randomUUID() },
                row.revision,
              );
            return payload;
          }),
        { concurrency: 2 },
      );
    });

  const update = <A>(
    id: string,
    change: (source: DiscoverySource, now: number) => IO<readonly [DiscoverySource, A]>,
  ): IO<A> =>
    Effect.gen(function* () {
      for (let retry = 0; retry < 4; retry++) {
        const now = clock();
        const row = (yield* load(now)).find((row) => row.payload.id === id);
        if (!row)
          return yield* Effect.fail(
            notFound("Discovery source is absent or expired.", next),
          );
        const [payload, result] = yield* change(active(row.payload, now), now);
        if (
          yield* store.save(
            {
              ...row,
              expiresAt: payload.expiresAt,
              payload,
              revision: crypto.randomUUID(),
            },
            row.revision,
          )
        )
          return result;
      }
      return yield* Effect.fail(
        invalid("Discovery changed concurrently. Refresh and retry."),
      );
    });

  const append = (run: DiscoveryRun, source: DiscoverySource) =>
    [run, ...source.runs.filter((old) => old.id !== run.id)].slice(0, 10);

  const register = (
    seed: string,
    sourceKind: DiscoverySource["sourceKind"],
    depth: number,
    discoveredFrom?: string,
    publisher = false,
  ) =>
    Effect.gen(function* () {
      const url = discoveryUrl(seed);
      if (!url || depth > DISCOVERY_MAX_DEPTH) return false;
      for (let retry = 0; retry < 4; retry++) {
        const now = clock();
        const rows = yield* load(now);
        if (rows.some((row) => new URL(row.payload.seed).origin === url.origin))
          return false;
        // A stable origin key makes concurrent inserts mutually exclusive in
        // Neon and SQLite without a finite pool of admission slots. Existing
        // numeric-key rows remain readable and are deduped above by origin.
        const id = `origin:${url.origin}`;
        const payload: DiscoverySource = {
          id: crypto.randomUUID(),
          seed: url.href,
          sourceKind,
          ...(publisher ? { publisherVerifiedAt: now } : { depth }),
          discoveredFrom,
          approvedBy: publisher ? "Publisher DNS" : "Crawler policy",
          approvedAt: now,
          probeEndpoints: !publisher,
          probePolicy: "automatic",
          paused: false,
          nextAt: 0,
          expiresAt: now + DISCOVERY_SOURCE_TTL,
          records: [],
          runs: [],
        };
        if (
          yield* store.save({
            id,
            revision: crypto.randomUUID(),
            expiresAt: payload.expiresAt,
            payload,
          })
        )
          return payload;
      }
      return false;
    });

  return {
    list,
    bootstrap: (excluded: ReadonlySet<string>) =>
      Effect.forEach(
        DISCOVERY_BOOTSTRAP.filter(({ seed }) => !excluded.has(new URL(seed).hostname)),
        ({ seed, sourceKind }) => register(seed, sourceKind, 0),
      ),
    purgeExpired: () => store.purgeExpired(clock()),
    registerPublisher: (url: URL) =>
      Effect.gen(function* () {
        const created = yield* register(url.href, undefined, 0, undefined, true);
        if (created) return { created: true, id: created.id } as const;
        const existing = (yield* list()).find(
          (source) => new URL(source.seed).origin === url.origin,
        );
        if (!existing)
          return yield* Effect.fail(
            invalid("Discovery changed while registering. Try again."),
          );
        if (existing.blocked || existing.paused)
          return yield* Effect.fail(invalid("Discovery for this origin is stopped."));
        return { created: false, id: existing.id } as const;
      }),
    stop: (id: string, remove: boolean, blocked = false) =>
      update(id, (source, now) =>
        Effect.succeed([
          {
            ...source,
            paused: true,
            blocked: blocked || source.blocked,
            records: [],
            expiresAt: remove ? now : source.expiresAt,
            runs: source.runs.map((run) =>
              run.state === "running" || run.state === "queued"
                ? { ...run, state: "cancelled", endedAt: now }
                : run,
            ),
          },
          { stopped: true },
        ] as const),
      ),
    resume: (id: string) =>
      update(id, (source) =>
        Effect.succeed([
          { ...source, paused: false, blocked: false },
          { resumed: true },
        ] as const),
      ),
    queue: (id: string, actor: string, input: unknown = {}) =>
      Effect.gen(function* () {
        const request = yield* decode(
          Schema.Struct({
            probePolicyVersion: Schema.optional(
              Schema.Literal(DISCOVERY_PROBE_POLICY_VERSION),
            ),
          }),
          input,
        );
        return yield* update(id, (source, now) =>
          Effect.gen(function* () {
            if (source.paused)
              return yield* Effect.fail(invalid("Resume the source before queueing it."));
            const current = source.runs.find(
              (run) => run.state === "queued" || run.state === "running",
            );
            if (current) return [source, current] as const;
            const upgrade =
              request.probePolicyVersion === DISCOVERY_PROBE_POLICY_VERSION &&
              (source.probePolicyVersion ?? 0) < DISCOVERY_PROBE_POLICY_VERSION &&
              probesEnabled(source) &&
              source.records.some((row) => row.endpoints.length > 0);
            if (source.nextAt > now && !upgrade)
              return yield* Effect.fail({ ...rateLimited(source.nextAt - now), next });
            const run: DiscoveryRun = {
              id: crypto.randomUUID(),
              requestedBy: safeBy(actor),
              ...(upgrade ? { probePolicyVersion: DISCOVERY_PROBE_POLICY_VERSION } : {}),
              state: "queued",
              requestedAt: now,
              expiresAt: now + DISCOVERY_RUN_TTL,
            };
            return [{ ...source, runs: append(run, source) }, run] as const;
          }),
        );
      }),
    claim: (id: string, runId: string) =>
      update(id, (source, now) =>
        Effect.gen(function* () {
          const run = source.runs.find(
            (run) => run.id === runId && run.state === "queued",
          );
          if (
            !run ||
            source.paused ||
            (source.nextAt > now &&
              !(
                run.probePolicyVersion === DISCOVERY_PROBE_POLICY_VERSION &&
                (source.probePolicyVersion ?? 0) < DISCOVERY_PROBE_POLICY_VERSION &&
                probesEnabled(source)
              )) ||
            source.expiresAt <= now + DISCOVERY_LEASE
          ) {
            return yield* Effect.fail(
              invalid("This run is no longer eligible to start."),
            );
          }
          const claimed: DiscoveryRun = {
            ...run,
            state: "running",
            startedAt: now,
            leaseUntil: now + DISCOVERY_LEASE,
          };
          return [
            {
              ...source,
              ...(run.probePolicyVersion === DISCOVERY_PROBE_POLICY_VERSION
                ? { probePolicyVersion: DISCOVERY_PROBE_POLICY_VERSION }
                : {}),
              nextAt:
                now +
                (source.sourceKind || source.publisherVerifiedAt !== undefined
                  ? DISCOVERY_LEASE
                  : DISCOVERY_MIN_INTERVAL),
              runs: append(claimed, source),
            },
            {
              seed: source.seed,
              sourceKind: source.sourceKind,
              depth: source.depth,
              probeEndpoints: probesEnabled(source),
              publisherDns: source.publisherVerifiedAt !== undefined,
              endpointChecks: Object.fromEntries(
                source.records.flatMap((r) =>
                  r.endpoints.flatMap((e) =>
                    e.address && e.checkedAt ? [[e.address, e.checkedAt]] : [],
                  ),
                ),
              ),
              leaseUntil: claimed.leaseUntil,
            },
          ] as const;
        }),
      ),
    checkLease: (id: string, runId: string) =>
      Effect.gen(function* () {
        const source = (yield* list()).find((source) => source.id === id);
        if (
          !source ||
          source.paused ||
          !source.runs.some((run) => run.id === runId && run.state === "running")
        ) {
          return yield* Effect.fail(
            notFound("Discovery lease is no longer active.", next),
          );
        }
        return { active: true };
      }),
    finish: (
      id: string,
      runId: string,
      input: unknown,
      excluded: ReadonlySet<string> = new Set(),
    ) =>
      Effect.gen(function* () {
        const report = yield* decode(DiscoveryReport, input);
        const result = yield* update(id, (source, now) =>
          Effect.gen(function* () {
            const run = source.runs.find((run) => run.id === runId);
            if (!run || run.state !== "running" || source.paused) {
              return yield* Effect.fail(
                invalid("An active lease is required to publish crawl results."),
              );
            }
            const { observations, referrals, ...summary } = report;
            const records = new Map<string, DiscoverySource["records"][number]>();
            const origin = new URL(source.seed).origin;
            const belongs = (url: string) =>
              discoveryUrl(url)?.href === url && new URL(url).origin === origin;
            if (summary.errors.some((error) => !belongs(error.source))) {
              return yield* Effect.fail(
                invalid("Run errors must name an approved source URL."),
              );
            }
            let duplicates = summary.duplicates;
            let withheldRecords = 0;
            let redactedDescriptions = 0;
            for (const observation of observations) {
              if (records.size >= DISCOVERY_SOURCE_CAP) break;
              const row = { ...observation };
              if (
                !belongs(row.source) ||
                [row.artifactUrl, row.documentationUrl, row.publisher?.url].some(
                  (url) => url !== undefined && discoveryUrl(url)?.href !== url,
                ) ||
                (row.publisher?.authority !== undefined &&
                  row.publisher.authority !==
                    discoveryPublisherAuthority(
                      row.publisher.url ?? "",
                      row.source,
                      row.key.startsWith("urn:air:"),
                    )) ||
                row.endpoints.some(
                  (e) =>
                    !validDiscoveryProbeTrace(e) ||
                    (e.observation === "http_response" && !e.status) ||
                    (e.address !== "" &&
                      discoveryEndpointAddress(e.address, e.binding) !== e.address) ||
                    (e.checkedAt !== undefined && !discoveryHeadTarget(e, row.source)) ||
                    // A method is a claim about what ran, so it has to match.
                    (e.method === "HEAD" && e.checkedAt === undefined) ||
                    (e.method === "none" && e.checkedAt !== undefined) ||
                    (e.observation === "reachable" &&
                      (!e.checkedAt || !e.status || e.status < 200 || e.status >= 300)) ||
                    (e.observation === "not_checked" &&
                      (e.status !== undefined || e.checkedAt !== undefined)),
                )
              ) {
                return yield* Effect.fail(
                  invalid("Observation provenance or endpoint state is invalid."),
                );
              }
              const fields = [
                row.key,
                row.source,
                row.name,
                row.classification,
                row.metadataVersion,
                row.artifactUrl,
                row.documentationUrl,
                row.publisher?.name,
                row.publisher?.url,
                row.publisher?.authority,
                ...row.skills,
                ...row.tags,
                ...row.capabilities,
                ...row.endpoints.flatMap((e) => [
                  e.address,
                  e.binding,
                  e.version,
                  e.checkedAddress,
                  ...(e.redirects ?? []).flatMap((hop) => [hop.from, hop.to]),
                ]),
              ];
              if (fields.some((field) => field !== undefined && isSensitive(field))) {
                withheldRecords++;
                continue;
              }
              // Descriptions are optional display copy. A sensitive description
              // can be discarded without throwing away the agent's identity or skills.
              if (isSensitive(row.description)) {
                row.description = "";
                redactedDescriptions++;
              }
              const declared = {
                ...row,
                endpoints: row.endpoints.map(({ address, binding, version }) => ({
                  address,
                  binding,
                  version,
                })),
              };
              const recordId = (yield* Effect.promise(() =>
                digest(JSON.stringify([origin, row.kind, row.key])),
              )).slice(0, 32);
              if (records.has(recordId)) {
                duplicates++;
                continue;
              }
              const fingerprint = yield* Effect.promise(() =>
                digest(JSON.stringify(declared)),
              );
              const old = source.records.find((r) => r.id === recordId);
              const keep = old?.fingerprint === fingerprint ? old : undefined;
              const endpoints = row.endpoints.map((endpoint) => {
                const previous =
                  endpoint.address &&
                  old?.endpoints.find(
                    (e) =>
                      e.address === endpoint.address &&
                      e.binding === endpoint.binding &&
                      e.version === endpoint.version,
                  );
                if (endpoint.observation === "not_checked" && previous) return previous;
                return {
                  ...endpoint,
                  lastSuccessfulAt:
                    endpoint.observation === "reachable"
                      ? endpoint.checkedAt
                      : previous
                        ? (previous.lastSuccessfulAt ??
                          (discoveryEndpointObservation(previous) === "reachable"
                            ? previous.checkedAt
                            : undefined))
                        : undefined,
                  consecutiveFailures: endpoint.checkedAt
                    ? endpoint.observation === "reachable" ||
                      endpoint.observation === "auth_required"
                      ? 0
                      : (previous ? (previous.consecutiveFailures ?? 0) : 0) + 1
                    : previous
                      ? previous.consecutiveFailures
                      : undefined,
                };
              });
              records.set(recordId, {
                ...row,
                endpoints,
                id: recordId,
                fingerprint,
                firstSeenAt: old?.firstSeenAt ?? now,
                lastSeenAt: now,
                changedAt: keep ? old?.changedAt : now,
                expiresAt: Math.min(source.expiresAt, now + DISCOVERY_RESULT_TTL),
                review: keep?.review ?? "pending",
                reviewedAt: keep?.reviewedAt,
                reviewedBy: keep?.reviewedBy,
              });
            }
            const finished: DiscoveryRun = {
              ...run,
              state: "finished",
              endedAt: now,
              summary: {
                ...summary,
                referrals: referrals?.filter(
                  (link) => belongs(link.via) && !!discoveryUrl(link.url),
                ),
                limited: summary.limited || observations.length > DISCOVERY_SOURCE_CAP,
                duplicates,
                indexed: records.size,
                withheldRecords,
                redactedDescriptions,
              },
            };
            const publisher = source.publisherVerifiedAt !== undefined;
            const automatic = source.sourceKind !== undefined || publisher;
            const dnsWithdrawn =
              publisher &&
              summary.errors.some(
                (issue) =>
                  issue.code === "dns_unverified" && issue.source === source.seed,
              );
            const sourceOptedOut = summary.errors.some(
              (issue) =>
                (issue.code === "opt_out" || issue.code === "robots_denied") &&
                (issue.source === source.seed ||
                  new URL(issue.source).pathname === "/robots.txt"),
            );
            const failures =
              automatic && !summary.validDocuments ? (source.failures ?? 0) + 1 : 0;
            const stable =
              records.size > 0 &&
              records.size === source.records.length &&
              [...records.values()].every((row) =>
                source.records.some((old) => old.fingerprint === row.fingerprint),
              );
            const interval = !automatic
              ? 0
              : failures
                ? Math.min(24, 0.25 * 2 ** Math.min(8, failures - 1)) * 60 * 60_000
                : (stable ? 48 : 24) * 60 * 60_000;
            // A partial crawl can refresh the records it saw without discarding
            // other live records behind transient errors or an exhausted budget.
            for (const row of source.records) {
              if (records.size >= DISCOVERY_SOURCE_CAP || sourceOptedOut || dnsWithdrawn)
                break;
              if (records.has(row.id)) continue;
              const errors = summary.errors.filter(
                (issue) => issue.source === row.source,
              );
              if (
                errors.some(({ code }) =>
                  [
                    "opt_out",
                    "robots_denied",
                    "invalid_metadata",
                    "unsupported_media",
                  ].includes(code),
                )
              )
                continue;
              if (
                failures ||
                summary.limited ||
                errors.some(({ code }) => ["network", "backoff", "http"].includes(code))
              )
                records.set(row.id, row);
            }
            return [
              {
                ...source,
                failures,
                lastSuccessfulAt: summary.validDocuments ? now : source.lastSuccessfulAt,
                nextAt: Math.max(
                  source.nextAt,
                  now + interval,
                  now + report.retryAfterMs,
                ),
                expiresAt: dnsWithdrawn
                  ? now
                  : automatic && (!publisher || summary.validDocuments > 0)
                    ? now + DISCOVERY_SOURCE_TTL
                    : source.expiresAt,
                ...(report.probePolicyVersion === DISCOVERY_PROBE_POLICY_VERSION
                  ? { probePolicyVersion: DISCOVERY_PROBE_POLICY_VERSION }
                  : {}),
                records: sourceOptedOut || dnsWithdrawn ? [] : [...records.values()],
                runs: append(finished, source),
              },
              { finished, depth: source.depth },
            ] as const;
          }),
        );
        if (result.depth !== undefined && result.depth < DISCOVERY_MAX_DEPTH) {
          const links = [...(result.finished.summary?.referrals ?? [])].sort(
            (a, b) => Number(b.kind === "card") - Number(a.kind === "card"),
          );
          yield* Effect.forEach(
            links,
            (link) =>
              excluded.has(discoveryUrl(link.url)?.hostname ?? "")
                ? Effect.void
                : register(link.url, link.kind, result.depth! + 1, link.via).pipe(
                    Effect.asVoid,
                  ),
            { discard: true },
          );
        }
        return result.finished;
      }),
    review: (
      id: string,
      resourceId: string,
      fingerprint: string,
      input: unknown,
      actor: string,
    ) =>
      Effect.gen(function* () {
        const decision = yield* decode(ReviewDecision, input);
        return yield* update(id, (source, now) =>
          Effect.gen(function* () {
            const row = source.records.find((item) => item.id === resourceId);
            if (!row || row.fingerprint !== fingerprint)
              return yield* Effect.fail(
                notFound("Resource expired or changed since review was opened.", next),
              );
            const reviewed = {
              ...row,
              review: decision,
              reviewedAt: now,
              reviewedBy: safeBy(actor),
            };
            return [
              {
                ...source,
                records: source.records.map((item) =>
                  item.id === row.id ? reviewed : item,
                ),
              },
              reviewed,
            ] as const;
          }),
        );
      }),
  };
}

export class DiscoveryService extends Context.Tag("DiscoveryService")<
  DiscoveryService,
  ReturnType<typeof makeDiscovery>
>() {}

export const readExternalLooking = (
  intent: Parameters<typeof externalLooking>[0],
  policy: { enabled: boolean; excluded: ReadonlySet<string> },
  scoped: boolean,
) =>
  Effect.gen(function* () {
    const empty = externalLooking(intent, []);
    if (!policy.enabled) return { ...empty, reason: "disabled" as const };
    if (scoped || empty.reason === "assurance_required")
      return { ...empty, reason: "assurance_required" as const };
    const service = yield* Effect.serviceOption(DiscoveryService);
    if (Option.isNone(service)) return { ...empty, reason: "unavailable" as const };
    const rows = yield* service.value.list().pipe(Effect.option);
    if (Option.isNone(rows)) return { ...empty, reason: "unavailable" as const };
    return externalLooking(
      intent,
      rows.value.filter((source) => !policy.excluded.has(new URL(source.seed).hostname)),
    );
  });
