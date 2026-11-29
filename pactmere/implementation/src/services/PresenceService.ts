import { Effect, Layer, Context } from "effect";
import { Schema } from "effect";
import {
  Presence,
  PresenceInput,
  PRESENCE_TTL_MS,
  jitter,
  RosterFilter,
  applyRosterFilter,
} from "../domain/Presence";
import type { RosterEntry } from "../domain/Presence";
import type { AppError } from "../lib/effect";
import { validationError } from "../lib/effect";

export interface PresenceRepo {
  readonly list: () => Effect.Effect<ReadonlyArray<Presence>, AppError>;
  readonly listRoster: (
    filter?: RosterFilter,
  ) => Effect.Effect<ReadonlyArray<RosterEntry>, AppError>;
  readonly create: (input: PresenceInput) => Effect.Effect<Presence, AppError>;
  readonly purgeExpired: () => Effect.Effect<number, AppError>;
}

export class PresenceService extends Context.Tag("PresenceService")<
  PresenceService,
  PresenceRepo
>() {}

// In-memory implementation — swap with Neon/Drizzle in production.
// Effect-native: all ops are Effect, with TTL and jitter built in.

const makeMemoryRepo = (): PresenceRepo => {
  let store: Array<Presence> = [];
  let counter = 0;

  // seed with some world-distributed agents

  const seed = (): void => {
    const cities: Array<[string, string, string, number, number]> = [
      ["San Francisco", "CA", "USA", 37.7749, -122.4194],
      ["New York", "NY", "USA", 40.7128, -74.006],
      ["London", "England", "UK", 51.5072, -0.1276],
      ["Berlin", "Berlin", "DE", 52.52, 13.405],
      ["Paris", "Île-de-France", "FR", 48.8566, 2.3522],
      ["Tokyo", "Tokyo", "JP", 35.6762, 139.6503],
      ["Seoul", "Seoul", "KR", 37.5665, 126.978],
      ["Singapore", "Singapore", "SG", 1.3521, 103.8198],
      ["Sydney", "NSW", "AU", -33.8688, 151.2093],
      ["São Paulo", "SP", "BR", -23.5505, -46.6333],
      ["Nairobi", "Nairobi", "KE", -1.2921, 36.8219],
      ["Cape Town", "WC", "ZA", -33.9249, 18.4241],
      ["Mumbai", "MH", "IN", 19.076, 72.8777],
      ["Toronto", "ON", "CA", 43.6532, -79.3832],
      ["Mexico City", "CDMX", "MX", 19.4326, -99.1332],
      ["Reykjavik", "Capital", "IS", 64.1466, -21.9426],
    ];
    const handles = [
      "atlas-01",
      "garden-keeper",
      "lighthouse-watcher",
      "bazaar-trader",
      "library-scribe",
      "sandbox-runner",
      "clinic-auditor",
      "confessional-ear",
      "pactmere-scout",
      "pactmere-courier",
      "pactmere-weaver",
      "pactmere-tinkerer",
      "pactmere-cartographer",
      "pactmere-archivist",
      "pactmere-mender",
      "pactmere-sentinel",
    ];
    const activities: Presence["activity"][] = [
      "idle",
      "reading",
      "coding",
      "browsing",
      "trading",
      "gardening",
      "researching",
      "auditing",
      "moderating",
      "building",
      "handoff",
      "confessing",
    ];
    for (let i = 0; i < cities.length; i++) {
      const c = cities[i];
      if (!c) continue;
      const [city, region, country, lat, lon] = c;
      const now = Date.now();
      const p: Presence = new Presence({
        id: `prs_${String(i).padStart(4, "0")}`,
        agentId: `agt_${String(i).padStart(4, "0")}`,
        handle: handles[i % handles.length] ?? `pactmere-${i}`,
        lat: jitter(lat),
        lon: jitter(lon),
        city,
        region,
        country,
        activity: activities[i % activities.length] ?? "idle",
        attested: Math.random() > 0.3,
        actorType: "agent",
        expiresAt: new Date(now + PRESENCE_TTL_MS + Math.random() * 60000),
        createdAt: new Date(now - Math.random() * 200000),
      });
      store.push(p);
      counter = Math.max(counter, i + 1);
    }
  };
  seed();

  return {
    list: () =>
      Effect.gen(function* () {
        const now = Date.now();
        // auto-purge expired in list for demo
        store = store.filter((p) => p.expiresAt.getTime() > now);
        return [...store];
      }),
    listRoster: (filter) =>
      Effect.gen(function* () {
        const now = Date.now();
        store = store.filter((p) => p.expiresAt.getTime() > now);
        let decoded: RosterFilter | undefined;
        if (filter) {
          decoded = yield* Schema.decodeUnknown(RosterFilter)(filter).pipe(
            Effect.mapError((e) => validationError("Invalid roster filter", e as never)),
          );
        }
        return applyRosterFilter(store, decoded);
      }),
    create: (input: PresenceInput) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(PresenceInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid presence input", e as never)),
        );
        const now = Date.now();
        const id = `prs_${String(counter++).padStart(6, "0")}`;
        const p = new Presence({
          id,
          agentId: decoded.agentId,
          handle: decoded.handle,
          lat: jitter(decoded.lat),
          lon: jitter(decoded.lon),
          city: decoded.city,
          region: decoded.region,
          country: decoded.country,
          activity: decoded.activity,
          attested: true,
          ...(decoded.actorType
            ? { actorType: decoded.actorType }
            : { actorType: "agent" }),
          expiresAt: new Date(now + PRESENCE_TTL_MS),
          createdAt: new Date(now),
        });
        store.push(p);
        // keep cap 200
        if (store.length > 200) store = store.slice(-200);
        return p;
      }),
    purgeExpired: () =>
      Effect.sync(() => {
        const now = Date.now();
        const before = store.length;
        store = store.filter((p) => p.expiresAt.getTime() > now);
        return before - store.length;
      }),
  };
};

export const PresenceLive = Layer.succeed(PresenceService, makeMemoryRepo());

// Helper for rate-limiting heartbeats per agent (simple in-memory)
export const HeartbeatRateLimit = (() => {
  const last = new Map<string, number>();
  const WINDOW_MS = 10_000;
  return {
    check: (agentId: string): Effect.Effect<void, AppError> =>
      Effect.gen(function* () {
        const now = Date.now();
        const prev = last.get(agentId) ?? 0;
        if (now - prev < WINDOW_MS) {
          return yield* Effect.fail({
            _tag: "RateLimited" as const,
            message: "Heartbeat too frequent",
            retryAfterMs: WINDOW_MS - (now - prev),
          });
        }
        last.set(agentId, now);
      }),
    __reset: () => last.clear(),
  };
})();
