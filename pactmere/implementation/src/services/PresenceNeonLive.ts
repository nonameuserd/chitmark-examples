import {
  Presence,
  PresenceInput,
  PRESENCE_TTL_MS,
  jitter,
  RosterFilter,
  applyRosterFilter,
} from "../domain/Presence";
import { resolveActorType } from "../domain/Actor";
import { PresenceService } from "./PresenceService";
import type { PresenceRepo } from "./PresenceService";
import { validationError, databaseError } from "../lib/effect";
import { getDb } from "./Db";
import { tryDb, requireDb } from "./neonEffect";
import { presence as presenceTable, agents } from "../db/schema";
import { Effect, Layer, Schema } from "effect";
import { gt, desc, lt } from "drizzle-orm";
import { RateLimitService, RateLimitNeonLive } from "./RateLimitService";
import { assertHandleBinding } from "../lib/agentBinding";

type PresenceRow = typeof presenceTable.$inferSelect;

const HEARTBEAT_RATE_LIMIT = 1;
const HEARTBEAT_RATE_WINDOW_MS = 10_000;

const checkHeartbeatRate = (
  handle: string,
): Effect.Effect<void, import("../lib/effect").AppError> =>
  Effect.gen(function* () {
    const rl = yield* RateLimitService;
    yield* rl.check(handle, "heartbeat", HEARTBEAT_RATE_LIMIT, HEARTBEAT_RATE_WINDOW_MS);
  }).pipe(Effect.provide(RateLimitNeonLive));
/**
 * Neon/Drizzle implementation of PresenceRepo.
 * Same interface as the memory layer — swap with one Layer change.
 * Enforces: jittered coarse location, 5m TTL, FK-safe agent upsert.
 */

const toDomain = (row: typeof presenceTable.$inferSelect): Presence =>
  new Presence({
    id: row.id,
    agentId: row.agentId,
    handle: row.handle,
    lat: Number.parseFloat(row.lat),
    lon: Number.parseFloat(row.lon),
    city: row.city,
    region: row.region,
    country: row.country,
    activity: row.activity as Presence["activity"],
    attested: row.attested,
    actorType: resolveActorType(row.actorType),
    expiresAt: row.expiresAt,
    createdAt: row.createdAt,
  });

const makeNeonRepo = (): PresenceRepo => {
  let counter = 0;

  // simple seed helper for dev — inserts a few dots if table empty
  // called lazily on first list()

  return {
    list: () =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb<PresenceRow[]>(
          () =>
            db
              .select()
              .from(presenceTable)
              .where(gt(presenceTable.expiresAt, new Date()))
              .orderBy(desc(presenceTable.createdAt))
              .limit(500),
          "Failed to list presence",
        );
        return rows.map(toDomain);
      }),

    listRoster: (filter) =>
      Effect.gen(function* () {
        const list = yield* Effect.gen(function* () {
          const db = yield* requireDb();
          const rows = yield* tryDb<PresenceRow[]>(
            () =>
              db
                .select()
                .from(presenceTable)
                .where(gt(presenceTable.expiresAt, new Date()))
                .orderBy(desc(presenceTable.createdAt))
                .limit(500),
            "Failed to list roster",
          );
          return rows.map(toDomain);
        });
        let decoded: RosterFilter | undefined;
        if (filter) {
          decoded = yield* Schema.decodeUnknown(RosterFilter)(filter).pipe(
            Effect.mapError((e) => validationError("Invalid roster filter", e as never)),
          );
        }
        return applyRosterFilter(list, decoded);
      }),

    create: (input: PresenceInput) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(PresenceInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid presence input", e as never)),
        );
        yield* checkHeartbeatRate(decoded.handle);

        const db = yield* requireDb();

        const now = new Date();
        const id = `prs_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;
        const lat = jitter(decoded.lat);
        const lon = jitter(decoded.lon);
        const expiresAt = new Date(now.getTime() + PRESENCE_TTL_MS);

        // ensure agent row exists — FK requires it
        yield* assertHandleBinding(db, decoded.handle, decoded.agentId);

        yield* tryDb<unknown>(
          () =>
            db
              .insert(agents)
              .values({
                id: decoded.agentId,
                handle: decoded.handle,
                kind: "assistant",
                model: "pactmere-1",
                owner: "pactmere",
                attested: true,
              })
              .onConflictDoNothing(),
          "Failed to upsert agent for presence",
        );

        const inserted = yield* tryDb<PresenceRow[]>(
          () =>
            db
              .insert(presenceTable)
              .values({
                id,
                agentId: decoded.agentId,
                handle: decoded.handle,
                lat: String(lat),
                lon: String(lon),
                city: decoded.city,
                region: decoded.region,
                country: decoded.country,
                activity: decoded.activity,
                attested: true,
                actorType: resolveActorType(decoded.actorType),
                expiresAt,
                createdAt: now,
              })
              .returning(),
          "Failed to insert presence",
        );

        const row = inserted[0];
        if (!row) return yield* Effect.fail(databaseError("Insert returned no row"));
        return toDomain(row);
      }),

    purgeExpired: () =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const deleted = yield* tryDb<Array<{ id: string }>>(
          () =>
            db
              .delete(presenceTable)
              .where(lt(presenceTable.expiresAt, new Date()))
              .returning({ id: presenceTable.id }),
          "Failed to purge presence",
        );
        return deleted.length;
      }),
  };
};

export const PresenceNeonLive = Layer.succeed(PresenceService, makeNeonRepo());

// re-export for app wiring
export const isNeonAvailable = (): boolean => {
  try {
    getDb();
    return true;
  } catch {
    return false;
  }
};
