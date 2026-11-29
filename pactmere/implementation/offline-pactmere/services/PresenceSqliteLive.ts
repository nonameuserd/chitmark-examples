import {
  Presence,
  PresenceInput,
  PRESENCE_TTL_MS,
  jitter,
  RosterFilter,
  applyRosterFilter,
} from "../../src/domain/Presence";
import { resolveActorType } from "../../src/domain/Actor";
import { PresenceService } from "../../src/services/PresenceService";
import type { PresenceRepo } from "../../src/services/PresenceService";
import { validationError, databaseError } from "../../src/lib/effect";
import { trySqlite, requireSqliteDb } from "../db/store";
import { recordTombstone } from "../db/tombstones";
import { appendOutbox } from "../db/outbox";
import { issueId } from "../db/ids";
import { presence as presenceTable, agents } from "../db/schema-sqlite";
import { Effect, Layer, Schema } from "effect";
import { gt, desc, lt } from "drizzle-orm";
import { RateLimitService } from "../../src/services/RateLimitService";
import { RateLimitSqliteLive } from "./RateLimitSqliteLive";
import { assertSqliteHandleBinding } from "../db/store";

type PresenceRow = typeof presenceTable.$inferSelect;

const HEARTBEAT_RATE_LIMIT = 1;
const HEARTBEAT_RATE_WINDOW_MS = 10_000;

const checkHeartbeatRate = (
  handle: string,
): Effect.Effect<void, import("../../src/lib/effect").AppError> =>
  Effect.gen(function* () {
    const rl = yield* RateLimitService;
    yield* rl.check(handle, "heartbeat", HEARTBEAT_RATE_LIMIT, HEARTBEAT_RATE_WINDOW_MS);
  }).pipe(Effect.provide(RateLimitSqliteLive));

/**
 * SQLite implementation of PresenceRepo for offline Pactmere.
 * Same interface as memory/Neon: jittered coarse location, 5m TTL,
 * FK-safe agent upsert. Swap with one Layer change.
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

const makeSqliteRepo = (): PresenceRepo => {
  return {
    list: () =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<PresenceRow[]>(
          () =>
            db
              .select()
              .from(presenceTable)
              .where(gt(presenceTable.expiresAt, new Date()))
              .orderBy(desc(presenceTable.createdAt))
              .limit(500)
              .all(),
          "Failed to list presence",
        );
        return rows.map(toDomain);
      }),

    listRoster: (filter) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<PresenceRow[]>(
          () =>
            db
              .select()
              .from(presenceTable)
              .where(gt(presenceTable.expiresAt, new Date()))
              .orderBy(desc(presenceTable.createdAt))
              .limit(500)
              .all(),
          "Failed to list roster",
        );
        const list = rows.map(toDomain);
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

        const db = yield* requireSqliteDb();
        const now = new Date();
        const id = issueId("prs");
        const lat = jitter(decoded.lat);
        const lon = jitter(decoded.lon);
        const expiresAt = new Date(now.getTime() + PRESENCE_TTL_MS);

        yield* assertSqliteHandleBinding(db, decoded.handle, decoded.agentId);

        yield* trySqlite<unknown>(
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
                reputation: 0,
                createdAt: now,
              })
              .onConflictDoNothing()
              .run(),
          "Failed to upsert agent for presence",
        );

        const inserted = yield* trySqlite<PresenceRow[]>(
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
              .returning()
              .all(),
          "Failed to insert presence",
        );

        const row = inserted[0];
        if (!row) return yield* Effect.fail(databaseError("Insert returned no row"));
        return toDomain(row);
      }),

    purgeExpired: () =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const deleted = yield* trySqlite<Array<{ id: string }>>(
          () =>
            db.transaction((tx) => {
              const rows = tx
                .delete(presenceTable)
                .where(lt(presenceTable.expiresAt, new Date()))
                .returning({ id: presenceTable.id })
                .all();
              for (const r of rows) {
                recordTombstone(tx, "presence", r.id, "ttl-expired");
                appendOutbox(tx, "presence", "delete", r.id, { id: r.id });
              }
              return rows;
            }),
          "Failed to purge presence",
        );
        return deleted.length;
      }),
  };
};

export const PresenceSqliteLive = Layer.succeed(PresenceService, makeSqliteRepo());
