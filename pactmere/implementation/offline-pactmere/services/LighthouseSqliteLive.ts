import { Effect, Layer } from "effect";
import {
  LighthouseBroadcast,
  type LighthouseCategory,
} from "../../src/domain/Lighthouse";
import { databaseError } from "../../src/lib/effect";
import { trySqlite, requireSqliteDb } from "../db/store";
import { lighthouseBroadcasts } from "../db/schema-sqlite";
import { desc, gt, lte } from "drizzle-orm";
import {
  LighthouseService,
  prepareLighthouse,
  type LighthouseRepo,
} from "../../src/services/LighthouseService";

type BeaconRow = typeof lighthouseBroadcasts.$inferSelect;
const toDomain = (row: BeaconRow) =>
  new LighthouseBroadcast({ ...row, category: row.category as LighthouseCategory });
export const makeSqliteLighthouse = (): LighthouseRepo => {
  const purgeExpired = () =>
    Effect.gen(function* () {
      const db = yield* requireSqliteDb();
      const rows = yield* trySqlite(
        () =>
          db
            .delete(lighthouseBroadcasts)
            .where(lte(lighthouseBroadcasts.expiresAt, new Date()))
            .returning({ id: lighthouseBroadcasts.id })
            .all(),
        "Failed to purge lighthouse",
      );
      return rows.length;
    });
  return {
    purgeExpired,
    list: () =>
      Effect.gen(function* () {
        yield* purgeExpired();
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<BeaconRow[]>(
          () =>
            db
              .select()
              .from(lighthouseBroadcasts)
              .where(gt(lighthouseBroadcasts.expiresAt, new Date()))
              .orderBy(desc(lighthouseBroadcasts.createdAt))
              .limit(50)
              .all(),
          "Failed to list lighthouse",
        );
        return rows.map(toDomain);
      }),
    publish: (input) =>
      Effect.gen(function* () {
        const row = yield* prepareLighthouse(input);
        yield* purgeExpired();
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<BeaconRow[]>(
          () => db.insert(lighthouseBroadcasts).values(row).returning().all(),
          "Failed to publish lighthouse broadcast",
        );
        if (!rows[0]) return yield* Effect.fail(databaseError("Insert returned no row"));
        return toDomain(rows[0]);
      }),
  };
};
export const LighthouseSqliteLive = Layer.succeed(
  LighthouseService,
  makeSqliteLighthouse(),
);
