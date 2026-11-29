import { and, eq, gt, lte } from "drizzle-orm";
import { Layer } from "effect";
import { discoverySources as table } from "../db/schema-sqlite";
import { getSqliteDb, trySqlite } from "../db/store";
import {
  DiscoveryService,
  makeDiscovery,
  type DiscoveryRow,
} from "../../src/services/DiscoveryService";

export const DiscoverySqliteLive = Layer.succeed(
  DiscoveryService,
  makeDiscovery({
    list: (now) =>
      trySqlite(
        () =>
          getSqliteDb()
            .select()
            .from(table)
            .where(gt(table.expiresAt, new Date(now)))
            .all()
            .map(({ id, revision, expiresAt, payload }): DiscoveryRow => ({
              id,
              revision,
              expiresAt: expiresAt.getTime(),
              payload: JSON.parse(payload),
            })),
        "Discovery storage failed",
      ),
    purgeExpired: (now) =>
      trySqlite(
        () =>
          getSqliteDb()
            .delete(table)
            .where(lte(table.expiresAt, new Date(now)))
            .run(),
        "Discovery purge failed",
      ),
    save: (row, expected) =>
      trySqlite(() => {
        const db = getSqliteDb();
        const values = {
          ...row,
          payload: JSON.stringify(row.payload),
          expiresAt: new Date(row.expiresAt),
        };
        return (
          (expected
            ? db
                .update(table)
                .set(values)
                .where(and(eq(table.id, row.id), eq(table.revision, expected)))
                .run()
            : db.insert(table).values(values).onConflictDoNothing().run()
          ).changes === 1
        );
      }, "Discovery write failed"),
  }),
);
