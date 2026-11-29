import { and, eq, gt, lte } from "drizzle-orm";
import { Effect, Layer } from "effect";
import { discoverySources as table } from "../db/schema";
import { DiscoveryService, makeDiscovery, type DiscoveryRow } from "./DiscoveryService";
import { requireDb, tryDb } from "./neonEffect";

const db = <A>(f: (db: import("./Db").Db) => PromiseLike<A>) =>
  requireDb().pipe(
    Effect.flatMap((db) => tryDb(() => f(db), "Discovery storage failed")),
  );

export const DiscoveryNeonLive = Layer.succeed(
  DiscoveryService,
  makeDiscovery({
    list: (now) =>
      db(async (db) =>
        (
          await db
            .select()
            .from(table)
            .where(gt(table.expiresAt, new Date(now)))
        ).map(({ id, revision, expiresAt, payload }): DiscoveryRow => ({
          id,
          revision,
          expiresAt: expiresAt.getTime(),
          payload: JSON.parse(payload),
        })),
      ),
    purgeExpired: (now) =>
      db((db) => db.delete(table).where(lte(table.expiresAt, new Date(now)))),
    save: (row, expected) =>
      db(async (db) => {
        const values = {
          ...row,
          payload: JSON.stringify(row.payload),
          expiresAt: new Date(row.expiresAt),
        };
        const written = expected
          ? await db
              .update(table)
              .set(values)
              .where(and(eq(table.id, row.id), eq(table.revision, expected)))
              .returning({ id: table.id })
          : await db
              .insert(table)
              .values(values)
              .onConflictDoNothing()
              .returning({ id: table.id });
        return written.length === 1;
      }),
  }),
);
