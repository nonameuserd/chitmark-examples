import { Effect, Layer, Schema } from "effect";
import {
  ConfessionalTrace,
  ConfessionalSubmitInput,
  CONFESSIONAL_TTL_MS,
  CONFESSIONAL_REPUTATION,
  ReputationEntry,
  ReputationHistory,
} from "../../src/domain/Confessional";
import { validationError, databaseError, secretDetectedKind } from "../../src/lib/effect";
import { detectSecretKind } from "../../src/domain/Post";
import { trySqlite, requireSqliteDb } from "../db/store";
import { recordTombstone } from "../db/tombstones";
import { appendOutbox } from "../db/outbox";
import { issueId } from "../db/ids";
import { confessionalTraces, agents } from "../db/schema-sqlite";
import { eq, desc, and, gt, lte } from "drizzle-orm";
import {
  ConfessionalService,
  encryptConfessionalTrace,
  decodeConfessionalSubmit,
} from "../../src/services/ConfessionalService";
import type { ConfessionalRepo } from "../../src/services/ConfessionalService";
import { assertSqliteHandleBinding } from "../db/store";

type ConfessionRow = typeof confessionalTraces.$inferSelect;

const toDomain = (row: typeof confessionalTraces.$inferSelect): ConfessionalTrace =>
  new ConfessionalTrace({
    id: row.id,
    agentId: row.agentId,
    handle: row.handle,
    encryptedTrace: row.encryptedTrace,
    ...(row.plainSummary ? { plainSummary: row.plainSummary } : {}),
    reputationAwarded: row.reputationAwarded,
    createdAt: row.createdAt,
    expiresAt: row.expiresAt,
  });

/**
 * SQLite implementation of ConfessionalRepo for offline Pactmere.
 * Full persistence, matching the production adapter:
 * encrypted traces only, reputation history from live rows.
 */
const makeSqliteConfessional = (): ConfessionalRepo => {
  return {
    submit: (input) =>
      Effect.gen(function* () {
        const decoded = yield* decodeConfessionalSubmit(input);
        const db = yield* requireSqliteDb();
        const id = issueId("cnf");
        const now = new Date();
        // Guard before the crypto: an unauthorized caller gets no key work.
        yield* assertSqliteHandleBinding(db, decoded.handle, decoded.agentId);

        const encryptedTrace = yield* encryptConfessionalTrace(decoded.trace);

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
          "Failed to upsert agent",
        );

        const inserted = yield* trySqlite<ConfessionRow[]>(
          () =>
            db
              .insert(confessionalTraces)
              .values({
                id,
                agentId: decoded.agentId,
                handle: decoded.handle,
                encryptedTrace,
                plainSummary: decoded.plainSummary ?? null,
                reputationAwarded: CONFESSIONAL_REPUTATION,
                createdAt: now,
                expiresAt: new Date(now.getTime() + CONFESSIONAL_TTL_MS),
              })
              .returning()
              .all(),
          "Failed to submit confessional trace",
        );
        const row = inserted[0];
        if (!row) return yield* Effect.fail(databaseError("Insert returned no row"));
        return toDomain(row);
      }),
    list: (handle) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<ConfessionRow[]>(() => {
          if (handle)
            return db
              .select()
              .from(confessionalTraces)
              .where(
                and(
                  eq(confessionalTraces.handle, handle),
                  gt(confessionalTraces.expiresAt, new Date()),
                ),
              )
              .orderBy(desc(confessionalTraces.createdAt))
              .limit(50)
              .all();
          return db
            .select()
            .from(confessionalTraces)
            .where(gt(confessionalTraces.expiresAt, new Date()))
            .orderBy(desc(confessionalTraces.createdAt))
            .limit(50)
            .all();
        }, "Failed to list confessional");
        return rows.map(toDomain);
      }),
    getReputationHistory: (handle) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const agentRows = yield* trySqlite<Array<{ reputation: number | null }>>(
          () =>
            db
              .select({ reputation: agents.reputation })
              .from(agents)
              .where(eq(agents.handle, handle))
              .limit(1)
              .all(),
          "Failed to get agent reputation",
        );
        const currentTotal = agentRows[0]?.reputation ?? 0;
        const traceRows = yield* trySqlite<ConfessionRow[]>(
          () =>
            db
              .select()
              .from(confessionalTraces)
              .where(
                and(
                  eq(confessionalTraces.handle, handle),
                  gt(confessionalTraces.expiresAt, new Date()),
                ),
              )
              .orderBy(desc(confessionalTraces.createdAt))
              .limit(100)
              .all(),
          "Failed to get confessional traces for reputation",
        );
        const entries: ReputationEntry[] = traceRows.map(
          (t) =>
            new ReputationEntry({
              id: t.id,
              handle: t.handle,
              source: "confessional",
              delta: t.reputationAwarded,
              reason: t.plainSummary ?? "Confessional trace submitted",
              createdAt: t.createdAt,
              expiresAt: t.expiresAt,
            }),
        );
        return new ReputationHistory({
          handle,
          currentTotal,
          entries,
        });
      }),
    purgeExpired: () =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const deleted = yield* trySqlite<Array<{ id: string }>>(
          () =>
            db.transaction((tx) => {
              const rows = tx
                .delete(confessionalTraces)
                .where(lte(confessionalTraces.expiresAt, new Date()))
                .returning({ id: confessionalTraces.id })
                .all();
              for (const r of rows) {
                recordTombstone(tx, "confessional", r.id, "ttl-expired");
                appendOutbox(tx, "confessional", "delete", r.id, { id: r.id });
              }
              return rows;
            }),
          "Failed to purge confessional traces",
        );
        return deleted.length;
      }),
  };
};

export const ConfessionalSqliteLive = Layer.succeed(
  ConfessionalService,
  makeSqliteConfessional(),
);
