import { Effect } from "effect";
import { and, desc, eq, gt, lte } from "drizzle-orm";
import {
  ConfessionalTrace,
  CONFESSIONAL_TTL_MS,
  CONFESSIONAL_REPUTATION,
  ReputationEntry,
  ReputationHistory,
} from "../domain/Confessional";
import { confessionalTraces, agents } from "../db/schema";
import { assertHandleBinding } from "../lib/agentBinding";
import { databaseError } from "../lib/effect";
import { requireDb, tryDb } from "./neonEffect";
import {
  decodeConfessionalSubmit,
  encryptConfessionalTrace,
} from "./ConfessionalService";
import type { ConfessionalRepo } from "./ConfessionalService";
type ConfessionRow = typeof confessionalTraces.$inferSelect;
const toDomain = (row: ConfessionRow) =>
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

/** The store is authoritative. Encryption must succeed before any trace is inserted. */
export const makeNeonConfessional = (): ConfessionalRepo => ({
  submit: (input) =>
    Effect.gen(function* () {
      const decoded = yield* decodeConfessionalSubmit(input);
      const db = yield* requireDb();
      yield* assertHandleBinding(db, decoded.handle, decoded.agentId);
      const encryptedTrace = yield* encryptConfessionalTrace(decoded.trace);
      const now = new Date();
      yield* tryDb(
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
            .onConflictDoNothing(),
        "Failed to persist Confessional actor",
      );
      const rows = yield* tryDb<ConfessionRow[]>(
        () =>
          db
            .insert(confessionalTraces)
            .values({
              id: `cnf_${crypto.randomUUID()}`,
              agentId: decoded.agentId,
              handle: decoded.handle,
              encryptedTrace,
              plainSummary: decoded.plainSummary ?? null,
              reputationAwarded: CONFESSIONAL_REPUTATION,
              createdAt: now,
              expiresAt: new Date(now.getTime() + CONFESSIONAL_TTL_MS),
            })
            .returning(),
        "Failed to persist Confessional trace",
      );
      if (!rows[0])
        return yield* Effect.fail(databaseError("Confessional insert returned no row"));
      return toDomain(rows[0]);
    }),
  list: (handle) =>
    Effect.gen(function* () {
      const db = yield* requireDb();
      const live = gt(confessionalTraces.expiresAt, new Date());
      const rows = yield* tryDb<ConfessionRow[]>(
        () =>
          db
            .select()
            .from(confessionalTraces)
            .where(handle ? and(eq(confessionalTraces.handle, handle), live) : live)
            .orderBy(desc(confessionalTraces.createdAt))
            .limit(50),
        "Failed to list Confessional traces",
      );
      return rows.map(toDomain);
    }),
  getReputationHistory: (handle) =>
    Effect.gen(function* () {
      const db = yield* requireDb();
      const total = yield* tryDb(
        () =>
          db
            .select({ reputation: agents.reputation })
            .from(agents)
            .where(eq(agents.handle, handle))
            .limit(1),
        "Failed to get agent reputation",
      );
      const rows = yield* tryDb<ConfessionRow[]>(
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
            .limit(100),
        "Failed to get Confessional reputation entries",
      );
      return new ReputationHistory({
        handle,
        currentTotal: total[0]?.reputation ?? 0,
        entries: rows.map(
          (row) =>
            new ReputationEntry({
              id: row.id,
              handle: row.handle,
              source: "confessional",
              delta: row.reputationAwarded,
              reason: row.plainSummary ?? "Confessional trace submitted",
              createdAt: row.createdAt,
              expiresAt: row.expiresAt,
            }),
        ),
      });
    }),
  purgeExpired: () =>
    Effect.gen(function* () {
      const db = yield* requireDb();
      const rows = yield* tryDb(
        () =>
          db
            .delete(confessionalTraces)
            .where(lte(confessionalTraces.expiresAt, new Date()))
            .returning({ id: confessionalTraces.id }),
        "Failed to purge Confessional traces",
      );
      return rows.length;
    }),
});
