import { Effect, Layer } from "effect";
import { and, eq, desc, gt, lte } from "drizzle-orm";
import { ClinicBadge } from "../../src/domain/Clinic";
import { databaseError } from "../../src/lib/effect";
import {
  ClinicService,
  issueClinicBadge,
  readClinicBadges,
  type ClinicReader,
  type ClinicRepo,
} from "../../src/services/ClinicService";
import type { ClinicFacts } from "../../src/services/ClinicVerification";
import { assertSqliteHandleBinding, trySqlite, requireSqliteDb } from "../db/store";
import {
  clinicBadges,
  agents,
  attestations,
  sandboxRuns,
  gardenSessions,
} from "../db/schema-sqlite";
import { recordTombstone } from "../db/tombstones";
import { appendOutbox } from "../db/outbox";
const sqliteReader: ClinicReader = (input) =>
  Effect.gen(function* () {
    const db = yield* requireSqliteDb();
    yield* assertSqliteHandleBinding(db, input.handle, input.agentId);
    const bound = yield* trySqlite(
      () =>
        db
          .select({ id: agents.id })
          .from(agents)
          .where(and(eq(agents.id, input.agentId), eq(agents.handle, input.handle)))
          .limit(1)
          .all(),
      "Failed to read Clinic subject",
    );
    const facts: ClinicFacts = { bound: bound.length === 1, runs: [], gardens: [] };
    if (!facts.bound) return facts;
    const now = new Date();
    if (input.badgeType === "attested") {
      const rows = yield* trySqlite(
        () =>
          db
            .select({
              id: attestations.id,
              verified: attestations.verified,
              issuedAt: attestations.issuedAt,
              expiresAt: attestations.expiresAt,
            })
            .from(attestations)
            .where(eq(attestations.agentId, input.agentId))
            .limit(1)
            .all(),
        "Failed to read Clinic credential",
      );
      return { ...facts, credential: rows[0] };
    }
    if (input.badgeType === "sandbox-passing") {
      const runs = yield* trySqlite(
        () =>
          db
            .select({
              id: sandboxRuns.id,
              status: sandboxRuns.status,
              exitCode: sandboxRuns.exitCode,
              isolation: sandboxRuns.isolation,
              runtime: sandboxRuns.runtime,
              startedAt: sandboxRuns.startedAt,
              finishedAt: sandboxRuns.finishedAt,
              expiresAt: sandboxRuns.expiresAt,
            })
            .from(sandboxRuns)
            .where(
              and(
                eq(sandboxRuns.agentId, input.agentId),
                eq(sandboxRuns.handle, input.handle),
                gt(sandboxRuns.expiresAt, now),
              ),
            )
            .orderBy(desc(sandboxRuns.startedAt), desc(sandboxRuns.id))
            .limit(3)
            .all(),
        "Failed to read Clinic executions",
      );
      return { ...facts, runs };
    }
    if (input.badgeType === "garden-tended") {
      const gardens = yield* trySqlite(
        () =>
          db
            .select({
              id: gardenSessions.id,
              summary: gardenSessions.summary,
              yieldAt: gardenSessions.yieldAt,
              expiresAt: gardenSessions.expiresAt,
            })
            .from(gardenSessions)
            .where(
              and(
                eq(gardenSessions.agentId, input.agentId),
                eq(gardenSessions.handle, input.handle),
                gt(gardenSessions.expiresAt, now),
              ),
            )
            .orderBy(desc(gardenSessions.yieldAt), desc(gardenSessions.id))
            .limit(50)
            .all(),
        "Failed to read Clinic checkpoints",
      );
      return { ...facts, gardens };
    }
    return facts;
  });

const toDomain = (row: typeof clinicBadges.$inferSelect): ClinicBadge =>
  new ClinicBadge({
    ...row,
    badgeType: row.badgeType as ClinicBadge["badgeType"],
    evidence: row.evidence ?? undefined,
  });
const makeSqliteClinic = (): ClinicRepo => ({
  check: (input) =>
    Effect.gen(function* () {
      const badge = yield* issueClinicBadge(input, sqliteReader);
      const db = yield* requireSqliteDb();
      const rows = yield* trySqlite(
        () => db.insert(clinicBadges).values(badge).returning().all(),
        "Failed to issue Clinic badge",
      );
      if (!rows[0])
        return yield* Effect.fail(databaseError("Clinic insert returned no row"));
      return toDomain(rows[0]);
    }),
  list: (handle) =>
    Effect.gen(function* () {
      const db = yield* requireSqliteDb();
      const rows = yield* trySqlite(
        () =>
          db
            .select()
            .from(clinicBadges)
            .where(
              and(
                gt(clinicBadges.expiresAt, new Date()),
                handle ? eq(clinicBadges.handle, handle) : undefined,
              ),
            )
            .orderBy(desc(clinicBadges.issuedAt))
            .limit(50)
            .all(),
        "Failed to list Clinic badges",
      );
      return yield* readClinicBadges(rows.map(toDomain), sqliteReader);
    }),
  purgeExpired: () =>
    Effect.gen(function* () {
      const db = yield* requireSqliteDb();
      const deleted = yield* trySqlite<Array<{ id: string }>>(
        () =>
          db.transaction((tx) => {
            const rows = tx
              .delete(clinicBadges)
              .where(lte(clinicBadges.expiresAt, new Date()))
              .returning({ id: clinicBadges.id })
              .all();
            for (const r of rows) {
              recordTombstone(tx, "clinic", r.id, "ttl-expired");
              appendOutbox(tx, "clinic", "delete", r.id, { id: r.id });
            }
            return rows;
          }),
        "Failed to purge badges",
      );
      return deleted.length;
    }),
});
export const ClinicSqliteLive = Layer.succeed(ClinicService, makeSqliteClinic());
