import { withSqliteTransaction } from "../db/transaction";
import { Effect, Layer } from "effect";
import {
  makeDocBackedDelegationPlan,
  makeMemoryDelegationPlan,
  revivePlanDoc,
  serializePlanDoc,
  type StoredPlan,
} from "../../src/services/DelegationPlanService";
import { DelegationPlanService } from "../../src/services/DelegationPlanService";
import { HandoffService } from "../../src/services/HandoffService";
import { HandoffSqliteLive } from "./HandoffSqliteLive";
import { GardenService } from "../../src/services/GardenService";
import { GardenSqliteLive } from "./GardenSqliteLive";
import { EvidenceService } from "../../src/services/EvidenceService";
import { EvidenceSqliteLive } from "./EvidenceSqliteLive";
import type { AppError } from "../../src/lib/effect";
import { trySqlite, requireSqliteDb, assertSqliteHandleBinding } from "../db/store";
import { recordTombstone } from "../db/tombstones";
import { appendOutbox } from "../db/outbox";
import { delegationPlans, agents } from "../db/schema-sqlite";
import { and, eq } from "drizzle-orm";

type DelegationPlanRow = typeof delegationPlans.$inferSelect;

/**
 * SQLite implementation of DelegationPlanRepo for offline Pactmere.
 * Same doc-backed runner as Neon: each call loads the plan document,
 * seeds a throwaway memory repo, runs one method, and saves back.
 * All budget, narrowing, Prove, and expiry rules execute once, in
 * the shared memory implementation.
 */
const sqliteLoadDoc = (planId: string): Effect.Effect<StoredPlan | null, AppError> =>
  Effect.gen(function* () {
    const db = yield* requireSqliteDb();
    const rows = yield* trySqlite<DelegationPlanRow[]>(
      () =>
        db
          .select()
          .from(delegationPlans)
          .where(eq(delegationPlans.id, planId))
          .limit(1)
          .all(),
      "Failed to load delegation plan",
    );
    const row = rows[0];
    if (!row) return null;
    return revivePlanDoc(row.planJson);
  });

const sqliteLoadAllDocs = (): Effect.Effect<ReadonlyArray<StoredPlan>, AppError> =>
  Effect.gen(function* () {
    const db = yield* requireSqliteDb();
    const rows = yield* trySqlite<DelegationPlanRow[]>(
      () => db.select().from(delegationPlans).all(),
      "Failed to list delegation plans",
    );
    return rows.map((row) => revivePlanDoc(row.planJson));
  });

/**
 * Compare-and-set on the document's version. SQLite needs it for the same
 * reason Neon does, and more visibly: an offline node is a separate process
 * over a shared file and a sync worker writes on its behalf, so two writers
 * really do interleave. Returns false when the row moved first, and the caller
 * answers with a 400 rather than overwriting another writer's receipts.
 */
const sqliteSaveDoc = (
  plan: StoredPlan,
  expectedVersion: number,
): Effect.Effect<boolean, AppError> =>
  Effect.gen(function* () {
    const db = yield* requireSqliteDb();
    const now = new Date();
    yield* assertSqliteHandleBinding(db, plan.ownerHandle, plan.ownerAgentId);
    yield* trySqlite<unknown>(
      () =>
        db
          .insert(agents)
          .values({
            id: plan.ownerAgentId,
            handle: plan.ownerHandle,
            kind: "assistant",
            model: "pactmere-1",
            owner: "pactmere",
            attested: true,
            reputation: 0,
            createdAt: now,
          })
          .onConflictDoNothing()
          .run(),
      "Failed to upsert agent for delegation plan",
    );
    const updated = yield* trySqlite<Array<{ id: string }>>(
      () =>
        db
          .update(delegationPlans)
          .set({
            status: plan.status,
            planJson: serializePlanDoc(plan),
            version: plan.version,
            expiresAt: plan.expiresAt,
          })
          .where(
            and(
              eq(delegationPlans.id, plan.id),
              eq(delegationPlans.version, expectedVersion),
            ),
          )
          .returning({ id: delegationPlans.id })
          .all(),
      "Failed to save delegation plan",
    );
    if (updated.length > 0) return true;
    if (expectedVersion !== 0) return false;

    const inserted = yield* trySqlite<Array<{ id: string }>>(
      () =>
        db
          .insert(delegationPlans)
          .values({
            id: plan.id,
            ownerHandle: plan.ownerHandle,
            ownerAgentId: plan.ownerAgentId,
            status: plan.status,
            objective: plan.objective,
            failurePolicy: plan.failurePolicy,
            maxSteps: plan.maxSteps ?? null,
            maxTicks: plan.maxTicks ?? null,
            rootHandoffId: plan.rootHandoffId,
            planJson: serializePlanDoc(plan),
            version: plan.version,
            createdAt: plan.createdAt,
            expiresAt: plan.expiresAt,
          })
          .onConflictDoNothing()
          .returning({ id: delegationPlans.id })
          .all(),
      "Failed to insert delegation plan",
    );
    return inserted.length > 0;
  });

const sqliteDeleteDoc = (
  planId: string,
  expectedVersion: number,
): Effect.Effect<void, AppError> =>
  Effect.gen(function* () {
    const db = yield* requireSqliteDb();
    yield* trySqlite<unknown>(
      () =>
        db.transaction((tx) => {
          const deleted = tx
            .delete(delegationPlans)
            .where(
              and(
                eq(delegationPlans.id, planId),
                eq(delegationPlans.version, expectedVersion),
              ),
            )
            .returning()
            .all();
          if (deleted.length) {
            recordTombstone(tx, "delegation_plan", planId, "ttl-expired");
            appendOutbox(tx, "delegation_plan", "delete", planId, { id: planId });
          }
        }),
      "Failed to delete delegation plan",
    );
  });

export const DelegationPlanSqliteLive = Layer.provide(
  Layer.effect(
    DelegationPlanService,
    Effect.gen(function* () {
      const handoff = yield* HandoffService;
      const garden = yield* GardenService;
      const evidence = yield* EvidenceService;
      const base = makeDocBackedDelegationPlan({
        handoff,
        garden,
        evidence,
        loadDoc: sqliteLoadDoc,
        loadAllDocs: sqliteLoadAllDocs,
        saveDoc: sqliteSaveDoc,
        deleteDoc: sqliteDeleteDoc,
        atomic: withSqliteTransaction,
      });
      return base;
    }),
  ),
  // Satisfy the plan runner's handoff/garden/evidence needs internally
  // so the offline bundle keeps never-requirements.
  Layer.mergeAll(HandoffSqliteLive, GardenSqliteLive, EvidenceSqliteLive),
);
