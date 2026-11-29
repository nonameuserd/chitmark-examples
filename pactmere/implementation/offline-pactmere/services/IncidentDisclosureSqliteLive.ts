import { Effect, Layer } from "effect";
import { desc, eq, lt } from "drizzle-orm";
import {
  IncidentDisclosureService,
  makeMemoryIncidentDisclosure,
} from "../../src/services/IncidentDisclosureService";
import type { IncidentDisclosureRepo } from "../../src/services/IncidentDisclosureService";
import { incidentDisclosures } from "../db/schema-sqlite";
import { requireSqliteDb, trySqlite } from "../db/store";
import type {
  IncidentDisclosure,
  IncidentDisclosureAcknowledgeInput,
  IncidentDisclosureCreateInput,
  IncidentDisclosureDeliveryInput,
} from "../../src/domain/IncidentDisclosure";
import { IncidentDisclosure as IncidentDisclosureClass } from "../../src/domain/IncidentDisclosure";

const toRow = (incident: IncidentDisclosure) => ({
  id: incident.id,
  taskIdHash: incident.taskIdHash,
  policyReceiptHashes: JSON.stringify(incident.policyReceiptHashes),
  occurredAt: incident.occurredAt,
  detectedAt: incident.detectedAt,
  affectedHostClass: incident.affectedHostClass,
  attemptedActionCategory: incident.attemptedActionCategory,
  dataClassification: incident.dataClassification,
  containmentResult: incident.containmentResult,
  summary: incident.summary,
  escalationStatus: incident.escalationStatus,
  contactRoute: incident.contactRoute ?? null,
  bundleHash: incident.bundleHash,
  status: incident.status,
  acknowledgement: incident.acknowledgement,
  externalWriteId: incident.externalWriteId ?? null,
  deliveryReceiptHash: incident.deliveryReceiptHash ?? null,
  acknowledgedAt: incident.acknowledgedAt ?? null,
  createdAt: incident.createdAt,
  expiresAt: incident.expiresAt,
});

const fromRow = (row: typeof incidentDisclosures.$inferSelect): IncidentDisclosure =>
  new IncidentDisclosureClass({
    id: row.id,
    taskIdHash: row.taskIdHash,
    policyReceiptHashes: JSON.parse(row.policyReceiptHashes) as ReadonlyArray<string>,
    occurredAt: row.occurredAt,
    detectedAt: row.detectedAt,
    affectedHostClass: row.affectedHostClass,
    attemptedActionCategory:
      row.attemptedActionCategory as IncidentDisclosure["attemptedActionCategory"],
    dataClassification:
      row.dataClassification as IncidentDisclosure["dataClassification"],
    containmentResult: row.containmentResult as IncidentDisclosure["containmentResult"],
    summary: row.summary,
    escalationStatus: row.escalationStatus,
    ...(row.contactRoute ? { contactRoute: row.contactRoute } : {}),
    bundleHash: row.bundleHash,
    status: row.status as IncidentDisclosure["status"],
    acknowledgement: row.acknowledgement as IncidentDisclosure["acknowledgement"],
    ...(row.externalWriteId ? { externalWriteId: row.externalWriteId } : {}),
    ...(row.deliveryReceiptHash ? { deliveryReceiptHash: row.deliveryReceiptHash } : {}),
    ...(row.acknowledgedAt ? { acknowledgedAt: row.acknowledgedAt } : {}),
    createdAt: row.createdAt,
    expiresAt: row.expiresAt,
  });

const mirror = (incident: IncidentDisclosure) =>
  Effect.gen(function* () {
    const db = yield* requireSqliteDb();
    yield* trySqlite<unknown>(
      () =>
        db
          .insert(incidentDisclosures)
          .values(toRow(incident))
          .onConflictDoUpdate({
            target: incidentDisclosures.id,
            set: {
              status: incident.status,
              acknowledgement: incident.acknowledgement,
              externalWriteId: incident.externalWriteId ?? null,
              deliveryReceiptHash: incident.deliveryReceiptHash ?? null,
              acknowledgedAt: incident.acknowledgedAt ?? null,
              expiresAt: incident.expiresAt,
            },
          })
          .run(),
      "Failed to mirror incident disclosure",
    );
  });

/** SQLite implementation keeps the same domain gates and mirrors every transition. */
const makeSqliteIncidentDisclosure = (): IncidentDisclosureRepo => {
  const memory = makeMemoryIncidentDisclosure();
  return {
    create: (input: IncidentDisclosureCreateInput) =>
      Effect.gen(function* () {
        const incident = yield* memory.create(input);
        yield* mirror(incident);
        return incident;
      }),
    proposeDelivery: (input: IncidentDisclosureDeliveryInput) =>
      Effect.gen(function* () {
        const result = yield* memory.proposeDelivery(input);
        yield* mirror(result.disclosure);
        return result;
      }),
    acknowledge: (input: IncidentDisclosureAcknowledgeInput) =>
      Effect.gen(function* () {
        const incident = yield* memory.acknowledge(input);
        yield* mirror(incident);
        return incident;
      }),
    get: (id) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<Array<typeof incidentDisclosures.$inferSelect>>(
          () =>
            db
              .select()
              .from(incidentDisclosures)
              .where(eq(incidentDisclosures.id, id))
              .limit(1)
              .all(),
          "Failed to get incident disclosure",
        );
        const row = rows[0];
        if (!row) return yield* memory.get(id);
        const incident = fromRow(row);
        if (incident.expiresAt.getTime() <= Date.now()) {
          return yield* memory.get(id);
        }
        return incident;
      }),
    list: () =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<Array<typeof incidentDisclosures.$inferSelect>>(
          () =>
            db
              .select()
              .from(incidentDisclosures)
              .orderBy(desc(incidentDisclosures.createdAt))
              .limit(100)
              .all(),
          "Failed to list incident disclosures",
        );
        return rows.filter((row) => row.expiresAt.getTime() > Date.now()).map(fromRow);
      }),
    purgeExpired: () =>
      Effect.gen(function* () {
        const purged = yield* memory.purgeExpired();
        const db = yield* requireSqliteDb();
        const expired = yield* trySqlite<Array<{ id: string }>>(
          () =>
            db
              .select({ id: incidentDisclosures.id })
              .from(incidentDisclosures)
              .where(lt(incidentDisclosures.expiresAt, new Date()))
              .all(),
          "Failed to inspect incident disclosures",
        );
        yield* trySqlite<unknown>(
          () =>
            db
              .delete(incidentDisclosures)
              .where(lt(incidentDisclosures.expiresAt, new Date()))
              .run(),
          "Failed to purge incident disclosures",
        );
        return Math.max(purged, expired.length);
      }),
  };
};

export const IncidentDisclosureSqliteLive = Layer.succeed(
  IncidentDisclosureService,
  makeSqliteIncidentDisclosure(),
);
