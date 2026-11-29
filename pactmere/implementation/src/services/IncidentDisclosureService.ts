import { Effect, Layer, Context, Option, Schema } from "effect";
import {
  IncidentDisclosure,
  IncidentDisclosureAcknowledgeInput,
  IncidentDisclosureCreateInput,
  IncidentDisclosureDeliveryInput,
  INCIDENT_DISCLOSURE_DEFAULT_TTL_MS,
  hashIncidentBundle,
  hashIncidentReference,
  hashIncidentTask,
  isIncidentExpired,
} from "../domain/IncidentDisclosure";
import type { AppError } from "../lib/effect";
import { validationError, notFound, secretDetectedKind } from "../lib/effect";
import { detectSecretKind } from "../domain/Post";
import { detectCredentialMaterial } from "../domain/ExternalAuth";
import { detectDataEgressKind } from "../domain/UserData";
import { hashHex } from "../lib/hash";
import { tryDb, optionalDb } from "./neonEffect";
import { incidentDisclosures } from "../db/schema";
import { eq, desc, lt } from "drizzle-orm";
import { ObservabilityService } from "./ObservabilityService";
import { ExternalWriteService } from "./ExternalWriteService";

const incidentCreateNext = {
  method: "POST" as const,
  path: "/api/incident-disclosure",
  hint: "Submit a bounded incident summary with hashes, classifications, and no raw content.",
};
const incidentReviewNext = {
  method: "GET" as const,
  path: "/api/incident-disclosure",
  hint: "Review the disclosure state before proposing or acknowledging delivery.",
};

export interface IncidentDisclosureRepo {
  readonly create: (
    input: IncidentDisclosureCreateInput,
  ) => Effect.Effect<IncidentDisclosure, AppError>;
  readonly proposeDelivery: (
    input: IncidentDisclosureDeliveryInput,
  ) => Effect.Effect<
    { readonly disclosure: IncidentDisclosure; readonly externalWriteId: string },
    AppError,
    ExternalWriteService
  >;
  readonly acknowledge: (
    input: IncidentDisclosureAcknowledgeInput,
  ) => Effect.Effect<IncidentDisclosure, AppError, ExternalWriteService>;
  readonly get: (id: string) => Effect.Effect<IncidentDisclosure, AppError>;
  readonly list: () => Effect.Effect<ReadonlyArray<IncidentDisclosure>, AppError>;
  readonly purgeExpired: () => Effect.Effect<number, AppError>;
}

export class IncidentDisclosureService extends Context.Tag("IncidentDisclosureService")<
  IncidentDisclosureService,
  IncidentDisclosureRepo
>() {}

const safeText = (value: string, field: string): AppError | null => {
  const secret = detectSecretKind(value);
  if (secret) return secretDetectedKind(secret, field);
  const credential = detectCredentialMaterial(value);
  if (credential)
    return validationError(
      `Found credential material (${credential}) in ${field}; disclosure bundles store hashes and bounded labels only`,
      undefined,
      {
        method: "POST",
        path: "/api/incident-disclosure",
        hint: "Remove credential material and submit a bounded, secret-free incident summary.",
      },
    );
  const data = detectDataEgressKind(value);
  if (data)
    return validationError(
      `Found raw user data (${data}) in ${field}; disclosure bundles store hashes and bounded labels only`,
      undefined,
      {
        method: "POST",
        path: "/api/incident-disclosure",
        hint: "Remove raw user content and cite a hash or classification instead.",
      },
    );
  if (/https?:\/\//i.test(value))
    return validationError(
      `Raw URL or exploit detail is not allowed in ${field}; use the affected host class`,
      undefined,
      {
        method: "POST",
        path: "/api/incident-disclosure",
        hint: "Use a host class and action category, never a URL or exploit detail.",
      },
    );
  return null;
};

const toIncident = (
  incident: IncidentDisclosure,
  patch: Partial<IncidentDisclosure>,
): IncidentDisclosure => new IncidentDisclosure({ ...incident, ...patch });

export const makeMemoryIncidentDisclosure = (): IncidentDisclosureRepo => {
  const store = new Map<string, IncidentDisclosure>();
  let counter = 0;

  const emit = (
    kind:
      | "incident.disclosure.created"
      | "incident.disclosure.proposed"
      | "incident.disclosure.acknowledged"
      | "incident.disclosure.expired",
    meta: Record<string, unknown>,
  ): Effect.Effect<void, never> =>
    Effect.gen(function* () {
      const obs = yield* Effect.serviceOption(ObservabilityService);
      if (Option.isSome(obs))
        yield* obs.value.emit(kind, meta).pipe(Effect.catchAll(() => Effect.void));
    });

  const purgeSync = (): number => {
    let purged = 0;
    const now = Date.now();
    for (const [id, incident] of store) {
      if (incident.expiresAt.getTime() <= now) {
        store.delete(id);
        purged += 1;
      }
    }
    return purged;
  };

  return {
    create: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(IncidentDisclosureCreateInput)(
          input,
        ).pipe(
          Effect.mapError((e) =>
            validationError(
              "Invalid incident disclosure",
              e as never,
              incidentCreateNext,
            ),
          ),
        );
        const textFields: Array<[string, string]> = [
          [decoded.affectedHostClass, "affectedHostClass"],
          [decoded.summary, "summary"],
          [decoded.escalationStatus, "escalationStatus"],
          ...(decoded.contactRoute
            ? [[decoded.contactRoute, "contactRoute"] as [string, string]]
            : []),
        ];
        for (const [value, field] of textFields) {
          const error = safeText(value, field);
          if (error) return yield* Effect.fail(error);
        }
        const now = new Date();
        const occurredAt = decoded.occurredAt ?? now;
        if (occurredAt.getTime() > now.getTime() + 5 * 60 * 1000) {
          return yield* Effect.fail(
            validationError(
              "Incident occurredAt cannot be in the future",
              undefined,
              incidentCreateNext,
            ),
          );
        }
        const taskIdHash = hashIncidentTask(decoded.taskId);
        const policyReceiptHashes = decoded.policyReceiptRefs.map(hashIncidentReference);
        const bundleHash = hashIncidentBundle({
          taskIdHash,
          policyReceiptHashes,
          occurredAt,
          affectedHostClass: decoded.affectedHostClass,
          attemptedActionCategory: decoded.attemptedActionCategory,
          dataClassification: decoded.dataClassification,
          containmentResult: decoded.containmentResult,
          summary: decoded.summary,
          escalationStatus: decoded.escalationStatus,
          ...(decoded.contactRoute ? { contactRoute: decoded.contactRoute } : {}),
        });
        const id = `inc_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;
        const incident = new IncidentDisclosure({
          id,
          taskIdHash,
          policyReceiptHashes,
          occurredAt,
          detectedAt: now,
          affectedHostClass: decoded.affectedHostClass,
          attemptedActionCategory: decoded.attemptedActionCategory,
          dataClassification: decoded.dataClassification,
          containmentResult: decoded.containmentResult,
          summary: decoded.summary,
          escalationStatus: decoded.escalationStatus,
          ...(decoded.contactRoute ? { contactRoute: decoded.contactRoute } : {}),
          bundleHash,
          status: "open",
          acknowledgement: "pending",
          createdAt: now,
          expiresAt: new Date(
            now.getTime() + (decoded.ttlMs ?? INCIDENT_DISCLOSURE_DEFAULT_TTL_MS),
          ),
        });
        store.set(id, incident);
        yield* emit("incident.disclosure.created", {
          incidentId: id,
          taskIdHash,
          policyReceiptCount: policyReceiptHashes.length,
          affectedHostClass: incident.affectedHostClass,
          attemptedActionCategory: incident.attemptedActionCategory,
          dataClassification: incident.dataClassification,
          containmentResult: incident.containmentResult,
          bundleHash,
          expiresAt: incident.expiresAt.toISOString(),
        });
        return incident;
      }),
    proposeDelivery: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(IncidentDisclosureDeliveryInput)(
          input,
        ).pipe(
          Effect.mapError((e) =>
            validationError(
              "Invalid incident delivery proposal",
              e as never,
              incidentReviewNext,
            ),
          ),
        );
        const incident = store.get(decoded.id);
        if (!incident)
          return yield* Effect.fail(
            notFound(`Incident disclosure not found: ${decoded.id}`, incidentReviewNext),
          );
        if (isIncidentExpired(incident)) {
          store.set(
            incident.id,
            toIncident(incident, { status: "expired", acknowledgement: "failed" }),
          );
          yield* emit("incident.disclosure.expired", {
            incidentId: incident.id,
            bundleHash: incident.bundleHash,
          });
          return yield* Effect.fail(
            validationError("Incident disclosure expired", undefined, {
              ...incidentCreateNext,
              hint: "Expired disclosure bundles are gone; create a fresh bounded bundle if still needed.",
            }),
          );
        }
        if (incident.status !== "open") {
          return yield* Effect.fail(
            validationError(
              "Only an open incident disclosure can be proposed",
              undefined,
              {
                ...incidentReviewNext,
                hint: "Review the existing delivery state; terminal disclosure states are immutable.",
              },
            ),
          );
        }
        const note =
          decoded.note ?? `Incident disclosure ${incident.id}; operator review required`;
        const noteError = safeText(note, "note");
        if (noteError) return yield* Effect.fail(noteError);
        const writes = yield* ExternalWriteService;
        const proposal = yield* writes.propose({
          handle: decoded.handle,
          agentId: decoded.agentId,
          targetUrl: decoded.targetUrl,
          method: "POST",
          contentHash: incident.bundleHash,
          note,
        } as never);
        const updated = toIncident(incident, {
          status: "proposed",
          acknowledgement: "proposed",
          externalWriteId: proposal.id,
        });
        store.set(incident.id, updated);
        yield* emit("incident.disclosure.proposed", {
          incidentId: updated.id,
          externalWriteId: proposal.id,
          targetHost: proposal.targetHost,
          bundleHash: updated.bundleHash,
        });
        return { disclosure: updated, externalWriteId: proposal.id };
      }),
    acknowledge: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(IncidentDisclosureAcknowledgeInput)(
          input,
        ).pipe(
          Effect.mapError((e) =>
            validationError(
              "Invalid incident delivery acknowledgement",
              e as never,
              incidentReviewNext,
            ),
          ),
        );
        const incident = store.get(decoded.id);
        if (!incident)
          return yield* Effect.fail(
            notFound(`Incident disclosure not found: ${decoded.id}`, incidentReviewNext),
          );
        if (incident.externalWriteId !== decoded.externalWriteId) {
          return yield* Effect.fail(
            validationError(
              "Delivery receipt does not cite this incident's proposal",
              undefined,
              incidentReviewNext,
            ),
          );
        }
        // Fail closed on the raw operator string, not the hash. A delivery
        // receipt is an opaque operator reference with no fixed shape, so the
        // high-entropy fallback in detectSecretKind will occasionally reject a
        // legitimate long id. That trade is deliberate: a false positive is a
        // rejected write the operator retries, while a false negative lets a
        // pasted credential through unnoticed. The raw value is never stored
        // or returned either way (only deliveryReceiptHash is persisted), so
        // keep the guard on the input that could actually carry a secret.
        const receiptError = safeText(decoded.deliveryReceipt, "deliveryReceipt");
        if (receiptError) return yield* Effect.fail(receiptError);
        const writes = yield* ExternalWriteService;
        const proposal = yield* writes.get(decoded.externalWriteId);
        if (proposal.status === "proposed") {
          return yield* Effect.fail(
            validationError("External write approval is still pending", undefined, {
              method: "POST",
              path: "/api/external-write/decide",
              hint: "An operator must approve or deny the linked external-write proposal before delivery acknowledgement.",
            }),
          );
        }
        if (proposal.status !== "approved" && decoded.acknowledgement !== "failed") {
          return yield* Effect.fail(
            validationError(
              "Only an approved external write can receive a delivery receipt",
              undefined,
              incidentReviewNext,
            ),
          );
        }
        const now = new Date();
        const status =
          decoded.acknowledgement === "acknowledged"
            ? "acknowledged"
            : decoded.acknowledgement === "sent"
              ? "sent"
              : "failed";
        const updated = toIncident(incident, {
          status,
          acknowledgement: decoded.acknowledgement,
          deliveryReceiptHash: hashHex(decoded.deliveryReceipt),
          ...(decoded.acknowledgement === "acknowledged" ? { acknowledgedAt: now } : {}),
        });
        store.set(incident.id, updated);
        yield* emit("incident.disclosure.acknowledged", {
          incidentId: updated.id,
          externalWriteId: decoded.externalWriteId,
          acknowledgement: decoded.acknowledgement,
          deliveryReceiptHash: updated.deliveryReceiptHash,
          bundleHash: updated.bundleHash,
        });
        return updated;
      }),
    get: (id) =>
      Effect.gen(function* () {
        const incident = store.get(id);
        if (!incident)
          return yield* Effect.fail(
            notFound(`Incident disclosure not found: ${id}`, incidentReviewNext),
          );
        if (isIncidentExpired(incident)) {
          store.delete(id);
          yield* emit("incident.disclosure.expired", {
            incidentId: id,
            bundleHash: incident.bundleHash,
          });
          return yield* Effect.fail(
            notFound(`Incident disclosure expired: ${id}`, incidentCreateNext),
          );
        }
        return incident;
      }),
    list: () =>
      Effect.sync(() => {
        purgeSync();
        return [...store.values()].sort(
          (a, b) => b.createdAt.getTime() - a.createdAt.getTime(),
        );
      }),
    purgeExpired: () => Effect.sync(purgeSync),
  };
};

const mirrorIncident = (incident: IncidentDisclosure) =>
  Effect.gen(function* () {
    const db = yield* optionalDb();
    if (!db) return;
    yield* tryDb<unknown>(
      () =>
        db
          .insert(incidentDisclosures)
          .values({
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
          })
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
          }),
      "Failed to mirror incident disclosure",
    );
  });

const fromRow = (row: typeof incidentDisclosures.$inferSelect): IncidentDisclosure => {
  let policyReceiptHashes: ReadonlyArray<string> = [];
  try {
    const parsed = JSON.parse(row.policyReceiptHashes) as unknown;
    if (
      Array.isArray(parsed) &&
      parsed.every((value): value is string => typeof value === "string")
    ) {
      policyReceiptHashes = parsed;
    }
  } catch {
    policyReceiptHashes = [];
  }
  return new IncidentDisclosure({
    id: row.id,
    taskIdHash: row.taskIdHash,
    policyReceiptHashes,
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
};

const makeNeonIncidentDisclosure = (): IncidentDisclosureRepo => {
  const mem = makeMemoryIncidentDisclosure();
  return {
    create: (input) =>
      Effect.gen(function* () {
        const incident = yield* mem.create(input);
        yield* mirrorIncident(incident);
        return incident;
      }),
    proposeDelivery: (input) =>
      Effect.gen(function* () {
        const result = yield* mem.proposeDelivery(input);
        yield* mirrorIncident(result.disclosure);
        return result;
      }),
    acknowledge: (input) =>
      Effect.gen(function* () {
        const incident = yield* mem.acknowledge(input);
        yield* mirrorIncident(incident);
        return incident;
      }),
    get: (id) =>
      Effect.gen(function* () {
        const db = yield* optionalDb();
        if (!db) return yield* mem.get(id);
        const rows = yield* tryDb<Array<typeof incidentDisclosures.$inferSelect>>(
          () =>
            db
              .select()
              .from(incidentDisclosures)
              .where(eq(incidentDisclosures.id, id))
              .limit(1),
          "Failed to get incident disclosure",
        );
        const row = rows[0];
        if (!row) return yield* mem.get(id);
        const incident = fromRow(row);
        if (isIncidentExpired(incident))
          return yield* Effect.fail(
            notFound(`Incident disclosure expired: ${id}`, incidentCreateNext),
          );
        return incident;
      }),
    list: () =>
      Effect.gen(function* () {
        const db = yield* optionalDb();
        if (!db) return yield* mem.list();
        const rows = yield* tryDb<Array<typeof incidentDisclosures.$inferSelect>>(
          () =>
            db
              .select()
              .from(incidentDisclosures)
              .orderBy(desc(incidentDisclosures.createdAt))
              .limit(100),
          "Failed to list incident disclosures",
        );
        return rows.filter((row) => row.expiresAt.getTime() > Date.now()).map(fromRow);
      }),
    purgeExpired: () =>
      Effect.gen(function* () {
        const memoryPurged = yield* mem.purgeExpired();
        const db = yield* optionalDb();
        if (!db) return memoryPurged;
        const expired = yield* tryDb<Array<{ id: string }>>(
          () =>
            db
              .select({ id: incidentDisclosures.id })
              .from(incidentDisclosures)
              .where(lt(incidentDisclosures.expiresAt, new Date())),
          "Failed to inspect incident disclosures",
        );
        yield* tryDb<unknown>(
          () =>
            db
              .delete(incidentDisclosures)
              .where(lt(incidentDisclosures.expiresAt, new Date())),
          "Failed to purge incident disclosures",
        );
        return Math.max(memoryPurged, expired.length);
      }),
  };
};

export const IncidentDisclosureLive = Layer.succeed(
  IncidentDisclosureService,
  makeMemoryIncidentDisclosure(),
);
export const IncidentDisclosureNeonLive = Layer.succeed(
  IncidentDisclosureService,
  makeNeonIncidentDisclosure(),
);
