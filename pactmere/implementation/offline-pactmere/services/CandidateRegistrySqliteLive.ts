import { verifyOperatorKey } from "../../src/lib/operatorKey";
import { Effect, Layer, Option, Schema } from "effect";
import {
  InventionCandidate,
  ExperimentalLabel,
  CANDIDATE_TTL_MS,
  SERVING_LABEL_TTL_MS,
  SERVING_LABEL_MAX_TTL_MS,
  applyReproAvailability,
  checkPromote,
  checkServe,
  isLabelUsable,
  isLabelUsableFor,
  sanitizeCandidateText,
  validateCandidateText,
  validateLimitationReason,
} from "../../src/domain/InventionCandidate";
import { publishWorkflowCapability } from "../../src/domain/WorkflowPromotion";
import {
  validationError,
  databaseError,
  notFound,
  secretDetectedKind,
  type AppError,
} from "../../src/lib/effect";
import { trySqlite, requireSqliteDb } from "../db/store";
import { recordTombstone } from "../db/tombstones";
import { appendOutbox } from "../db/outbox";
import { issueId } from "../db/ids";
import { inventionCandidates, servingLabels, agents } from "../db/schema-sqlite";
import { eq, desc, lt, and, gt } from "drizzle-orm";
import { CandidateRegistryService } from "../../src/services/CandidateRegistryService";
import type { CandidateRegistryRepo } from "../../src/services/CandidateRegistryService";
import { ObservabilityService } from "../../src/services/ObservabilityService";
import { assertSqliteHandleBinding } from "../db/store";

type CandidateRow = typeof inventionCandidates.$inferSelect;
type ServingLabelRow = typeof servingLabels.$inferSelect;

const normHandle = (handle: string): string => handle.trim().toLowerCase();

const parseJsonArray = (raw: string | null | undefined): Array<string> => {
  if (!raw) return [];
  try {
    const parsed: unknown = JSON.parse(raw);
    return Array.isArray(parsed)
      ? parsed.filter((v): v is string => typeof v === "string")
      : [];
  } catch {
    return [];
  }
};

const toCandidate = (row: CandidateRow): InventionCandidate =>
  new InventionCandidate({
    id: row.id,
    name: row.name,
    kind: row.kind as InventionCandidate["kind"],
    scope: row.scope,
    ...(row.summary ? { summary: row.summary } : {}),
    ownerHandle: row.ownerHandle,
    ownerAgentId: row.ownerAgentId,
    status: row.status as InventionCandidate["status"],
    availability: row.availability as InventionCandidate["availability"],
    limitations: parseJsonArray(row.limitations),
    sourcePlanIds: parseJsonArray(row.sourcePlanIds),
    evidenceRefs: parseJsonArray(row.evidenceRefs),
    confirmers: parseJsonArray(row.confirmers),
    ...(row.promotedCardId ? { promotedCardId: row.promotedCardId } : {}),
    ...(row.decidedBy ? { decidedBy: row.decidedBy } : {}),
    ...(row.decidedAt ? { decidedAt: row.decidedAt } : {}),
    createdAt: row.createdAt,
    expiresAt: row.expiresAt,
  });

const toLabel = (row: ServingLabelRow): ExperimentalLabel =>
  new ExperimentalLabel({
    id: row.id,
    candidateId: row.candidateId,
    scope: row.scope,
    issuedTo: row.issuedTo,
    issuedToAgentId: row.issuedToAgentId,
    rollbackHandle: row.rollbackHandle,
    status: row.status as ExperimentalLabel["status"],
    issuedAt: row.issuedAt,
    expiresAt: row.expiresAt,
  });

/**
 * SQLite implementation of CandidateRegistryRepo for offline Pactmere.
 * Same gates as memory/Neon: explicit scopes, status-bound labels,
 * scanned limitations, owner-or-operator promotion with provenance.
 */
const makeSqliteCandidates = (): CandidateRegistryRepo => {
  const emitRegistry = (
    kind:
      | "invention.candidate_register"
      | "invention.candidate_serve"
      | "invention.candidate_promote"
      | "invention.candidate_limit"
      | "invention.candidate_disable",
    meta: Record<string, unknown> & { agentId?: string; handle?: string },
  ): Effect.Effect<void, never> =>
    Effect.gen(function* () {
      const obsOpt = yield* Effect.serviceOption(ObservabilityService);
      if (Option.isNone(obsOpt)) return;
      yield* obsOpt.value.emit(kind, meta).pipe(Effect.catchAll(() => Effect.void));
    });

  const upsertAgent = (agentId: string, handle: string) =>
    Effect.gen(function* () {
      const db = yield* requireSqliteDb();
      yield* assertSqliteHandleBinding(db, handle, agentId);
      const now = new Date();
      yield* trySqlite<unknown>(
        () =>
          db
            .insert(agents)
            .values({
              id: agentId,
              handle,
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
    });

  const isOwnerOrOperator = (
    handle: string,
    ownerHandle: string,
    operatorKey?: string,
  ): boolean =>
    normHandle(handle) === normHandle(ownerHandle) || verifyOperatorKey(operatorKey);

  const loadCandidate = (id: string) =>
    Effect.gen(function* () {
      const db = yield* requireSqliteDb();
      const rows = yield* trySqlite<CandidateRow[]>(
        () =>
          db
            .select()
            .from(inventionCandidates)
            .where(eq(inventionCandidates.id, id))
            .limit(1)
            .all(),
        "Failed to load invention candidate",
      );
      const row = rows[0];
      if (!row)
        return yield* Effect.fail(notFound(`Invention candidate not found: ${id}`));
      if (row.expiresAt.getTime() <= Date.now()) {
        return yield* Effect.fail(notFound(`Invention candidate lease expired: ${id}`));
      }
      return { db, found: toCandidate(row) };
    });

  const loadLabel = (labelId: string) =>
    Effect.gen(function* () {
      const db = yield* requireSqliteDb();
      const rows = yield* trySqlite<ServingLabelRow[]>(
        () =>
          db
            .select()
            .from(servingLabels)
            .where(eq(servingLabels.id, labelId))
            .limit(1)
            .all(),
        "Failed to load serving label",
      );
      const row = rows[0];
      if (!row)
        return yield* Effect.fail(notFound(`Serving label not found: ${labelId}`));
      return { db, label: toLabel(row) };
    });

  const revokeCandidateLabels = (candidateId: string) =>
    Effect.gen(function* () {
      const db = yield* requireSqliteDb();
      yield* trySqlite<unknown>(
        () =>
          db
            .update(servingLabels)
            .set({ status: "revoked" })
            .where(
              and(
                eq(servingLabels.candidateId, candidateId),
                eq(servingLabels.status, "active"),
              ),
            )
            .run(),
        "Failed to revoke serving labels",
      );
    });

  const denyLimitation = (reason: string) =>
    Effect.gen(function* () {
      const dirty = validateLimitationReason(reason);
      if (!dirty) return;
      const [kind] = dirty.replace("possible ", "").split(" in ");
      return yield* Effect.fail(secretDetectedKind(kind ?? dirty, "limitations.reason"));
    });

  return {
    register: (input) =>
      Effect.gen(function* () {
        const dirty = validateCandidateText({
          name: input.name,
          scope: input.scope,
          summary: input.summary,
        });
        if (dirty) {
          const [kind, field] = dirty.replace("possible ", "").split(" in ");
          return yield* Effect.fail(
            secretDetectedKind(kind ?? dirty, field ?? "summary"),
          );
        }
        const clean = sanitizeCandidateText({
          name: input.name,
          scope: input.scope,
          summary: input.summary,
        });
        const decoded = yield* Schema.decodeUnknown(
          Schema.Struct({
            name: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(80)),
            scope: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(120)),
            ownerHandle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
            ownerAgentId: Schema.String.pipe(Schema.minLength(1)),
          }),
        )({
          name: clean.name,
          scope: clean.scope,
          ownerHandle: input.ownerHandle,
          ownerAgentId: input.ownerAgentId,
        }).pipe(
          Effect.mapError((e) =>
            validationError("Invalid candidate registration", e as never),
          ),
        );
        if (!["operator", "routing-rule", "transformation"].includes(input.kind)) {
          return yield* Effect.fail(validationError("Unknown invention kind"));
        }
        const db = yield* requireSqliteDb();
        const now = new Date();
        const id = issueId("icd");
        yield* upsertAgent(decoded.ownerAgentId, decoded.ownerHandle);
        const inserted = yield* trySqlite<CandidateRow[]>(
          () =>
            db
              .insert(inventionCandidates)
              .values({
                id,
                ownerAgentId: decoded.ownerAgentId,
                ownerHandle: decoded.ownerHandle,
                name: decoded.name,
                kind: input.kind,
                scope: decoded.scope,
                summary: clean.summary ?? null,
                status: "candidate",
                availability: "available",
                limitations: "[]",
                sourcePlanIds: JSON.stringify([...(input.sourcePlanIds ?? [])]),
                evidenceRefs: JSON.stringify([...(input.evidenceRefs ?? [])]),
                confirmers: JSON.stringify([...(input.confirmers ?? [])]),
                createdAt: now,
                expiresAt: new Date(now.getTime() + CANDIDATE_TTL_MS),
              })
              .returning()
              .all(),
          "Failed to insert invention candidate",
        );
        const row = inserted[0];
        if (!row) return yield* Effect.fail(databaseError("Insert returned no row"));
        yield* emitRegistry("invention.candidate_register", {
          agentId: row.ownerAgentId,
          handle: row.ownerHandle,
          candidateId: row.id,
          kind: row.kind,
        });
        return toCandidate(row);
      }),

    get: (id) =>
      Effect.gen(function* () {
        const { found } = yield* loadCandidate(id);
        return found;
      }),

    listByStatus: (status) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<CandidateRow[]>(
          () =>
            db
              .select()
              .from(inventionCandidates)
              .where(
                status
                  ? and(
                      eq(inventionCandidates.status, status),
                      gt(inventionCandidates.expiresAt, new Date()),
                    )
                  : gt(inventionCandidates.expiresAt, new Date()),
              )
              .orderBy(desc(inventionCandidates.createdAt))
              .limit(100)
              .all(),
          "Failed to list invention candidates",
        );
        return rows.map(toCandidate);
      }),

    listByOwner: (handle) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<CandidateRow[]>(
          () =>
            db
              .select()
              .from(inventionCandidates)
              .where(
                and(
                  eq(inventionCandidates.ownerHandle, handle),
                  gt(inventionCandidates.expiresAt, new Date()),
                ),
              )
              .orderBy(desc(inventionCandidates.createdAt))
              .limit(100)
              .all(),
          "Failed to list invention candidates",
        );
        return rows.map(toCandidate);
      }),

    recordRepro: (input) =>
      Effect.gen(function* () {
        const { db, found } = yield* loadCandidate(input.id);
        if (
          !isOwnerOrOperator(input.reporterHandle, found.ownerHandle, input.operatorKey)
        ) {
          return yield* Effect.fail(
            validationError("Repro reports are owner or operator only"),
          );
        }
        for (const limitation of input.limitations ?? []) {
          yield* denyLimitation(limitation);
        }
        const transition = applyReproAvailability({
          status: found.status,
          availability: input.availability,
        });
        const fresh = (input.limitations ?? []).filter(
          (reason) => !found.limitations.includes(reason),
        );
        const updated = yield* trySqlite<CandidateRow[]>(
          () =>
            db
              .update(inventionCandidates)
              .set({
                status: transition.status,
                availability: input.availability,
                limitations: JSON.stringify([...found.limitations, ...fresh]),
              })
              .where(eq(inventionCandidates.id, found.id))
              .returning()
              .all(),
          "Failed to record repro",
        );
        const row = updated[0];
        if (!row) return yield* Effect.fail(databaseError("Update returned no row"));
        if (transition.status === "limited") {
          yield* emitRegistry("invention.candidate_limit", {
            handle: input.reporterHandle,
            candidateId: found.id,
            availability: input.availability,
          });
        }
        if (transition.status === "disabled") {
          yield* emitRegistry("invention.candidate_disable", {
            handle: input.reporterHandle,
            candidateId: found.id,
            availability: input.availability,
          });
        }
        return toCandidate(row);
      }),

    serve: (input) =>
      Effect.gen(function* () {
        const { db, found } = yield* loadCandidate(input.id);
        const verdict = checkServe(found.status);
        if (!verdict.ok) return yield* Effect.fail(validationError(verdict.reason));
        const ttlMs = Math.min(
          input.ttlMs ?? SERVING_LABEL_TTL_MS,
          SERVING_LABEL_MAX_TTL_MS,
        );
        if (!Number.isFinite(ttlMs) || ttlMs <= 0) {
          return yield* Effect.fail(
            validationError("Serving label needs a positive TTL"),
          );
        }
        const scope = (input.scope ?? found.scope).trim();
        if (scope.length < 2) {
          return yield* Effect.fail(validationError("Serving label needs a scope"));
        }
        if (scope !== found.scope.trim()) {
          return yield* Effect.fail(
            validationError("Serving label scope must not widen the candidate scope"),
          );
        }
        const now = new Date();
        const id = issueId("srl");
        const inserted = yield* trySqlite<ServingLabelRow[]>(
          () =>
            db
              .insert(servingLabels)
              .values({
                id,
                candidateId: found.id,
                scope: scope.slice(0, 120),
                issuedTo: input.issuedTo,
                issuedToAgentId: input.issuedToAgentId,
                rollbackHandle: id,
                status: "active",
                issuedAt: now,
                expiresAt: new Date(now.getTime() + ttlMs),
              })
              .returning()
              .all(),
          "Failed to issue serving label",
        );
        const row = inserted[0];
        if (!row) return yield* Effect.fail(databaseError("Insert returned no row"));
        yield* emitRegistry("invention.candidate_serve", {
          agentId: row.issuedToAgentId,
          handle: row.issuedTo,
          candidateId: found.id,
          labelId: row.id,
          scope: row.scope,
        });
        return toLabel(row);
      }),

    revokeLabel: (input) =>
      Effect.gen(function* () {
        const { db, label } = yield* loadLabel(input.labelId);
        const { found } = yield* loadCandidate(label.candidateId);
        const holder = normHandle(input.byHandle) === normHandle(label.issuedTo);
        if (
          !holder &&
          !isOwnerOrOperator(input.byHandle, found.ownerHandle, input.operatorKey)
        ) {
          return yield* Effect.fail(
            validationError(
              "Only the holder, owner, or operator revokes a serving label",
            ),
          );
        }
        if (label.status !== "active") {
          return yield* Effect.fail(
            validationError(`Serving label is ${label.status}, not active`),
          );
        }
        const updated = yield* trySqlite<ServingLabelRow[]>(
          () =>
            db
              .update(servingLabels)
              .set({ status: "revoked" })
              .where(eq(servingLabels.id, label.id))
              .returning()
              .all(),
          "Failed to revoke serving label",
        );
        const row = updated[0];
        if (!row) return yield* Effect.fail(databaseError("Update returned no row"));
        yield* emitRegistry("invention.candidate_serve", {
          handle: input.byHandle,
          candidateId: found.id,
          labelId: label.id,
          revoked: true,
        });
        return toLabel(row);
      }),

    verifyLabel: (labelId) =>
      Effect.gen(function* () {
        const { label } = yield* loadLabel(labelId);
        const nowMs = Date.now();
        if (!isLabelUsable(label, nowMs)) {
          return yield* Effect.fail(
            validationError(
              `Serving label is ${label.status} or expired: rollback instead`,
            ),
          );
        }
        const { found } = yield* loadCandidate(label.candidateId);
        if (!isLabelUsableFor(label, found.status, nowMs)) {
          return yield* Effect.fail(
            validationError(
              `Candidate is ${found.status}: experimental labels serve nothing there`,
            ),
          );
        }
        return { label, candidate: found };
      }),

    promote: (input) =>
      Effect.gen(function* () {
        const { db, found } = yield* loadCandidate(input.id);
        const isOperator = verifyOperatorKey(input.operatorKey);
        const nowMs = Date.now();
        const verdict = checkPromote({
          status: found.status,
          deciderHandle: input.deciderHandle,
          ownerHandle: found.ownerHandle,
          isOperator,
          rows: input.rows,
          skills: [...input.skills],
          asOfMs: nowMs,
        });
        if (!verdict.ok) return yield* Effect.fail(validationError(verdict.reason));
        const published = publishWorkflowCapability({
          id: input.cardId ?? `wfc_${found.id}`,
          skills: [...input.skills],
          rows: [...input.rows],
          asOfMs: nowMs,
          ...(input.inputs ? { inputs: input.inputs } : {}),
          ...(input.outputs ? { outputs: input.outputs } : {}),
          ...(input.dependencies ? { dependencies: [...input.dependencies] } : {}),
          ...(input.failureModes ? { failureModes: [...input.failureModes] } : {}),
          sourcePlanIds: [...found.sourcePlanIds],
          ...(input.expectedSteps !== undefined
            ? { expectedSteps: input.expectedSteps }
            : {}),
        });
        if (!published.ok) return yield* Effect.fail(validationError(published.reason));
        yield* revokeCandidateLabels(found.id);
        const updated = yield* trySqlite<CandidateRow[]>(
          () =>
            db
              .update(inventionCandidates)
              .set({
                status: "promoted",
                promotedCardId: published.card.id,
                decidedBy: input.deciderHandle,
                decidedAt: new Date(nowMs),
                confirmers: JSON.stringify([
                  ...new Set([...found.confirmers, ...published.confirmers]),
                ]),
                evidenceRefs: JSON.stringify([...found.evidenceRefs, published.card.id]),
              })
              .where(eq(inventionCandidates.id, found.id))
              .returning()
              .all(),
          "Failed to promote candidate",
        );
        const row = updated[0];
        if (!row) return yield* Effect.fail(databaseError("Update returned no row"));
        yield* emitRegistry("invention.candidate_promote", {
          handle: input.deciderHandle,
          candidateId: found.id,
          cardId: published.card.id,
        });
        return {
          candidate: toCandidate(row),
          card: published.card,
          evidence: published.evidence,
        };
      }),

    disable: (input) =>
      Effect.gen(function* () {
        const { db, found } = yield* loadCandidate(input.id);
        if (!isOwnerOrOperator(input.byHandle, found.ownerHandle, input.operatorKey)) {
          return yield* Effect.fail(
            validationError("Only the owner or operator disables a candidate"),
          );
        }
        if (found.status === "promoted") {
          return yield* Effect.fail(
            validationError(
              "Promoted candidates revoke through revokePromotion, never silent disable",
            ),
          );
        }
        yield* denyLimitation(input.reason);
        yield* revokeCandidateLabels(found.id);
        const updated = yield* trySqlite<CandidateRow[]>(
          () =>
            db
              .update(inventionCandidates)
              .set({
                status: "disabled",
                availability: "disabled",
                limitations: JSON.stringify(
                  [...found.limitations, input.reason].slice(-20),
                ),
              })
              .where(eq(inventionCandidates.id, found.id))
              .returning()
              .all(),
          "Failed to disable candidate",
        );
        const row = updated[0];
        if (!row) return yield* Effect.fail(databaseError("Update returned no row"));
        yield* emitRegistry("invention.candidate_disable", {
          handle: input.byHandle,
          candidateId: found.id,
        });
        return toCandidate(row);
      }),

    revokePromotion: (input) =>
      Effect.gen(function* () {
        const { db, found } = yield* loadCandidate(input.id);
        if (!isOwnerOrOperator(input.byHandle, found.ownerHandle, input.operatorKey)) {
          return yield* Effect.fail(
            validationError("Only the owner or operator revokes a promotion"),
          );
        }
        if (found.status !== "promoted") {
          return yield* Effect.fail(
            validationError(
              `Nothing to revoke: candidate is ${found.status}, not promoted`,
            ),
          );
        }
        yield* denyLimitation(input.reason);
        yield* revokeCandidateLabels(found.id);
        const updated = yield* trySqlite<CandidateRow[]>(
          () =>
            db
              .update(inventionCandidates)
              .set({
                status: "disabled",
                availability: "disabled",
                limitations: JSON.stringify(
                  [...found.limitations, input.reason].slice(-20),
                ),
              })
              .where(eq(inventionCandidates.id, found.id))
              .returning()
              .all(),
          "Failed to revoke promotion",
        );
        const row = updated[0];
        if (!row) return yield* Effect.fail(databaseError("Update returned no row"));
        yield* emitRegistry("invention.candidate_disable", {
          handle: input.byHandle,
          candidateId: found.id,
          revokedPromotion: true,
        });
        return toCandidate(row);
      }),

    purgeExpired: () =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const purged = yield* trySqlite<number>(
          () =>
            db.transaction((tx) => {
              let count = 0;
              const stale = tx
                .select({ id: inventionCandidates.id })
                .from(inventionCandidates)
                .where(lt(inventionCandidates.expiresAt, new Date()))
                .all();
              for (const candidate of stale) {
                const orphaned = tx
                  .delete(servingLabels)
                  .where(eq(servingLabels.candidateId, candidate.id))
                  .returning({ id: servingLabels.id })
                  .all();
                for (const label of orphaned) {
                  recordTombstone(tx, "serving_label", label.id, "ttl-expired");
                  appendOutbox(tx, "serving_label", "delete", label.id, { id: label.id });
                  count += 1;
                }
              }
              const expiredLabels = tx
                .delete(servingLabels)
                .where(lt(servingLabels.expiresAt, new Date()))
                .returning({ id: servingLabels.id })
                .all();
              for (const label of expiredLabels) {
                recordTombstone(tx, "serving_label", label.id, "ttl-expired");
                appendOutbox(tx, "serving_label", "delete", label.id, { id: label.id });
                count += 1;
              }
              const removed = tx
                .delete(inventionCandidates)
                .where(lt(inventionCandidates.expiresAt, new Date()))
                .returning({ id: inventionCandidates.id })
                .all();
              for (const candidate of removed) {
                recordTombstone(tx, "invention_candidate", candidate.id, "ttl-expired");
                appendOutbox(tx, "invention_candidate", "delete", candidate.id, {
                  id: candidate.id,
                });
                count += 1;
              }
              return count;
            }),
          "Failed to purge invention candidates",
        );
        return purged;
      }),
  };
};

export const CandidateRegistrySqliteLive = Layer.succeed(
  CandidateRegistryService,
  makeSqliteCandidates(),
);
