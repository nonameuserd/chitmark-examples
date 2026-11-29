import { verifyOperatorKey } from "../lib/operatorKey";
import { Effect, Layer, Context, Option, Schema } from "effect";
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
  type CandidateRegisterInput,
  type CandidateStatus,
} from "../domain/InventionCandidate";
import type { ReproAvailability } from "../domain/InventionReproduction";
import {
  publishWorkflowCapability,
  type WorkflowOutcomeRow,
} from "../domain/WorkflowPromotion";
import type { WorkflowCapability } from "../domain/DelegationPlan";
import type { CapabilityEvidenceCard } from "../domain/CapabilityEvidence";
import type { LookingSkillTag } from "../domain/Looking";
import type { AppError } from "../lib/effect";
import {
  validationError,
  notFound,
  secretDetectedKind,
  databaseError,
} from "../lib/effect";
import { ObservabilityService } from "./ObservabilityService";
import { requireDb, tryDb } from "./neonEffect";
import { inventionCandidates, servingLabels } from "../db/schema";
import { attestHandleBinding } from "../lib/agentBinding";
import { eq, desc, lt, and, gt } from "drizzle-orm";

// Candidate registry — memory implementation for unit tests plus a
// DB-backed Neon implementation for the API path (fail-closed without
// DATABASE_URL) and a SQLite twin under offline-pactmere. Candidates move
// candidate → available → limited → disabled, with promoted as the
// owner or operator terminal. Serving leases carry an explicit
// experimental label; promotion mints a WorkflowCapability through
// the DP5 gate with provenance preserved. Nothing here writes planner
// policies, NetworkPolicy, grants, or tool registrations.

export interface CandidateRegistryRepo {
  readonly register: (
    input: CandidateRegisterInput,
  ) => Effect.Effect<InventionCandidate, AppError>;
  readonly get: (id: string) => Effect.Effect<InventionCandidate, AppError>;
  readonly listByStatus: (
    status?: CandidateStatus,
  ) => Effect.Effect<ReadonlyArray<InventionCandidate>, AppError>;
  readonly listByOwner: (
    handle: string,
  ) => Effect.Effect<ReadonlyArray<InventionCandidate>, AppError>;
  readonly recordRepro: (input: {
    readonly id: string;
    readonly reporterHandle: string;
    readonly operatorKey?: string;
    readonly availability: ReproAvailability;
    readonly limitations?: ReadonlyArray<string>;
  }) => Effect.Effect<InventionCandidate, AppError>;
  readonly serve: (input: {
    readonly id: string;
    readonly issuedTo: string;
    readonly issuedToAgentId: string;
    readonly scope?: string;
    readonly ttlMs?: number;
  }) => Effect.Effect<ExperimentalLabel, AppError>;
  readonly revokeLabel: (input: {
    readonly labelId: string;
    readonly byHandle: string;
    readonly operatorKey?: string;
  }) => Effect.Effect<ExperimentalLabel, AppError>;
  /**
   * Status-bound label check: reloads the label and its candidate,
   * then enforces label liveness plus candidate servability. Labels
   * never verify on their own row alone: disable, promotion, revoke,
   * and candidate expiry all end usability.
   */
  readonly verifyLabel: (
    labelId: string,
  ) => Effect.Effect<
    { readonly label: ExperimentalLabel; readonly candidate: InventionCandidate },
    AppError
  >;
  readonly promote: (input: {
    readonly id: string;
    readonly deciderHandle: string;
    readonly operatorKey?: string;
    readonly skills: ReadonlyArray<LookingSkillTag>;
    readonly rows: ReadonlyArray<WorkflowOutcomeRow>;
    readonly cardId?: string;
    readonly inputs?: string;
    readonly outputs?: string;
    readonly dependencies?: ReadonlyArray<string>;
    readonly failureModes?: ReadonlyArray<string>;
    readonly expectedSteps?: number;
  }) => Effect.Effect<
    {
      readonly candidate: InventionCandidate;
      readonly card: WorkflowCapability;
      readonly evidence: CapabilityEvidenceCard;
    },
    AppError
  >;
  readonly disable: (input: {
    readonly id: string;
    readonly byHandle: string;
    readonly operatorKey?: string;
    readonly reason: string;
  }) => Effect.Effect<InventionCandidate, AppError>;
  readonly revokePromotion: (input: {
    readonly id: string;
    readonly byHandle: string;
    readonly operatorKey?: string;
    readonly reason: string;
  }) => Effect.Effect<InventionCandidate, AppError>;
  readonly purgeExpired: () => Effect.Effect<number, AppError>;
}

export class CandidateRegistryService extends Context.Tag("CandidateRegistryService")<
  CandidateRegistryService,
  CandidateRegistryRepo
>() {}

const normHandle = (handle: string): string => handle.trim().toLowerCase();

const isOwnerOrOperator = (
  handle: string,
  ownerHandle: string,
  operatorKey?: string,
): boolean =>
  normHandle(handle) === normHandle(ownerHandle) || verifyOperatorKey(operatorKey);

export const makeMemoryCandidateRegistry = (): CandidateRegistryRepo => {
  const candidates = new Map<string, InventionCandidate>();
  const labels = new Map<string, ExperimentalLabel>();
  let counter = 0;

  const nextId = (prefix: string): string =>
    `${prefix}_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;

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

  const loadCandidate = (id: string) =>
    Effect.gen(function* () {
      const found = candidates.get(id);
      if (!found)
        return yield* Effect.fail(notFound(`Invention candidate not found: ${id}`));
      if (found.expiresAt.getTime() <= Date.now()) {
        return yield* Effect.fail(notFound(`Invention candidate lease expired: ${id}`));
      }
      return found;
    });

  const revokeCandidateLabels = (candidateId: string): void => {
    for (const [id, label] of labels) {
      if (label.candidateId === candidateId && label.status === "active") {
        labels.set(id, new ExperimentalLabel({ ...label, status: "revoked" }));
      }
    }
  };

  const setStatus = (
    found: InventionCandidate,
    patch: Partial<InventionCandidate>,
  ): InventionCandidate => {
    const next = new InventionCandidate({ ...found, ...patch });
    candidates.set(found.id, next);
    return next;
  };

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
        const now = new Date();
        const candidate = new InventionCandidate({
          id: nextId("icd"),
          name: decoded.name,
          kind: input.kind,
          scope: decoded.scope,
          ...(clean.summary ? { summary: clean.summary } : {}),
          ownerHandle: decoded.ownerHandle,
          ownerAgentId: decoded.ownerAgentId,
          status: "candidate",
          availability: "available",
          limitations: [],
          sourcePlanIds: [...(input.sourcePlanIds ?? [])],
          evidenceRefs: [...(input.evidenceRefs ?? [])],
          confirmers: [...(input.confirmers ?? [])],
          createdAt: now,
          expiresAt: new Date(now.getTime() + CANDIDATE_TTL_MS),
        });
        candidates.set(candidate.id, candidate);
        yield* emitRegistry("invention.candidate_register", {
          agentId: candidate.ownerAgentId,
          handle: candidate.ownerHandle,
          candidateId: candidate.id,
          kind: candidate.kind,
        });
        return candidate;
      }),

    get: (id) => loadCandidate(id),

    listByStatus: (status) =>
      Effect.sync(() =>
        [...candidates.values()]
          .filter(
            (c) => c.expiresAt.getTime() > Date.now() && (!status || c.status === status),
          )
          .sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime())
          .slice(0, 100),
      ),

    listByOwner: (handle) =>
      Effect.sync(() =>
        [...candidates.values()]
          .filter(
            (c) =>
              c.expiresAt.getTime() > Date.now() &&
              normHandle(c.ownerHandle) === normHandle(handle),
          )
          .sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime())
          .slice(0, 100),
      ),

    recordRepro: (input) =>
      Effect.gen(function* () {
        const found = yield* loadCandidate(input.id);
        if (
          !isOwnerOrOperator(input.reporterHandle, found.ownerHandle, input.operatorKey)
        ) {
          return yield* Effect.fail(
            validationError("Repro reports are owner or operator only"),
          );
        }
        for (const limitation of input.limitations ?? []) {
          const dirty = validateLimitationReason(limitation);
          if (dirty) {
            const [kind] = dirty.replace("possible ", "").split(" in ");
            return yield* Effect.fail(
              secretDetectedKind(kind ?? dirty, "limitations.reason"),
            );
          }
        }
        const transition = applyReproAvailability({
          status: found.status,
          availability: input.availability,
        });
        const fresh = (input.limitations ?? []).filter(
          (reason) => !found.limitations.includes(reason),
        );
        const next = setStatus(found, {
          status: transition.status,
          availability: input.availability,
          limitations: [...found.limitations, ...fresh],
        });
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
        return next;
      }),

    serve: (input) =>
      Effect.gen(function* () {
        const found = yield* loadCandidate(input.id);
        const verdict = checkServe(found.status);
        if (!verdict.ok) return yield* Effect.fail(validationError(verdict.reason));
        if (found.expiresAt.getTime() <= Date.now()) {
          return yield* Effect.fail(validationError("Candidate registration expired"));
        }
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
        const id = nextId("srl");
        const label = new ExperimentalLabel({
          id,
          candidateId: found.id,
          scope: scope.slice(0, 120),
          issuedTo: input.issuedTo,
          issuedToAgentId: input.issuedToAgentId,
          rollbackHandle: id,
          status: "active",
          issuedAt: now,
          expiresAt: new Date(now.getTime() + ttlMs),
        });
        labels.set(id, label);
        yield* emitRegistry("invention.candidate_serve", {
          agentId: input.issuedToAgentId,
          handle: input.issuedTo,
          candidateId: found.id,
          labelId: id,
          scope: label.scope,
        });
        return label;
      }),

    revokeLabel: (input) =>
      Effect.gen(function* () {
        const label = labels.get(input.labelId);
        if (!label) {
          return yield* Effect.fail(
            notFound(`Serving label not found: ${input.labelId}`),
          );
        }
        const found = yield* loadCandidate(label.candidateId);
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
        const revoked = new ExperimentalLabel({ ...label, status: "revoked" });
        labels.set(label.id, revoked);
        yield* emitRegistry("invention.candidate_serve", {
          handle: input.byHandle,
          candidateId: found.id,
          labelId: label.id,
          revoked: true,
        });
        return revoked;
      }),

    verifyLabel: (labelId) =>
      Effect.gen(function* () {
        const label = labels.get(labelId);
        if (!label) {
          return yield* Effect.fail(notFound(`Serving label not found: ${labelId}`));
        }
        const nowMs = Date.now();
        if (!isLabelUsable(label, nowMs)) {
          return yield* Effect.fail(
            validationError(
              `Serving label is ${label.status} or expired: rollback instead`,
            ),
          );
        }
        const found = candidates.get(label.candidateId);
        if (!found || found.expiresAt.getTime() <= nowMs) {
          return yield* Effect.fail(
            validationError(
              "Candidate registration gone or expired: the label dies with it",
            ),
          );
        }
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
        const found = yield* loadCandidate(input.id);
        const isOperator = verifyOperatorKey(input.operatorKey);
        const nowMs = Date.now();
        if (found.expiresAt.getTime() <= nowMs) {
          return yield* Effect.fail(validationError("Candidate registration expired"));
        }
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
        // Promotion ends experiments: labels issued under the candidate
        // scope die with the decision, the card serves from here on.
        revokeCandidateLabels(found.id);
        const next = setStatus(found, {
          status: "promoted",
          promotedCardId: published.card.id,
          decidedBy: input.deciderHandle,
          decidedAt: new Date(nowMs),
          confirmers: [...new Set([...found.confirmers, ...published.confirmers])],
          evidenceRefs: [...found.evidenceRefs, published.card.id],
        });
        yield* emitRegistry("invention.candidate_promote", {
          handle: input.deciderHandle,
          candidateId: found.id,
          cardId: published.card.id,
        });
        return { candidate: next, card: published.card, evidence: published.evidence };
      }),

    disable: (input) =>
      Effect.gen(function* () {
        const found = yield* loadCandidate(input.id);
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
        const dirtyDisable = validateLimitationReason(input.reason);
        if (dirtyDisable) {
          const [kind] = dirtyDisable.replace("possible ", "").split(" in ");
          return yield* Effect.fail(
            secretDetectedKind(kind ?? dirtyDisable, "limitations.reason"),
          );
        }
        const next = setStatus(found, {
          status: "disabled",
          availability: "disabled",
          limitations: [...found.limitations, input.reason].slice(-20),
        });
        revokeCandidateLabels(found.id);
        yield* emitRegistry("invention.candidate_disable", {
          handle: input.byHandle,
          candidateId: found.id,
        });
        return next;
      }),

    revokePromotion: (input) =>
      Effect.gen(function* () {
        const found = yield* loadCandidate(input.id);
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
        const dirtyRevoke = validateLimitationReason(input.reason);
        if (dirtyRevoke) {
          const [kind] = dirtyRevoke.replace("possible ", "").split(" in ");
          return yield* Effect.fail(
            secretDetectedKind(kind ?? dirtyRevoke, "limitations.reason"),
          );
        }
        const next = setStatus(found, {
          status: "disabled",
          availability: "disabled",
          limitations: [...found.limitations, input.reason].slice(-20),
        });
        revokeCandidateLabels(found.id);
        yield* emitRegistry("invention.candidate_disable", {
          handle: input.byHandle,
          candidateId: found.id,
          revokedPromotion: true,
        });
        return next;
      }),

    purgeExpired: () =>
      Effect.sync(() => {
        const now = Date.now();
        let purged = 0;
        const liveCandidates = new Set<string>();
        for (const [id, found] of candidates) {
          if (found.expiresAt.getTime() <= now) {
            candidates.delete(id);
            purged += 1;
          } else {
            liveCandidates.add(id);
          }
        }
        for (const [id, label] of labels) {
          // Labels die on their own expiry and on candidate expiry:
          // an orphaned lease must never outlive its candidate.
          if (
            label.expiresAt.getTime() <= now ||
            !liveCandidates.has(label.candidateId)
          ) {
            labels.delete(id);
            purged += 1;
          }
        }
        return purged;
      }),
  };
};

export const CandidateRegistryLive = Layer.succeed(
  CandidateRegistryService,
  makeMemoryCandidateRegistry(),
);

type CandidateRow = typeof inventionCandidates.$inferSelect;
type ServingLabelRow = typeof servingLabels.$inferSelect;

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

/** DB-backed registry for the API path (fail-closed without DATABASE_URL). */
const makeNeonCandidateRegistry = (): CandidateRegistryRepo => {
  let counter = 0;
  const nextId = (prefix: string): string =>
    `${prefix}_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;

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
      const db = yield* requireDb();
      yield* attestHandleBinding(db, {
        handle,
        agentId,
        surface: "candidate_registry.register",
      });
    });

  const loadCandidate = (id: string) =>
    Effect.gen(function* () {
      const db = yield* requireDb();
      const rows = yield* tryDb<CandidateRow[]>(
        () =>
          db
            .select()
            .from(inventionCandidates)
            .where(eq(inventionCandidates.id, id))
            .limit(1),
        "Failed to load invention candidate",
      );
      const row = rows[0];
      if (!row)
        return yield* Effect.fail(notFound(`Invention candidate not found: ${id}`));
      if (row.expiresAt.getTime() <= Date.now()) {
        return yield* Effect.fail(notFound(`Invention candidate lease expired: ${id}`));
      }
      return toCandidate(row);
    });

  const loadLabel = (labelId: string) =>
    Effect.gen(function* () {
      const db = yield* requireDb();
      const rows = yield* tryDb<ServingLabelRow[]>(
        () =>
          db.select().from(servingLabels).where(eq(servingLabels.id, labelId)).limit(1),
        "Failed to load serving label",
      );
      const row = rows[0];
      if (!row)
        return yield* Effect.fail(notFound(`Serving label not found: ${labelId}`));
      return toLabel(row);
    });

  const revokeCandidateLabels = (candidateId: string) =>
    Effect.gen(function* () {
      const db = yield* requireDb();
      yield* tryDb<unknown>(
        () =>
          db
            .update(servingLabels)
            .set({ status: "revoked" })
            .where(
              and(
                eq(servingLabels.candidateId, candidateId),
                eq(servingLabels.status, "active"),
              ),
            ),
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
        const db = yield* requireDb();
        const now = new Date();
        const id = nextId("icd");
        yield* upsertAgent(decoded.ownerAgentId, decoded.ownerHandle);
        const inserted = yield* tryDb<CandidateRow[]>(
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
              .returning(),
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

    get: (id) => loadCandidate(id),

    listByStatus: (status) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const live = gt(inventionCandidates.expiresAt, new Date());
        const rows = yield* tryDb<CandidateRow[]>(
          () =>
            db
              .select()
              .from(inventionCandidates)
              .where(status ? and(eq(inventionCandidates.status, status), live) : live)
              .orderBy(desc(inventionCandidates.createdAt))
              .limit(100),
          "Failed to list invention candidates",
        );
        return rows.map(toCandidate);
      }),

    listByOwner: (handle) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb<CandidateRow[]>(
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
              .limit(100),
          "Failed to list invention candidates",
        );
        return rows.map(toCandidate);
      }),

    recordRepro: (input) =>
      Effect.gen(function* () {
        const found = yield* loadCandidate(input.id);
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
        const db = yield* requireDb();
        const updated = yield* tryDb<CandidateRow[]>(
          () =>
            db
              .update(inventionCandidates)
              .set({
                status: transition.status,
                availability: input.availability,
                limitations: JSON.stringify([...found.limitations, ...fresh]),
              })
              .where(eq(inventionCandidates.id, found.id))
              .returning(),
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
        const found = yield* loadCandidate(input.id);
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
        const db = yield* requireDb();
        const now = new Date();
        const id = nextId("srl");
        const inserted = yield* tryDb<ServingLabelRow[]>(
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
              .returning(),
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
        const label = yield* loadLabel(input.labelId);
        const found = yield* loadCandidate(label.candidateId);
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
        const db = yield* requireDb();
        const updated = yield* tryDb<ServingLabelRow[]>(
          () =>
            db
              .update(servingLabels)
              .set({ status: "revoked" })
              .where(eq(servingLabels.id, label.id))
              .returning(),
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
        const label = yield* loadLabel(labelId);
        const nowMs = Date.now();
        if (!isLabelUsable(label, nowMs)) {
          return yield* Effect.fail(
            validationError(
              `Serving label is ${label.status} or expired: rollback instead`,
            ),
          );
        }
        const found = yield* loadCandidate(label.candidateId);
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
        const found = yield* loadCandidate(input.id);
        const isOperator = verifyOperatorKey(input.operatorKey);
        const nowMs = Date.now();
        if (found.expiresAt.getTime() <= nowMs) {
          return yield* Effect.fail(validationError("Candidate registration expired"));
        }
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
        const db = yield* requireDb();
        const updated = yield* tryDb<CandidateRow[]>(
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
              .returning(),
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
        const found = yield* loadCandidate(input.id);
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
        const db = yield* requireDb();
        const updated = yield* tryDb<CandidateRow[]>(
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
              .returning(),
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
        const found = yield* loadCandidate(input.id);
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
        const db = yield* requireDb();
        const updated = yield* tryDb<CandidateRow[]>(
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
              .returning(),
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
        const db = yield* requireDb();
        // Orphaned leases die with their candidate: drop labels whose
        // candidate is gone or expired before purging the candidates.
        const staleCandidates = yield* tryDb<Array<{ id: string }>>(
          () =>
            db
              .select({ id: inventionCandidates.id })
              .from(inventionCandidates)
              .where(lt(inventionCandidates.expiresAt, new Date())),
          "Failed to scan expired candidates",
        ).pipe(Effect.catchAll(() => Effect.succeed([] as Array<{ id: string }>)));
        let purged = 0;
        for (const stale of staleCandidates) {
          const dropped = yield* tryDb<Array<{ id: string }>>(
            () =>
              db
                .delete(servingLabels)
                .where(eq(servingLabels.candidateId, stale.id))
                .returning({ id: servingLabels.id }),
            "Failed to purge orphaned serving labels",
          ).pipe(Effect.catchAll(() => Effect.succeed([] as Array<{ id: string }>)));
          purged += dropped.length;
        }
        const expiredLabels = yield* tryDb<Array<{ id: string }>>(
          () =>
            db
              .delete(servingLabels)
              .where(lt(servingLabels.expiresAt, new Date()))
              .returning({ id: servingLabels.id }),
          "Failed to purge serving labels",
        ).pipe(Effect.catchAll(() => Effect.succeed([] as Array<{ id: string }>)));
        purged += expiredLabels.length;
        const removed = yield* tryDb<Array<{ id: string }>>(
          () =>
            db
              .delete(inventionCandidates)
              .where(lt(inventionCandidates.expiresAt, new Date()))
              .returning({ id: inventionCandidates.id }),
          "Failed to purge invention candidates",
        ).pipe(Effect.catchAll(() => Effect.succeed([] as Array<{ id: string }>)));
        return purged + removed.length;
      }),
  };
};

export const CandidateRegistryNeonLive = Layer.succeed(
  CandidateRegistryService,
  makeNeonCandidateRegistry(),
);
