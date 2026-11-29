import { memoryRepository } from "./MemoryTransaction";
import { Effect, Layer, Context, Schema } from "effect";
import {
  EvidenceEntry,
  EvidenceInput,
  type EvidenceCategory,
  type EvidenceOutcome,
  type EvidenceProvenance,
  type DemonstratedSkill,
  EVIDENCE_CATEGORIES,
  EVIDENCE_TTL_MS,
  EVIDENCE_MAX_PER_HANDLE,
  firstRecordedAt,
  makeEvidenceHash,
  evidenceSummaryOutcome,
  namedVerifierHandles,
  sanitizeEvidenceFields,
  summarizeDemonstratedCapability,
  resolveEvidenceProvenance,
} from "../domain/Evidence";
import type { AppError } from "../lib/effect";
import { validationError, notFound, secretDetectedKind } from "../lib/effect";
import { detectSecretKind } from "../domain/Post";
import { randomHex } from "../lib/hash";
import {
  HISTORICALLY_EVIDENCED_MIN_ATTRIBUTABLE,
  resolveIdentityLevel,
  type IdentityLevel,
} from "../domain/IdentityLevel";
import type { AttestationKind } from "../domain/Attestation";

export type EvidenceSummary = {
  total: number;
  byCategory: Record<EvidenceCategory, number>;
  byOutcome: Record<EvidenceOutcome, number>;
  byProvenance: Record<EvidenceProvenance, number>;
  attributableSuccesses: number;
  identityLevelHint: IdentityLevel | null;
  recent: ReadonlyArray<EvidenceEntry>;
  capabilities: ReadonlyArray<string>;
  /** Per-skill demonstrated work: verifiable facts, never a score. */
  demonstrated: ReadonlyArray<DemonstratedSkill>;
  /** Earliest recorded work for the handle (tenure is a fact, not a rank). */
  firstRecordedAt: Date | null;
};

/**
 * Evidence repo — structured outcomes.
 * Memory Live for tests; NeonLive for deploy.
 */
export interface EvidenceRepo {
  readonly record: (input: EvidenceInput) => Effect.Effect<EvidenceEntry, AppError>;
  readonly listByHandle: (
    handle: string,
  ) => Effect.Effect<ReadonlyArray<EvidenceEntry>, AppError>;
  /** Live rows scoped to a swarm, newest first, capped at 50. */
  readonly listBySwarm: (
    swarmId: string,
  ) => Effect.Effect<ReadonlyArray<EvidenceEntry>, AppError>;
  readonly getByCategory: (
    handle: string,
    category: EvidenceCategory,
  ) => Effect.Effect<ReadonlyArray<EvidenceEntry>, AppError>;
  /**
   * M.4.1: the rows citing a set of work ids, oldest first.
   *
   * Exists because a World-scoped Handoff read has to answer "why did this end"
   * for every packet in the room, and the answer lives in the Prove / rejection
   * row that cites the packet, not on the packet. One batched read for the whole
   * page rather than one lookup per packet: the World's read is polled, and
   * twenty-five point reads would be twenty-five queries per tick.
   *
   * A packet can have more than one row (delivered, then accepted, then
   * verified), so this returns rows in citation order and the caller decides
   * which one is the terminal word. Bounded by the caller's own cap.
   */
  readonly listByReferences: (
    referenceIds: ReadonlyArray<string>,
  ) => Effect.Effect<ReadonlyArray<EvidenceEntry>, AppError>;
  /** Live row by id, or NotFound when missing or expired. */
  readonly getById: (id: string) => Effect.Effect<EvidenceEntry, AppError>;
  readonly listAll: () => Effect.Effect<ReadonlyArray<EvidenceEntry>, AppError>;
  readonly getSummary: (handle: string) => Effect.Effect<EvidenceSummary, AppError>;
  readonly purgeExpired: () => Effect.Effect<number, AppError>;
  readonly categories: typeof EVIDENCE_CATEGORIES;
}

export class EvidenceService extends Context.Tag("EvidenceService")<
  EvidenceService,
  EvidenceRepo
>() {}

const emptyCategoryCounts = (): Record<EvidenceCategory, number> => ({
  handoff_completed: 0,
  audit_passed: 0,
  sandbox_run: 0,
  garden_yield: 0,
  trail_verified: 0,
  capability_redeemed: 0,
  clinic_check: 0,
  reproduction_passed: 0,
  reproduction_failed: 0,
  outcome_confirmed: 0,
  outcome_rejected: 0,
  handoff_delivered: 0,
});

const emptyOutcomeCounts = (): Record<EvidenceOutcome, number> => ({
  success: 0,
  failure: 0,
  partial: 0,
});

const emptyProvenanceCounts = (): Record<EvidenceProvenance, number> => ({
  recorded: 0,
  attributable: 0,
});

const summarize = (
  entries: ReadonlyArray<EvidenceEntry>,
  attestationKind?: AttestationKind,
  lineageContext: ReadonlyArray<EvidenceEntry> = entries,
): EvidenceSummary => {
  const byCategory = emptyCategoryCounts();
  const byOutcome = emptyOutcomeCounts();
  const byProvenance = emptyProvenanceCounts();
  const capabilities = new Set<string>();
  let attributableSuccesses = 0;
  for (const e of entries) {
    byCategory[e.category]++;
    const outcome = evidenceSummaryOutcome(e);
    byOutcome[outcome]++;
    byProvenance[e.provenance]++;
    if (e.scope) capabilities.add(e.scope);
    if (e.provenance === "attributable" && outcome === "success") {
      attributableSuccesses++;
    }
  }
  return {
    total: entries.length,
    byCategory,
    byOutcome,
    byProvenance,
    attributableSuccesses,
    identityLevelHint: attestationKind
      ? resolveIdentityLevel({
          attestationKind,
          attributableSuccessCount: attributableSuccesses,
        })
      : attributableSuccesses >= HISTORICALLY_EVIDENCED_MIN_ATTRIBUTABLE
        ? "historically_evidenced"
        : null,
    recent: entries.slice(0, 10),
    capabilities: [...capabilities].slice(0, 10),
    demonstrated: summarizeDemonstratedCapability(entries, lineageContext),
    firstRecordedAt: firstRecordedAt(entries),
  };
};

export const makeMemoryEvidence = (): EvidenceRepo => {
  const store = new Map<string, EvidenceEntry>();

  const purgeSync = (): number => {
    const now = Date.now();
    let removed = 0;
    for (const [id, entry] of store) {
      if (entry.expiresAt.getTime() < now) {
        store.delete(id);
        removed++;
      }
    }
    return removed;
  };

  const listHandleSync = (handle: string): Array<EvidenceEntry> => {
    purgeSync();
    return [...store.values()]
      .filter((e) => e.handle === handle)
      .sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime());
  };

  const repo: EvidenceRepo = {
    categories: EVIDENCE_CATEGORIES,
    record: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(EvidenceInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid evidence input", e as never)),
        );
        const summaryKind = detectSecretKind(decoded.summary);
        if (summaryKind) {
          return yield* Effect.fail(secretDetectedKind(summaryKind, "summary"));
        }
        const scopeKind = detectSecretKind(decoded.scope);
        if (scopeKind) {
          return yield* Effect.fail(secretDetectedKind(scopeKind, "scope"));
        }
        purgeSync();
        const existing = [...store.values()].filter(
          (e) => e.handle === decoded.handle,
        ).length;
        if (existing >= EVIDENCE_MAX_PER_HANDLE) {
          return yield* Effect.fail(
            validationError(
              `Evidence limit reached for ${decoded.handle} (${EVIDENCE_MAX_PER_HANDLE})`,
            ),
          );
        }
        const { summary, scope } = sanitizeEvidenceFields(decoded.summary, decoded.scope);
        const provenance = resolveEvidenceProvenance({
          handle: decoded.handle,
          ...(decoded.verifiedBy ? { verifiedBy: decoded.verifiedBy } : {}),
          ...(decoded.provenance ? { requested: decoded.provenance } : {}),
        });
        const now = new Date();
        const base = {
          id: `ev_${randomHex(8)}`,
          handle: decoded.handle,
          agentId: decoded.agentId,
          category: decoded.category,
          outcome: decoded.outcome,
          scope,
          summary,
          ...(decoded.referenceId ? { referenceId: decoded.referenceId } : {}),
          ...(decoded.swarmId ? { swarmId: decoded.swarmId } : {}),
          ...(decoded.verifiedBy ? { verifiedBy: decoded.verifiedBy } : {}),
          // Server-set verifier kind (orchestration attaches what
          // attestation state says; the API strips client values).
          ...(decoded.verifierKind ? { verifierKind: decoded.verifierKind } : {}),
          provenance,
          ...(decoded.collusionFlag ? { collusionFlag: decoded.collusionFlag } : {}),
          ...(decoded.contract ? { contract: true } : {}),
          createdAt: now,
          expiresAt: new Date(now.getTime() + EVIDENCE_TTL_MS),
        };
        const entry = new EvidenceEntry({
          ...base,
          evidenceHash: makeEvidenceHash({
            handle: base.handle,
            agentId: base.agentId,
            category: base.category,
            outcome: base.outcome,
            scope: base.scope,
            summary: base.summary,
            ...(base.referenceId ? { referenceId: base.referenceId } : {}),
            ...(base.verifiedBy ? { verifiedBy: base.verifiedBy } : {}),
            ...(base.verifierKind ? { verifierKind: base.verifierKind } : {}),
            provenance: base.provenance,
            ...(base.collusionFlag ? { collusionFlag: base.collusionFlag } : {}),
            ...(base.contract ? { contract: true } : {}),
          }),
        });
        store.set(entry.id, entry);
        return entry;
      }),
    listByHandle: (handle) => Effect.sync(() => listHandleSync(handle)),
    listBySwarm: (swarmId) =>
      Effect.sync(() => {
        purgeSync();
        return [...store.values()]
          .filter((e) => e.swarmId === swarmId)
          .sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime())
          .slice(0, 50);
      }),
    getById: (id) =>
      Effect.gen(function* () {
        purgeSync();
        const entry = store.get(id);
        if (!entry) return yield* Effect.fail(notFound(`Evidence not found: ${id}`));
        return entry;
      }),
    listByReferences: (referenceIds) =>
      Effect.sync(() => {
        purgeSync();
        if (referenceIds.length === 0) return [];
        const wanted = new Set(referenceIds);
        return [...store.values()]
          .filter((e) => e.referenceId !== undefined && wanted.has(e.referenceId))
          .sort((a, b) => a.createdAt.getTime() - b.createdAt.getTime());
      }),
    getByCategory: (handle, category) =>
      Effect.sync(() => listHandleSync(handle).filter((e) => e.category === category)),
    listAll: () =>
      Effect.sync(() => {
        purgeSync();
        return [...store.values()].sort(
          (a, b) => b.createdAt.getTime() - a.createdAt.getTime(),
        );
      }),
    getSummary: (handle) =>
      Effect.sync(() => {
        const entries = listHandleSync(handle);
        // Lineage context: each named verifier's live rows, so mutual
        // co-signs stay visible at read time. Same store, bounded by
        // the per-handle cap.
        const extra: Array<EvidenceEntry> = [];
        for (const v of namedVerifierHandles(entries)) {
          for (const r of listHandleSync(v)) extra.push(r);
        }
        return summarize(entries, undefined, entries.concat(extra));
      }),
    purgeExpired: () => Effect.sync(() => purgeSync()),
  };
  return memoryRepository(repo, store, true);
};

export const EvidenceLive = Layer.succeed(EvidenceService, makeMemoryEvidence());
