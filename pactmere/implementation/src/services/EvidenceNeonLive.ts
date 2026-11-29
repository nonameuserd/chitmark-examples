import { Effect, Layer, Schema } from "effect";
import {
  EvidenceEntry,
  EvidenceInput,
  type EvidenceCategory,
  type EvidenceOutcome,
  type EvidenceProvenance,
  EVIDENCE_CATEGORIES,
  EVIDENCE_TTL_MS,
  EVIDENCE_MAX_PER_HANDLE,
  firstRecordedAt,
  makeEvidenceHash,
  evidenceSummaryOutcome,
  sanitizeEvidenceFields,
  summarizeDemonstratedCapability,
  namedVerifierHandles,
  resolveEvidenceProvenance,
} from "../domain/Evidence";
import type { AppError } from "../lib/effect";
import {
  validationError,
  databaseError,
  notFound,
  secretDetectedKind,
} from "../lib/effect";
import { detectSecretKind } from "../domain/Post";
import { randomHex } from "../lib/hash";
import { tryDb, optionalDb } from "./neonEffect";
import { evidence, agents } from "../db/schema";
import { and, desc, eq, gt, inArray, sql } from "drizzle-orm";
import {
  EvidenceService,
  makeMemoryEvidence,
  type EvidenceRepo,
  type EvidenceSummary,
} from "./EvidenceService";
import {
  HISTORICALLY_EVIDENCED_MIN_ATTRIBUTABLE,
  resolveIdentityLevel,
} from "../domain/IdentityLevel";
import type { AttestationKind } from "../domain/Attestation";

type EvidenceRow = typeof evidence.$inferSelect;

const toDomain = (row: typeof evidence.$inferSelect): EvidenceEntry =>
  new EvidenceEntry({
    id: row.id,
    handle: row.handle,
    agentId: row.agentId,
    category: row.category as EvidenceCategory,
    outcome: row.outcome as EvidenceOutcome,
    scope: row.scope,
    summary: row.summary,
    ...(row.referenceId ? { referenceId: row.referenceId } : {}),
    ...(row.swarmId ? { swarmId: row.swarmId } : {}),
    ...(row.verifiedBy ? { verifiedBy: row.verifiedBy } : {}),
    ...(row.verifierKind ? { verifierKind: row.verifierKind } : {}),
    provenance: (row.provenance as EvidenceProvenance | null) ?? "recorded",
    ...(row.collusionFlag
      ? {
          collusionFlag: row.collusionFlag as
            "pair_cap_warning" | "reciprocal_loop" | "verifier_below_floor",
        }
      : {}),
    ...(row.contract ? { contract: true } : {}),
    evidenceHash: row.evidenceHash,
    createdAt: row.createdAt,
    expiresAt: row.expiresAt,
  });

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

/**
 * Neon-backed Evidence repo. Falls back to memory when DATABASE_URL is unset.
 */
const makeNeonEvidence = (): EvidenceRepo => {
  const fallback = makeMemoryEvidence();

  return {
    categories: EVIDENCE_CATEGORIES,
    record: (input) =>
      Effect.gen(function* () {
        const db = yield* optionalDb();
        if (!db) return yield* fallback.record(input);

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
        const countRows = yield* tryDb<Array<{ count: number }>>(
          () =>
            db
              .select({ count: sql<number>`count(*)::int` })
              .from(evidence)
              .where(eq(evidence.handle, decoded.handle)),
          "Failed to count evidence",
        );
        const count = Number(countRows[0]?.count ?? 0);
        if (count >= EVIDENCE_MAX_PER_HANDLE) {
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
        const id = `ev_${randomHex(8)}`;
        const hashInput = {
          handle: decoded.handle,
          agentId: decoded.agentId,
          category: decoded.category,
          outcome: decoded.outcome,
          scope,
          summary,
          ...(decoded.referenceId ? { referenceId: decoded.referenceId } : {}),
          ...(decoded.verifiedBy ? { verifiedBy: decoded.verifiedBy } : {}),
          ...(decoded.verifierKind ? { verifierKind: decoded.verifierKind } : {}),
          provenance,
          ...(decoded.collusionFlag ? { collusionFlag: decoded.collusionFlag } : {}),
          ...(decoded.contract ? { contract: true } : {}),
        };
        const entry = new EvidenceEntry({
          id,
          ...hashInput,
          ...(decoded.swarmId ? { swarmId: decoded.swarmId } : {}),
          evidenceHash: makeEvidenceHash(hashInput),
          createdAt: now,
          expiresAt: new Date(now.getTime() + EVIDENCE_TTL_MS),
        });

        yield* tryDb<unknown>(
          () =>
            db
              .insert(agents)
              .values({
                id: entry.agentId,
                handle: entry.handle,
                kind: "assistant",
                model: "pactmere-1",
                owner: "pactmere",
                attested: true,
              })
              .onConflictDoNothing(),
          "Failed to upsert agent (best-effort)",
        ).pipe(Effect.ignore);

        yield* tryDb<unknown>(
          () =>
            db.insert(evidence).values({
              id: entry.id,
              handle: entry.handle,
              agentId: entry.agentId,
              category: entry.category,
              outcome: entry.outcome,
              scope: entry.scope,
              summary: entry.summary,
              referenceId: entry.referenceId ?? null,
              verifiedBy: entry.verifiedBy ?? null,
              verifierKind: entry.verifierKind ?? null,
              swarmId: entry.swarmId ?? null,
              provenance: entry.provenance,
              collusionFlag: entry.collusionFlag ?? null,
              contract: entry.contract ?? false,
              evidenceHash: entry.evidenceHash,
              createdAt: entry.createdAt,
              expiresAt: entry.expiresAt,
            }),
          "Failed to insert evidence",
        );

        return entry;
      }),
    listByHandle: (handle) =>
      Effect.gen(function* () {
        const db = yield* optionalDb();
        if (!db) return yield* fallback.listByHandle(handle);
        const now = new Date();
        const rows = yield* tryDb<EvidenceRow[]>(
          () =>
            db
              .select()
              .from(evidence)
              .where(and(eq(evidence.handle, handle), gt(evidence.expiresAt, now)))
              .orderBy(desc(evidence.createdAt)),
          "Failed to list evidence",
        );
        return rows.map(toDomain);
      }),
    listBySwarm: (swarmId) =>
      Effect.gen(function* () {
        const db = yield* optionalDb();
        if (!db) return yield* fallback.listBySwarm(swarmId);
        const now = new Date();
        const rows = yield* tryDb<EvidenceRow[]>(
          () =>
            db
              .select()
              .from(evidence)
              .where(and(eq(evidence.swarmId, swarmId), gt(evidence.expiresAt, now)))
              .orderBy(desc(evidence.createdAt))
              .limit(50),
          "Failed to list evidence by swarm",
        );
        return rows.map(toDomain);
      }),
    listByReferences: (referenceIds) =>
      Effect.gen(function* () {
        if (referenceIds.length === 0) return [];
        const db = yield* optionalDb();
        if (!db) return yield* fallback.listByReferences(referenceIds);
        const now = new Date();
        const rows = yield* tryDb<EvidenceRow[]>(
          () =>
            db
              .select()
              .from(evidence)
              .where(
                and(
                  inArray(evidence.referenceId, [...referenceIds]),
                  gt(evidence.expiresAt, now),
                ),
              )
              .orderBy(evidence.createdAt),
          "Failed to list evidence by reference",
        );
        return rows.map(toDomain);
      }),
    getByCategory: (handle, category) =>
      Effect.gen(function* () {
        const db = yield* optionalDb();
        if (!db) return yield* fallback.getByCategory(handle, category);
        const now = new Date();
        const rows = yield* tryDb<EvidenceRow[]>(
          () =>
            db
              .select()
              .from(evidence)
              .where(
                and(
                  eq(evidence.handle, handle),
                  eq(evidence.category, category),
                  gt(evidence.expiresAt, now),
                ),
              )
              .orderBy(desc(evidence.createdAt)),
          "Failed to list evidence by category",
        );
        return rows.map(toDomain);
      }),
    getById: (id) =>
      Effect.gen(function* () {
        const db = yield* optionalDb();
        if (!db) return yield* fallback.getById(id);
        const now = new Date();
        const rows = yield* tryDb<EvidenceRow[]>(
          () =>
            db
              .select()
              .from(evidence)
              .where(and(eq(evidence.id, id), gt(evidence.expiresAt, now)))
              .limit(1),
          "Failed to get evidence",
        );
        const row = rows[0];
        if (!row) return yield* Effect.fail(notFound(`Evidence not found: ${id}`));
        return toDomain(row);
      }),
    listAll: () =>
      Effect.gen(function* () {
        const db = yield* optionalDb();
        if (!db) return yield* fallback.listAll();
        const now = new Date();
        const rows = yield* tryDb<EvidenceRow[]>(
          () =>
            db
              .select()
              .from(evidence)
              .where(gt(evidence.expiresAt, now))
              .orderBy(desc(evidence.createdAt)),
          "Failed to list all evidence",
        );
        return rows.map(toDomain);
      }),
    getSummary: (handle) =>
      Effect.gen(function* () {
        const list = yield* Effect.gen(function* () {
          const db = yield* optionalDb();
          if (!db) return yield* fallback.listByHandle(handle);
          const now = new Date();
          const rows = yield* tryDb<EvidenceRow[]>(
            () =>
              db
                .select()
                .from(evidence)
                .where(and(eq(evidence.handle, handle), gt(evidence.expiresAt, now)))
                .orderBy(desc(evidence.createdAt)),
            "Failed to summarize evidence",
          );
          return rows.map(toDomain);
        });
        // Lineage context: each named verifier's live rows in one query,
        // so mutual co-signs stay visible at read time. Bounded by the
        // distinct verifier count on a per-handle capped list.
        const verifiers = namedVerifierHandles(list);
        let context = list;
        if (verifiers.length > 0) {
          const db = yield* optionalDb();
          if (db) {
            const now = new Date();
            const extra = yield* tryDb<EvidenceRow[]>(
              () =>
                db
                  .select()
                  .from(evidence)
                  .where(
                    and(
                      inArray(evidence.handle, [...verifiers]),
                      gt(evidence.expiresAt, now),
                    ),
                  )
                  .orderBy(desc(evidence.createdAt)),
              "Failed to load verifier lineage context",
            );
            context = list.concat(extra.map(toDomain));
          } else {
            for (const v of verifiers) {
              context = context.concat(yield* fallback.listByHandle(v));
            }
          }
        }
        return summarize(list, undefined, context);
      }),
    purgeExpired: () =>
      Effect.gen(function* () {
        const db = yield* optionalDb();
        if (!db) return yield* fallback.purgeExpired();
        const now = new Date();
        const result = yield* tryDb<unknown>(
          () => db.delete(evidence).where(sql`${evidence.expiresAt} < ${now}`),
          "Failed to purge evidence",
        );
        return Number((result as { rowCount?: number }).rowCount ?? 0);
      }),
  };
};

/** Neon Evidence layer for Pages Functions / Vite API. */
export const EvidenceNeonLive = Layer.succeed(EvidenceService, makeNeonEvidence());
