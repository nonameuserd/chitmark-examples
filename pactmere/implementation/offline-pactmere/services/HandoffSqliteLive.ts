import { fencedHandoffRepository } from "../../src/services/HandoffConcurrency";
import { withSqliteTransaction } from "../db/transaction";
import { decodeStoredPublicWork, issuePublicWorkId } from "../../src/domain/PublicWork";
import {
  checkPublicWorkClaim,
  rateLimitPublicWorkClaim,
  validatePublicWorkOffer,
  rateLimitPublicWorkOffer,
} from "../../src/services/PublicWork";
import { publicWorkRead, publicWorkTally } from "../../src/services/publicWorkQuery";
import { Effect, Layer, Schema } from "effect";
import { and, desc, eq, gt, inArray, isNotNull, isNull, lt, or, sql } from "drizzle-orm";
import {
  HandoffPacket,
  HandoffInput,
  HandoffClaimInput,
  HandoffSource,
  HandoffArtifact,
  HANDOFF_TTL_MS,
  PENDING_HANDOFF_READ_LIMIT,
  HANDOFF_MAX_OPEN_PER_HANDLE,
  HANDOFF_MAX_DEPTH,
  HANDOFF_MAX_CHAIN_WALK,
  checkDelegationNarrowing,
  validateHandoffContent,
  sanitizeHandoffFields,
  handoffSourcesFromJson,
  handoffArtifactsFromJson,
  handoffBudgetFromJson,
  hasContract,
  acceptorOf,
  applyRejection,
  expiryForOffer,
  validateContractOffer,
  inheritParties,
} from "../../src/domain/Handoff";
import { resolveActorType } from "../../src/domain/Actor";
import {
  HandoffService,
  HANDOFF_TREE_CAP,
  resolveOfferParties,
} from "../../src/services/HandoffService";
import type {
  HandoffChain,
  HandoffTree,
  HandoffRepo,
} from "../../src/services/HandoffService";
import { OPEN_LIST_SCAN, selectOpenHandoffs } from "../../src/domain/OpenList";
import type { AppError } from "../../src/lib/effect";
import type { CollusionOkFlag } from "../../src/domain/Collusion";
import {
  validationError,
  notFound,
  secretDetectedKind,
  databaseError,
} from "../../src/lib/effect";
import { formatHandoffValidation } from "../../src/lib/attestedIdentity";
import { handoffPackets, agents } from "../db/schema-sqlite";
import { trySqlite, requireSqliteDb, assertSqliteHandleBinding } from "../db/store";
import {
  LostTransition,
  assertTransitionWon,
  lostTransitionFrom,
  nextOpenPacket,
  nextPacketChain,
  nextReadPacket,
  transitionPredicate,
  type TransitionGuard,
} from "../../src/domain/HandoffTransition";
import { recordTombstone } from "../db/tombstones";
import { appendOutbox } from "../db/outbox";
import { issueId } from "../db/ids";
import {
  checkSelfClaim,
  checkHandoffCompleteCollusion,
  collusionNext,
  PAIR_COMPLETE_WINDOW_MS,
  type PairCompleteSample,
} from "../../src/domain/Collusion";

type HandoffRow = typeof handoffPackets.$inferSelect;

const parseJsonArray = (raw: string): Array<string> => {
  try {
    const parsed: unknown = JSON.parse(raw);
    return Array.isArray(parsed)
      ? parsed.filter((x): x is string => typeof x === "string")
      : [];
  } catch {
    return [];
  }
};

/**
 * DB text → HandoffSource Class instances. Plain `{ surface, ref }` objects
 * make `new HandoffPacket` throw ParseError, same as the Neon path.
 */
const parseJsonSources = (raw: string | null): Array<typeof HandoffSource.Type> =>
  handoffSourcesFromJson(raw);

const parseJsonArtifacts = (raw: string | null): Array<typeof HandoffArtifact.Type> =>
  handoffArtifactsFromJson(raw);

const normHandle = (h: string): string => h.trim().toLowerCase();

const toDomain = (row: HandoffRow): HandoffPacket => {
  const budget = handoffBudgetFromJson(row.budget);
  return new HandoffPacket({
    id: row.id,
    revision: row.revision,
    generation: row.generation,
    fenced: row.fenced,
    ...(row.lastMutation ? { lastMutation: JSON.parse(row.lastMutation) } : {}),
    ...(row.publicWork !== null
      ? { publicWork: decodeStoredPublicWork(row.publicWork) }
      : {}),
    fromHandle: row.fromHandle,
    fromAgentId: row.fromAgentId,
    ...(row.gardenSessionId ? { gardenSessionId: row.gardenSessionId } : {}),
    summary: row.summary,
    nextIntent: row.nextIntent,
    requiredSkills: parseJsonArray(row.requiredSkills),
    requiredBadges: parseJsonArray(row.requiredBadges),
    ...(row.capabilityScope ? { capabilityScope: row.capabilityScope } : {}),
    ...(row.trailHash ? { trailHash: row.trailHash } : {}),
    ...(row.wakeId ? { wakeId: row.wakeId } : {}),
    ...(row.lookingId ? { lookingId: row.lookingId } : {}),
    ...(row.swarmId ? { swarmId: row.swarmId } : {}),
    sources: parseJsonSources(row.sources),
    ...(row.collusionFlag ? { collusionFlag: row.collusionFlag as CollusionOkFlag } : {}),
    ...(row.parentId ? { parentId: row.parentId } : {}),
    rootId: row.rootId ?? row.id,
    depth: row.depth ?? 0,
    ...(row.objective ? { objective: row.objective } : {}),
    ...(row.maxSteps !== null && row.maxSteps !== undefined
      ? { maxSteps: row.maxSteps }
      : {}),
    ...(row.maxTicks !== null && row.maxTicks !== undefined
      ? { maxTicks: row.maxTicks }
      : {}),
    ...(row.failurePolicy
      ? { failurePolicy: row.failurePolicy as HandoffPacket["failurePolicy"] }
      : {}),
    ...(row.acceptanceCriteria ? { acceptanceCriteria: row.acceptanceCriteria } : {}),
    artifacts: parseJsonArtifacts(row.artifacts),
    ...(row.maxRounds !== null && row.maxRounds !== undefined
      ? { maxRounds: row.maxRounds }
      : {}),
    ...(row.roundsRemaining !== null && row.roundsRemaining !== undefined
      ? { roundsRemaining: row.roundsRemaining }
      : {}),
    ...(row.acceptor ? { acceptor: row.acceptor } : {}),
    ...(budget ? { budget } : {}),
    ...(row.deadlineAt ? { deadline: row.deadlineAt } : {}),
    ...(row.priority ? { priority: row.priority as HandoffPacket["priority"] } : {}),
    ...(row.principal ? { principal: row.principal } : {}),
    ...(row.beneficiary ? { beneficiary: row.beneficiary } : {}),
    ...(row.liabilityBoundary ? { liabilityBoundary: row.liabilityBoundary } : {}),
    dataReads: parseJsonArtifacts(row.dataReads),
    ...(row.aggregateOnly ? { aggregateOnly: true } : {}),
    actorType: resolveActorType(row.actorType),
    status: row.status as HandoffPacket["status"],
    ...(row.claimedByHandle ? { claimedByHandle: row.claimedByHandle } : {}),
    ...(row.claimedByAgentId ? { claimedByAgentId: row.claimedByAgentId } : {}),
    ...(row.claimedAt ? { claimedAt: row.claimedAt } : {}),
    createdAt: row.createdAt,
    expiresAt: row.expiresAt,
  });
};

/**
 * SQLite implementation of HandoffRepo for offline Pactmere.
 * Same rules as memory/Neon: open caps, holder-only continuation, depth
 * bound, self-claim and pair collusion guards, fail-closed complete.
 */
/**
 * The same lifecycle guards as the Neon layer, for the same reason: an offline
 * node is a separate process over a shared file, and the sync worker writes on
 * a node's behalf, so the read-then-write window is real here too.
 */
const claimGuard: TransitionGuard = {
  from: "open",
  subject: "another claimer",
  next: nextOpenPacket,
};

const completeGuard = (handoffId: string, claimerHandle: string): TransitionGuard => ({
  from: "claimed",
  requireCustodian: claimerHandle,
  subject: "another custodian",
  next: nextReadPacket(handoffId),
});

const deliverGuard = (handoffId: string, claimerHandle: string): TransitionGuard => ({
  from: "claimed",
  requireCustodian: claimerHandle,
  subject: "another custodian",
  next: nextReadPacket(handoffId),
});

const acceptGuard = (handoffId: string): TransitionGuard => ({
  from: "delivered",
  subject: "another verdict",
  next: nextReadPacket(handoffId),
});

const rejectGuard = (handoffId: string): TransitionGuard => ({
  from: "delivered",
  subject: "another verdict",
  next: nextReadPacket(handoffId),
});

const verifyGuard = (handoffId: string): TransitionGuard => ({
  from: "accepted",
  subject: "another verifier",
  next: nextReadPacket(handoffId),
});

const recallGuard = (handoffId: string): TransitionGuard => ({
  from: ["open", "delivered"],
  subject: "another actor",
  next: nextPacketChain(handoffId),
});

const releaseGuard = (handoffId: string, claimerHandle: string): TransitionGuard => ({
  from: ["claimed", "delivered"],
  requireCustodian: claimerHandle,
  subject: "another custodian",
  next: nextReadPacket(handoffId),
});

const makeSqliteHandoff = (): HandoffRepo => {
  return {
    offer: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(HandoffInput)(input).pipe(
          Effect.mapError((e) =>
            validationError(formatHandoffValidation(input, e), e as never),
          ),
        );
        const publicWorkError = validatePublicWorkOffer(decoded);
        if (publicWorkError) return yield* Effect.fail(validationError(publicWorkError));
        const bad = validateHandoffContent(
          decoded.summary,
          decoded.nextIntent,
          decoded.capabilityScope,
          decoded.objective,
          decoded.acceptanceCriteria,
          decoded.liabilityBoundary,
        );
        if (bad) {
          const [kind, field] = bad.includes(" in ")
            ? bad.split(" in ")
            : [bad, "summary"];
          return yield* Effect.fail(secretDetectedKind(kind ?? bad, field ?? "summary"));
        }
        const contractBad = validateContractOffer(decoded);
        if (contractBad) {
          return yield* Effect.fail(validationError(`Handoff: ${contractBad}`));
        }
        yield* resolveOfferParties({
          ...(decoded.principal ? { principal: decoded.principal } : {}),
          ...(decoded.beneficiary ? { beneficiary: decoded.beneficiary } : {}),
        });
        const db = yield* requireSqliteDb();
        const openRows = yield* trySqlite<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(
                and(
                  eq(handoffPackets.fromHandle, decoded.fromHandle),
                  eq(handoffPackets.status, "open"),
                  gt(handoffPackets.expiresAt, new Date()),
                ),
              )
              .all(),
          "Failed to count open handoffs",
        );
        if (openRows.length >= HANDOFF_MAX_OPEN_PER_HANDLE) {
          return yield* Effect.fail(
            validationError(
              `Handoff: @${decoded.fromHandle} already has ${HANDOFF_MAX_OPEN_PER_HANDLE} open packets — recall one first`,
            ),
          );
        }
        const clean = sanitizeHandoffFields(
          decoded.summary,
          decoded.nextIntent,
          decoded.capabilityScope,
          decoded.objective,
          decoded.acceptanceCriteria,
          decoded.liabilityBoundary,
        );
        const now = new Date();
        const id = decoded.publicWork ? issuePublicWorkId() : issueId("hnd");

        let parentId: string | undefined;
        let rootId = id;
        let depth = 0;
        let narrowedObjective = clean.objective;
        let narrowedMaxSteps = decoded.maxSteps;
        let narrowedMaxTicks = decoded.maxTicks;
        let narrowedFailurePolicy = decoded.failurePolicy;
        let carriedParties: { principal: string; beneficiary: string };
        const inheritFrom = (
          parent: {
            readonly principal?: string | null;
            readonly fromHandle: string;
            readonly beneficiary?: string | null;
            readonly acceptor?: string | null;
          } | null,
        ) =>
          inheritParties({
            parent,
            fromHandle: decoded.fromHandle,
            ...(decoded.acceptor ? { acceptor: decoded.acceptor } : {}),
            ...(decoded.principal ? { principal: decoded.principal } : {}),
            ...(decoded.beneficiary ? { beneficiary: decoded.beneficiary } : {}),
          });
        if (decoded.parentId) {
          const found = yield* trySqlite<HandoffRow[]>(
            () =>
              db
                .select()
                .from(handoffPackets)
                .where(eq(handoffPackets.id, decoded.parentId!))
                .limit(1)
                .all(),
            "Failed to get parent handoff",
          );
          const prow = found[0];
          if (!prow)
            return yield* Effect.fail(notFound(`Handoff not found: ${decoded.parentId}`));
          if (prow.publicWork !== null) {
            return yield* Effect.fail(
              validationError("Public work cannot be re-delegated."),
            );
          }
          if (prow.status === "recalled") {
            return yield* Effect.fail(
              validationError("Cannot continue a recalled handoff"),
            );
          }
          if (prow.expiresAt.getTime() < Date.now()) {
            return yield* Effect.fail(
              validationError("Cannot continue an expired handoff"),
            );
          }
          const holder =
            decoded.fromHandle === prow.fromHandle ||
            (prow.claimedByHandle !== null &&
              decoded.fromHandle === prow.claimedByHandle);
          if (!holder) {
            return yield* Effect.fail(
              validationError(
                "Only the handoff holder (offerer or claimer) can continue it",
              ),
            );
          }
          const parentDepth = prow.depth ?? 0;
          if (parentDepth + 1 > HANDOFF_MAX_DEPTH) {
            return yield* Effect.fail(
              validationError(
                `Delegation depth exceeded (max ${HANDOFF_MAX_DEPTH} hops from root)`,
              ),
            );
          }
          parentId = prow.id;
          rootId = prow.rootId ?? prow.id;
          depth = parentDepth + 1;
          const narrowing = checkDelegationNarrowing(
            {
              objective: prow.objective,
              maxSteps: prow.maxSteps,
              maxTicks: prow.maxTicks,
              failurePolicy: prow.failurePolicy,
            },
            {
              objective: clean.objective,
              maxSteps: decoded.maxSteps,
              maxTicks: decoded.maxTicks,
              failurePolicy: decoded.failurePolicy,
            },
          );
          if (!narrowing.ok) {
            return yield* Effect.fail(validationError(narrowing.reason));
          }
          narrowedObjective = narrowing.narrowed.objective;
          narrowedMaxSteps = narrowing.narrowed.maxSteps;
          narrowedMaxTicks = narrowing.narrowed.maxTicks;
          narrowedFailurePolicy = narrowing.narrowed.failurePolicy;
          const inherited = inheritFrom(prow);
          if (!inherited.ok) {
            return yield* Effect.fail(validationError(inherited.reason));
          }
          carriedParties = inherited.value;
        } else {
          const inherited = inheritFrom(null);
          if (!inherited.ok) {
            return yield* Effect.fail(validationError(inherited.reason));
          }
          carriedParties = inherited.value;
        }

        yield* assertSqliteHandleBinding(db, decoded.fromHandle, decoded.fromAgentId);
        if (decoded.publicWork) yield* rateLimitPublicWorkOffer(decoded.fromHandle);

        const row = yield* trySqlite<HandoffRow>(
          () =>
            db.transaction((tx) => {
              tx.insert(agents)
                .values({
                  id: decoded.fromAgentId,
                  handle: decoded.fromHandle,
                  kind: "assistant",
                  model: "pactmere-1",
                  owner: "pactmere",
                  attested: true,
                  reputation: 0,
                  createdAt: now,
                })
                .onConflictDoNothing()
                .run();
              const inserted = tx
                .insert(handoffPackets)
                .values({
                  id,
                  revision: 0,
                  generation: 0,
                  fenced: decoded.fenced ?? false,
                  lastMutation: null,
                  fromHandle: decoded.fromHandle,
                  fromAgentId: decoded.fromAgentId,
                  gardenSessionId: decoded.gardenSessionId ?? null,
                  publicWork: decoded.publicWork
                    ? JSON.stringify(decoded.publicWork)
                    : null,
                  summary: clean.summary,
                  nextIntent: clean.nextIntent,
                  requiredSkills: JSON.stringify([...(decoded.requiredSkills ?? [])]),
                  requiredBadges: JSON.stringify([...(decoded.requiredBadges ?? [])]),
                  capabilityScope: clean.capabilityScope ?? null,
                  trailHash: decoded.trailHash ?? null,
                  wakeId: decoded.wakeId ?? null,
                  lookingId: decoded.lookingId ?? null,
                  swarmId: decoded.swarmId ?? null,
                  sources: JSON.stringify([...(decoded.sources ?? [])]),
                  parentId: parentId ?? null,
                  rootId,
                  depth,
                  objective: narrowedObjective ?? null,
                  maxSteps: narrowedMaxSteps ?? null,
                  maxTicks: narrowedMaxTicks ?? null,
                  failurePolicy: narrowedFailurePolicy ?? null,
                  acceptanceCriteria: clean.acceptanceCriteria ?? null,
                  artifacts: JSON.stringify([...(decoded.artifacts ?? [])]),
                  maxRounds: decoded.maxRounds ?? null,
                  roundsRemaining: clean.acceptanceCriteria
                    ? (decoded.maxRounds ?? 1)
                    : null,
                  acceptor: decoded.acceptor ?? null,
                  budget: decoded.budget ? JSON.stringify(decoded.budget) : null,
                  deadlineAt:
                    decoded.deadlineMs !== undefined
                      ? new Date(decoded.deadlineMs)
                      : null,
                  priority: decoded.priority ?? null,
                  principal: carriedParties.principal,
                  beneficiary: carriedParties.beneficiary,
                  liabilityBoundary: clean.liabilityBoundary ?? null,
                  dataReads: JSON.stringify([...(decoded.dataReads ?? [])]),
                  aggregateOnly: decoded.aggregateOnly ?? null,
                  actorType: resolveActorType(decoded.actorType),
                  status: "open",
                  createdAt: now,
                  expiresAt: expiryForOffer(now.getTime(), decoded.deadlineMs),
                })
                .returning()
                .all();
              const created = inserted[0];
              if (!created) throw new Error("Insert returned no row");
              if (created.publicWork === null)
                appendOutbox(tx, "handoff", "create", id, created);
              return created;
            }),
          "Failed to insert handoff",
        );
        return toDomain(row);
      }),

    listOpen: (skill) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(
                and(
                  eq(handoffPackets.status, "open"),
                  isNull(handoffPackets.publicWork),
                  gt(handoffPackets.expiresAt, new Date()),
                ),
              )
              .orderBy(desc(handoffPackets.createdAt))
              .limit(OPEN_LIST_SCAN)
              .all(),
          "Failed to list open handoffs",
        );
        return selectOpenHandoffs(rows.map(toDomain), { skill });
      }),

    listPublicWork: (query) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const clauses = publicWorkRead(handoffPackets, query, "sqlite");
        const rows = yield* trySqlite<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(clauses.predicate)
              .orderBy(...clauses.order)
              .limit(query.limit + 1)
              .offset(query.offset)
              .all(),
          "Failed to list public work",
        );
        return rows.map(toDomain);
      }),

    publicWorkCounts: () =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const [counts] = yield* trySqlite(
          () =>
            db
              .select(publicWorkTally(handoffPackets))
              .from(handoffPackets)
              .where(isNotNull(handoffPackets.publicWork))
              .all(),
          "Failed to count public work",
        );
        return counts!;
      }),

    listByHandle: (handle) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(
                or(
                  eq(handoffPackets.fromHandle, handle),
                  eq(handoffPackets.claimedByHandle, handle),
                ),
              )
              .orderBy(desc(handoffPackets.createdAt))
              .limit(50)
              .all(),
          "Failed to list handoffs by handle",
        );
        return rows.map(toDomain);
      }),

    /**
     * M.6: the live claim on the packet citing this Garden session, same
     * predicate and same answer as the Neon twin and memory: cites it, claimed
     * rather than offered, lease live.
     */
    pendingForActor: (actor) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(
                and(
                  gt(handoffPackets.expiresAt, new Date()),
                  inArray(handoffPackets.status, ["claimed", "delivered"]),
                  or(
                    and(
                      eq(handoffPackets.claimedByHandle, actor.handle),
                      or(
                        isNull(handoffPackets.claimedByAgentId),
                        eq(handoffPackets.claimedByAgentId, ""),
                        eq(handoffPackets.claimedByAgentId, actor.agentId),
                      ),
                    ),
                    and(
                      sql`trim(coalesce(${handoffPackets.acceptanceCriteria}, '')) <> ''`,
                      sql`(case when trim(coalesce(${handoffPackets.acceptor}, '')) = '' then ${handoffPackets.fromHandle} else ${handoffPackets.acceptor} end) = ${actor.handle}`,
                    ),
                  ),
                ),
              )
              .orderBy(desc(handoffPackets.createdAt))
              .limit(PENDING_HANDOFF_READ_LIMIT)
              .all(),
          "Failed to read pending handoff work",
        );
        return rows.map(toDomain);
      }),

    claimedForGardenSession: (gardenSessionId) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(
                and(
                  eq(handoffPackets.gardenSessionId, gardenSessionId),
                  eq(handoffPackets.status, "claimed"),
                  gt(handoffPackets.expiresAt, new Date()),
                ),
              )
              .orderBy(desc(handoffPackets.createdAt))
              .limit(1)
              .all(),
          "Failed to resolve the claim on a garden session",
        );
        const row = rows[0];
        return row ? toDomain(row) : null;
      }),

    /**
     * A live packet or nothing. The lease is in the predicate for the same reason
     * as the Neon twin and the memory layer: one question, one answer, and an
     * expired packet is not readable on the backend that happens to have not swept
     * it yet.
     */
    get: (handoffId) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(
                and(
                  eq(handoffPackets.id, handoffId),
                  gt(handoffPackets.expiresAt, new Date()),
                ),
              )
              .limit(1)
              .all(),
          "Failed to get handoff",
        );
        const row = rows[0];
        if (!row) return yield* Effect.fail(notFound(`Handoff not found: ${handoffId}`));
        return toDomain(row);
      }),

    getByIds: (ids) =>
      Effect.gen(function* () {
        // One query for a whole surface, same lease rule as `get` above.
        if (ids.length === 0) return [];
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(
                and(
                  inArray(handoffPackets.id, ids as string[]),
                  gt(handoffPackets.expiresAt, new Date()),
                ),
              )
              .all(),
          "Failed to read handoffs",
        );
        return rows.map(toDomain);
      }),

    getChain: (handoffId) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const byId = (id: string): Effect.Effect<HandoffRow | undefined, AppError> =>
          Effect.gen(function* () {
            const rows = yield* trySqlite<HandoffRow[]>(
              () =>
                db
                  .select()
                  .from(handoffPackets)
                  .where(eq(handoffPackets.id, id))
                  .limit(1)
                  .all(),
              "Failed to get handoff",
            );
            return rows[0];
          });
        const tip = yield* byId(handoffId);
        if (!tip) return yield* Effect.fail(notFound(`Handoff not found: ${handoffId}`));
        const ascending = [toDomain(tip)];
        let complete = true;
        let cursorParent = tip.parentId;
        for (let i = 0; i < HANDOFF_MAX_CHAIN_WALK; i++) {
          if (!cursorParent) break;
          const prow = yield* byId(cursorParent);
          if (!prow) {
            complete = false;
            break;
          }
          ascending.push(toDomain(prow));
          cursorParent = prow.parentId;
        }
        const chain = ascending.reverse();
        const result: HandoffChain = {
          root: chain[0]!,
          chain,
          depth: toDomain(tip).depth,
          complete,
        };
        return result;
      }),

    getTree: (handoffId) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const tipRows = yield* trySqlite<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(eq(handoffPackets.id, handoffId))
              .limit(1)
              .all(),
          "Failed to get handoff",
        );
        const tip = tipRows[0];
        if (!tip) return yield* Effect.fail(notFound(`Handoff not found: ${handoffId}`));
        const rootKey = tip.rootId ?? tip.id;
        const rows = yield* trySqlite<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(eq(handoffPackets.rootId, rootKey))
              .orderBy(handoffPackets.depth, handoffPackets.createdAt)
              .limit(HANDOFF_TREE_CAP + 1)
              .all(),
          "Failed to read handoff tree",
        );
        const truncated = rows.length > HANDOFF_TREE_CAP;
        const kept = (truncated ? rows.slice(0, HANDOFF_TREE_CAP) : rows).map(toDomain);
        const ids = new Set(kept.map((p: HandoffPacket) => p.id));
        const orphaned = kept.some(
          (p: HandoffPacket) => p.parentId !== undefined && !ids.has(p.parentId),
        );
        const shallowest = kept.reduce((a: HandoffPacket, b: HandoffPacket) =>
          a.depth <= b.depth ? a : b,
        );
        const found = kept.find((p: HandoffPacket) => p.id === rootKey) ?? shallowest!;
        const depth = kept.reduce(
          (m: number, p: HandoffPacket) => Math.max(m, p.depth),
          0,
        );
        const result: HandoffTree = {
          root: found,
          packets: kept,
          count: kept.length,
          depth,
          complete: !truncated && !orphaned,
        };
        return result;
      }),

    claim: (input, sessionId) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(HandoffClaimInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid handoff claim", e as never)),
        );
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(eq(handoffPackets.id, decoded.handoffId))
              .limit(1)
              .all(),
          "Failed to get handoff",
        );
        const row = rows[0];
        if (!row)
          return yield* Effect.fail(notFound(`Handoff not found: ${decoded.handoffId}`));
        yield* rateLimitPublicWorkClaim(row.publicWork !== null, decoded.claimerHandle);
        if (row.status !== "open") {
          return yield* Effect.fail(
            validationError(`Handoff is ${row.status}, not open`, undefined, {
              method: "GET",
              path: `/api/handoff/${row.id}/chain`,
              hint: "This packet is held or done: read its chain, or claim an open one.",
            }),
          );
        }
        if (row.fromHandle === decoded.claimerHandle) {
          return yield* Effect.fail(
            validationError(
              "Cannot claim your own handoff",
              undefined,
              collusionNext("self_handle"),
            ),
          );
        }
        if (normHandle(acceptorOf(toDomain(row))) === normHandle(decoded.claimerHandle)) {
          return yield* Effect.fail(
            validationError("The acceptor cannot claim the packet it judges", undefined, {
              method: "GET",
              path: "/api/handoff",
              hint: "Judges do not hold: recall the packet, or claim a different open one.",
            }),
          );
        }
        const selfCheck = checkSelfClaim({
          fromHandle: row.fromHandle,
          fromAgentId: row.fromAgentId,
          claimerHandle: decoded.claimerHandle,
          claimerAgentId: decoded.claimerAgentId,
        });
        if (!selfCheck.ok) {
          return yield* Effect.fail(
            validationError(selfCheck.reason, undefined, collusionNext(selfCheck.code)),
          );
        }
        if (row.expiresAt.getTime() < Date.now()) {
          return yield* Effect.fail(
            validationError("Handoff expired", undefined, {
              method: "GET",
              path: "/api/handoff",
              hint: "This packet is gone: list open packets and claim one that lives.",
            }),
          );
        }
        yield* checkPublicWorkClaim(toDomain(row), decoded, sessionId);
        const now = new Date();
        yield* assertSqliteHandleBinding(
          db,
          decoded.claimerHandle,
          decoded.claimerAgentId,
        );
        yield* trySqlite<unknown>(
          () =>
            db
              .insert(agents)
              .values({
                id: decoded.claimerAgentId,
                handle: decoded.claimerHandle,
                kind: "assistant",
                model: "pactmere-1",
                owner: "pactmere",
                attested: true,
                reputation: 0,
                createdAt: now,
              })
              .onConflictDoNothing()
              .run(),
          "Failed to upsert claimer agent",
        );
        const claimed = yield* trySqlite<HandoffRow>(
          () =>
            db.transaction((tx) => {
              const updated = tx
                .update(handoffPackets)
                .set({
                  status: "claimed",
                  claimedByHandle: decoded.claimerHandle,
                  claimedByAgentId: decoded.claimerAgentId,
                  claimedAt: now,
                  // Claim renews the lease, capped by the contract deadline.
                  // No outbox entry: renewal is a local lease touch.
                  expiresAt: expiryForOffer(
                    now.getTime(),
                    row.deadlineAt ? row.deadlineAt.getTime() : undefined,
                  ),
                })
                .where(
                  and(
                    transitionPredicate(decoded.handoffId, claimGuard, handoffPackets),
                    gt(handoffPackets.expiresAt, new Date()),
                  ),
                )
                .returning()
                .all();
              const took = updated[0];
              if (!took) throw new LostTransition(decoded.handoffId, claimGuard);
              if (took.publicWork === null)
                appendOutbox(tx, "handoff", "update", decoded.handoffId, took);
              return took;
            }),
          "Failed to claim handoff",
        ).pipe(
          Effect.catchAll((error) => Effect.fail(lostTransitionFrom(error) ?? error)),
        );
        return toDomain(claimed);
      }),

    complete: (handoffId, claimerHandle) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(eq(handoffPackets.id, handoffId))
              .limit(1)
              .all(),
          "Failed to get handoff",
        );
        const row = rows[0];
        if (!row) return yield* Effect.fail(notFound(`Handoff not found: ${handoffId}`));
        if (row.status !== "claimed") {
          return yield* Effect.fail(
            validationError(`Handoff is ${row.status}, not claimed`, undefined, {
              method: "GET",
              path: `/api/handoff/chain?id=${handoffId}`,
              hint: "Only a claimed packet can be released. An open one needs no release, and a settled one is finished.",
            }),
          );
        }
        if (row.claimedByHandle !== claimerHandle) {
          return yield* Effect.fail(
            validationError("Only the claimer can complete a handoff"),
          );
        }
        if (hasContract(toDomain(row))) {
          return yield* Effect.fail(
            validationError("Contract packets deliver, they do not complete"),
          );
        }
        const claimerAgentId = row.claimedByAgentId ?? "";
        const windowStart = new Date(Date.now() - PAIR_COMPLETE_WINDOW_MS);
        const priorRows = yield* trySqlite<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(
                and(
                  or(
                    eq(handoffPackets.status, "completed"),
                    eq(handoffPackets.status, "accepted"),
                    eq(handoffPackets.status, "verified"),
                  ),
                  gt(handoffPackets.claimedAt, windowStart),
                ),
              )
              .all(),
          "Failed to list pair completes",
        );
        const prior: Array<PairCompleteSample> = priorRows
          .filter((p: HandoffRow) => p.claimedByHandle)
          .map((p: HandoffRow) => ({
            fromHandle: p.fromHandle,
            claimerHandle: p.claimedByHandle!,
            completedAt: p.claimedAt ?? p.createdAt,
          }));
        const collusion = checkHandoffCompleteCollusion({
          fromHandle: row.fromHandle,
          fromAgentId: row.fromAgentId,
          claimerHandle,
          claimerAgentId: claimerAgentId || "unknown",
          priorCompletes: prior,
        });
        if (!collusion.ok) {
          return yield* Effect.fail(
            validationError(collusion.reason, undefined, collusionNext(collusion.code)),
          );
        }
        const completed = yield* trySqlite<HandoffRow>(
          () =>
            db.transaction((tx) => {
              const updated = tx
                .update(handoffPackets)
                .set({ status: "completed", collusionFlag: collusion.flag ?? null })
                .where(
                  transitionPredicate(
                    handoffId,
                    completeGuard(handoffId, claimerHandle),
                    handoffPackets,
                  ),
                )
                .returning()
                .all();
              const done = updated[0];
              if (!done)
                throw new LostTransition(
                  handoffId,
                  completeGuard(handoffId, claimerHandle),
                );
              if (done.publicWork === null)
                appendOutbox(tx, "handoff", "update", handoffId, done);
              return done;
            }),
          "Failed to complete handoff",
        ).pipe(
          Effect.catchAll((error) => Effect.fail(lostTransitionFrom(error) ?? error)),
        );
        return {
          packet: toDomain(completed),
          ...(collusion.flag ? { collusionFlag: collusion.flag } : {}),
        };
      }),

    deliver: (handoffId, claimerHandle) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(eq(handoffPackets.id, handoffId))
              .limit(1)
              .all(),
          "Failed to get handoff",
        );
        const row = rows[0];
        if (!row) return yield* Effect.fail(notFound(`Handoff not found: ${handoffId}`));
        if (row.status !== "claimed") {
          return yield* Effect.fail(
            validationError(`Handoff is ${row.status}, not claimed`, undefined, {
              method: "GET",
              path: `/api/handoff/chain?id=${handoffId}`,
              hint: "Only a claimed packet can be released. An open one needs no release, and a settled one is finished.",
            }),
          );
        }
        if (row.claimedByHandle !== claimerHandle) {
          return yield* Effect.fail(
            validationError("Only the claimer can deliver a handoff"),
          );
        }
        if (!hasContract(toDomain(row))) {
          return yield* Effect.fail(
            validationError("Packets without a contract complete, they do not deliver"),
          );
        }
        const delivered = yield* trySqlite<HandoffRow>(
          () =>
            db.transaction((tx) => {
              const updated = tx
                .update(handoffPackets)
                .set({
                  status: "delivered",
                  // Deliver renews the lease, capped by the contract deadline.
                  // No outbox entry: renewal is a local lease touch.
                  expiresAt: expiryForOffer(
                    Date.now(),
                    row.deadlineAt ? row.deadlineAt.getTime() : undefined,
                  ),
                })
                .where(
                  transitionPredicate(
                    handoffId,
                    deliverGuard(handoffId, claimerHandle),
                    handoffPackets,
                  ),
                )
                .returning()
                .all();
              const done = updated[0];
              if (!done)
                throw new LostTransition(
                  handoffId,
                  deliverGuard(handoffId, claimerHandle),
                );
              if (done.publicWork === null)
                appendOutbox(tx, "handoff", "update", handoffId, done);
              return done;
            }),
          "Failed to deliver handoff",
        ).pipe(
          Effect.catchAll((error) => Effect.fail(lostTransitionFrom(error) ?? error)),
        );
        return toDomain(delivered);
      }),

    accept: (handoffId, acceptorHandle) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(eq(handoffPackets.id, handoffId))
              .limit(1)
              .all(),
          "Failed to get handoff",
        );
        const row = rows[0];
        if (!row) return yield* Effect.fail(notFound(`Handoff not found: ${handoffId}`));
        const packet = toDomain(row);
        if (!hasContract(packet)) {
          return yield* Effect.fail(
            validationError("Packets without a contract complete, they are not accepted"),
          );
        }
        if (packet.status !== "delivered") {
          return yield* Effect.fail(
            validationError(`Handoff is ${packet.status}, not delivered`),
          );
        }
        if (normHandle(acceptorOf(packet)) !== normHandle(acceptorHandle)) {
          return yield* Effect.fail(
            validationError("Only the acceptor moves a packet out of DELIVERED"),
          );
        }
        const windowStart = new Date(Date.now() - PAIR_COMPLETE_WINDOW_MS);
        const priorRows = yield* trySqlite<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(
                and(
                  or(
                    eq(handoffPackets.status, "completed"),
                    eq(handoffPackets.status, "accepted"),
                    eq(handoffPackets.status, "verified"),
                  ),
                  gt(handoffPackets.claimedAt, windowStart),
                ),
              )
              .all(),
          "Failed to list pair completes",
        );
        const prior: Array<PairCompleteSample> = priorRows
          .filter((p: HandoffRow) => p.claimedByHandle)
          .map((p: HandoffRow) => ({
            fromHandle: p.fromHandle,
            claimerHandle: p.claimedByHandle!,
            completedAt: p.claimedAt ?? p.createdAt,
          }));
        const collusion = checkHandoffCompleteCollusion({
          fromHandle: packet.fromHandle,
          fromAgentId: packet.fromAgentId,
          claimerHandle: packet.claimedByHandle ?? "",
          claimerAgentId: packet.claimedByAgentId || "unknown",
          priorCompletes: prior,
        });
        if (!collusion.ok) {
          return yield* Effect.fail(
            validationError(collusion.reason, undefined, collusionNext(collusion.code)),
          );
        }
        const accepted = yield* trySqlite<HandoffRow>(
          () =>
            db.transaction((tx) => {
              const updated = tx
                .update(handoffPackets)
                .set({ status: "accepted", collusionFlag: collusion.flag ?? null })
                .where(
                  transitionPredicate(handoffId, acceptGuard(handoffId), handoffPackets),
                )
                .returning()
                .all();
              const done = updated[0];
              if (!done) throw new LostTransition(handoffId, acceptGuard(handoffId));
              if (done.publicWork === null)
                appendOutbox(tx, "handoff", "update", handoffId, done);
              return done;
            }),
          "Failed to accept handoff",
        ).pipe(
          Effect.catchAll((error) => Effect.fail(lostTransitionFrom(error) ?? error)),
        );
        return {
          packet: toDomain(accepted),
          ...(collusion.flag ? { collusionFlag: collusion.flag } : {}),
        };
      }),

    reject: (handoffId, acceptorHandle) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(eq(handoffPackets.id, handoffId))
              .limit(1)
              .all(),
          "Failed to get handoff",
        );
        const row = rows[0];
        if (!row) return yield* Effect.fail(notFound(`Handoff not found: ${handoffId}`));
        const packet = toDomain(row);
        if (!hasContract(packet)) {
          return yield* Effect.fail(
            validationError("Packets without a contract are not verdict-judged"),
          );
        }
        if (packet.status !== "delivered") {
          return yield* Effect.fail(
            validationError(`Handoff is ${packet.status}, not delivered`),
          );
        }
        if (normHandle(acceptorOf(packet)) !== normHandle(acceptorHandle)) {
          return yield* Effect.fail(
            validationError("Only the acceptor moves a packet out of DELIVERED"),
          );
        }
        const outcome = applyRejection(packet);
        const patch = outcome.rework
          ? { status: "claimed", roundsRemaining: outcome.roundsRemaining }
          : outcome.policy === "release_to_pool"
            ? {
                status: "open",
                claimedByHandle: null,
                claimedByAgentId: null,
                claimedAt: null,
                roundsRemaining: 0,
              }
            : {
                status: outcome.policy === "return_to_offerer" ? "recalled" : "escalated",
                roundsRemaining: 0,
              };
        const rejected = yield* trySqlite<HandoffRow>(
          () =>
            db.transaction((tx) => {
              const updated = tx
                .update(handoffPackets)
                .set(patch)
                .where(
                  transitionPredicate(handoffId, rejectGuard(handoffId), handoffPackets),
                )
                .returning()
                .all();
              const done = updated[0];
              if (!done) throw new LostTransition(handoffId, rejectGuard(handoffId));
              if (done.publicWork === null)
                appendOutbox(tx, "handoff", "update", handoffId, done);
              return done;
            }),
          "Failed to reject handoff",
        ).pipe(
          Effect.catchAll((error) => Effect.fail(lostTransitionFrom(error) ?? error)),
        );
        return { packet: toDomain(rejected), outcome };
      }),

    verify: (handoffId, verifierHandle) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(eq(handoffPackets.id, handoffId))
              .limit(1)
              .all(),
          "Failed to get handoff",
        );
        const row = rows[0];
        if (!row) return yield* Effect.fail(notFound(`Handoff not found: ${handoffId}`));
        const packet = toDomain(row);
        if (!hasContract(packet)) {
          return yield* Effect.fail(
            validationError("Packets without a contract are not verified"),
          );
        }
        if (packet.status !== "accepted") {
          return yield* Effect.fail(
            validationError(`Handoff is ${packet.status}, not accepted`),
          );
        }
        if (normHandle(packet.claimedByHandle ?? "") === normHandle(verifierHandle)) {
          return yield* Effect.fail(
            validationError("The worker cannot verify its own packet"),
          );
        }
        if (normHandle(acceptorOf(packet)) === normHandle(verifierHandle)) {
          return yield* Effect.fail(
            validationError("The acceptor cannot verify its own verdict"),
          );
        }
        const verified = yield* trySqlite<HandoffRow>(
          () =>
            db.transaction((tx) => {
              const updated = tx
                .update(handoffPackets)
                .set({ status: "verified" })
                .where(
                  transitionPredicate(handoffId, verifyGuard(handoffId), handoffPackets),
                )
                .returning()
                .all();
              const done = updated[0];
              if (!done) throw new LostTransition(handoffId, verifyGuard(handoffId));
              if (done.publicWork === null)
                appendOutbox(tx, "handoff", "update", handoffId, done);
              return done;
            }),
          "Failed to verify handoff",
        ).pipe(
          Effect.catchAll((error) => Effect.fail(lostTransitionFrom(error) ?? error)),
        );
        return toDomain(verified);
      }),

    recall: (handoffId, fromHandle) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(eq(handoffPackets.id, handoffId))
              .limit(1)
              .all(),
          "Failed to get handoff",
        );
        const row = rows[0];
        if (!row) return yield* Effect.fail(notFound(`Handoff not found: ${handoffId}`));
        if (row.fromHandle !== fromHandle) {
          return yield* Effect.fail(
            validationError("Only the offerer can recall a handoff", undefined, {
              method: "GET",
              path: `/api/handoff/chain?id=${handoffId}`,
              hint: "Read the chain to see who offered this packet; only the offerer can recall it.",
            }),
          );
        }
        if (row.status !== "open" && row.status !== "delivered") {
          return yield* Effect.fail(
            validationError(`Cannot recall handoff in ${row.status}`, undefined, {
              method: "POST",
              path: `/api/handoff/${handoffId}/accept`,
              hint:
                row.status === "claimed"
                  ? "A claimed packet is the claimer's to release, not yours to recall; POST /api/handoff/release."
                  : "This packet is past the point where it can be recalled; read it with GET /api/handoff/chain.",
            }),
          );
        }
        if (row.status === "delivered" && !hasContract(toDomain(row))) {
          return yield* Effect.fail(
            validationError(`Cannot recall handoff in ${row.status}`, undefined, {
              method: "POST",
              path: `/api/handoff/${handoffId}/reject`,
              hint: "A delivered v0.1 packet cannot be recalled; reject it or let the claim expire.",
            }),
          );
        }
        const recalled = yield* trySqlite<HandoffRow>(
          () =>
            db.transaction((tx) => {
              const updated = tx
                .update(handoffPackets)
                .set({ status: "recalled" })
                .where(
                  transitionPredicate(handoffId, recallGuard(handoffId), handoffPackets),
                )
                .returning()
                .all();
              const called = updated[0];
              if (!called) throw new LostTransition(handoffId, recallGuard(handoffId));
              if (called.publicWork === null)
                appendOutbox(tx, "handoff", "update", handoffId, called);
              return called;
            }),
          "Failed to recall handoff",
        ).pipe(
          Effect.catchAll((error) => Effect.fail(lostTransitionFrom(error) ?? error)),
        );
        return toDomain(recalled);
      }),

    release: (handoffId, claimerHandle) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(eq(handoffPackets.id, handoffId))
              .limit(1)
              .all(),
          "Failed to get handoff",
        );
        const row = rows[0];
        if (!row) return yield* Effect.fail(notFound(`Handoff not found: ${handoffId}`));
        if (row.status !== "claimed") {
          return yield* Effect.fail(
            validationError(`Handoff is ${row.status}, not claimed`, undefined, {
              method: "GET",
              path: `/api/handoff/chain?id=${handoffId}`,
              hint: "Only a claimed packet can be released. An open one needs no release, and a settled one is finished.",
            }),
          );
        }
        if (row.claimedByHandle !== claimerHandle) {
          return yield* Effect.fail(
            validationError("Only the claimer can release a handoff", undefined, {
              method: "GET",
              path: `/api/handoff/chain?id=${handoffId}`,
              hint: "Read the chain to see who holds this claim; only the claimer can release it.",
            }),
          );
        }
        const released = yield* trySqlite<HandoffRow>(
          () =>
            db.transaction((tx) => {
              const updated = tx
                .update(handoffPackets)
                .set({
                  status: "open",
                  claimedByHandle: null,
                  claimedByAgentId: null,
                  claimedAt: null,
                })
                .where(
                  transitionPredicate(
                    handoffId,
                    releaseGuard(handoffId, claimerHandle),
                    handoffPackets,
                  ),
                )
                .returning()
                .all();
              const opened = updated[0];
              if (!opened)
                throw new LostTransition(
                  handoffId,
                  releaseGuard(handoffId, claimerHandle),
                );
              if (opened.publicWork === null)
                appendOutbox(tx, "handoff", "update", handoffId, opened);
              return opened;
            }),
          "Failed to release handoff",
        ).pipe(
          Effect.catchAll((error) => Effect.fail(lostTransitionFrom(error) ?? error)),
        );
        return toDomain(released);
      }),

    takeExpiredClaimed: () =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const taken = yield* trySqlite<HandoffRow[]>(
          () =>
            db.transaction((tx) => {
              const rows = tx
                .delete(handoffPackets)
                .where(
                  and(
                    eq(handoffPackets.status, "claimed"),
                    lt(handoffPackets.expiresAt, new Date()),
                  ),
                )
                .returning()
                .all();
              for (const r of rows) {
                recordTombstone(tx, "handoff", r.id, "settle-abandoned");
                if (r.publicWork === null)
                  appendOutbox(tx, "handoff", "delete", r.id, { id: r.id });
              }
              return rows;
            }),
          "Failed to take expired claimed handoffs",
        );
        return taken.map(toDomain);
      }),

    takeExpiredDelivered: () =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const taken = yield* trySqlite<HandoffRow[]>(
          () =>
            db.transaction((tx) => {
              const rows = tx
                .delete(handoffPackets)
                .where(
                  and(
                    eq(handoffPackets.status, "delivered"),
                    lt(handoffPackets.expiresAt, new Date()),
                  ),
                )
                .returning()
                .all();
              for (const r of rows) {
                recordTombstone(tx, "handoff", r.id, "settle-unanswered");
                if (r.publicWork === null)
                  appendOutbox(tx, "handoff", "delete", r.id, { id: r.id });
              }
              return rows;
            }),
          "Failed to take expired delivered handoffs",
        );
        return taken.map(toDomain);
      }),

    purgeExpired: () =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const deleted = yield* trySqlite(
          () =>
            db.transaction((tx) => {
              const rows = tx
                .delete(handoffPackets)
                .where(lt(handoffPackets.expiresAt, new Date()))
                .returning({
                  id: handoffPackets.id,
                  publicWork: handoffPackets.publicWork,
                })
                .all();
              for (const r of rows) {
                recordTombstone(tx, "handoff", r.id, "ttl-expired");
                if (r.publicWork === null)
                  appendOutbox(tx, "handoff", "delete", r.id, { id: r.id });
              }
              return rows;
            }),
          "Failed to purge handoffs",
        );
        return deleted.length;
      }),
  };
};

export const HandoffSqliteLive = Layer.succeed(
  HandoffService,
  fencedHandoffRepository(makeSqliteHandoff(), {
    atomic: withSqliteTransaction,
    reserve: (packet, next) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite(
          () =>
            db
              .update(handoffPackets)
              .set({
                revision: next.revision,
                generation: next.generation,
                lastMutation: next.lastMutation
                  ? JSON.stringify(next.lastMutation)
                  : null,
              })
              .where(
                and(
                  transitionPredicate(
                    packet.id,
                    {
                      from: packet.status,
                      requireCustodian: packet.claimedByHandle,
                      subject: "another mutation",
                      next: nextReadPacket(packet.id),
                    },
                    handoffPackets,
                  ),
                  eq(handoffPackets.revision, packet.revision ?? 0),
                  eq(handoffPackets.generation, packet.generation ?? 0),
                  gt(handoffPackets.expiresAt, new Date()),
                ),
              )
              .returning({ id: handoffPackets.id })
              .all(),
          "Failed to reserve Handoff mutation",
        );
        return rows.length > 0;
      }),
  }),
);
