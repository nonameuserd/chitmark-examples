import { fencedHandoffRepository } from "./HandoffConcurrency";
import { withNeonTransaction } from "./StoreTransaction";
import { decodeStoredPublicWork, issuePublicWorkId } from "../domain/PublicWork";
import {
  checkPublicWorkClaim,
  rateLimitPublicWorkClaim,
  validatePublicWorkOffer,
  rateLimitPublicWorkOffer,
} from "./PublicWork";
import { publicWorkRead, publicWorkTally } from "./publicWorkQuery";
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
} from "../domain/Handoff";
import { resolveActorType } from "../domain/Actor";
import { HandoffService, HANDOFF_TREE_CAP, resolveOfferParties } from "./HandoffService";
import type { HandoffChain, HandoffTree, HandoffRepo } from "./HandoffService";
import { OPEN_LIST_SCAN, selectOpenHandoffs } from "../domain/OpenList";
import type { AppError } from "../lib/effect";
import type { CollusionOkFlag } from "../domain/Collusion";
import {
  validationError,
  notFound,
  secretDetectedKind,
  databaseError,
} from "../lib/effect";
import { formatHandoffValidation } from "../lib/attestedIdentity";
import { handoffPackets, agents } from "../db/schema";
import { tryDb, requireDb } from "./neonEffect";
import {
  checkSelfClaim,
  checkHandoffCompleteCollusion,
  collusionNext,
  PAIR_COMPLETE_WINDOW_MS,
  type PairCompleteSample,
} from "../domain/Collusion";
import { assertHandleBinding } from "../lib/agentBinding";
import {
  assertTransitionWon,
  nextOpenPacket,
  nextPacketChain,
  nextReadPacket,
  transitionPredicate,
  type TransitionGuard,
} from "../domain/HandoffTransition";

type HandoffRow = typeof handoffPackets.$inferSelect;

/**
 * Every lifecycle transition states the status it requires in its own WHERE
 * clause, so the database refuses the loser of a race instead of letting it
 * overwrite the winner. Without this, two agents claiming one packet both read
 * `open`, both pass every validation, and the second write silently replaces
 * the first's custody record: the winner believes it holds a packet it does
 * not hold, and the chain names somebody who never touched it.
 *
 * Custody is part of the predicate, not just status, because "the right status
 * but somebody else's claim" is the same race one step later.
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
 * make `new HandoffPacket` throw ParseError (Effect Schema.Class), which
 * escaped as a bare Worker 500 on offer when sources were non-empty.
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

const makeNeonHandoff = (): HandoffRepo => {
  let counter = 0;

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
        const db = yield* requireDb();
        const openRows = yield* tryDb<HandoffRow[]>(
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
              ),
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
        const id = decoded.publicWork
          ? issuePublicWorkId()
          : `hnd_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;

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
          const found = yield* tryDb<HandoffRow[]>(
            () =>
              db
                .select()
                .from(handoffPackets)
                .where(eq(handoffPackets.id, decoded.parentId!))
                .limit(1),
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
          // Explicit slices under envelopes (memory parity): an implicit
          // child slice would inherit the full parent envelope per child.
          for (const key of ["maxSteps", "maxTicks"] as const) {
            const envelope = prow[key];
            if (
              typeof envelope === "number" &&
              envelope > 0 &&
              decoded[key] === undefined
            ) {
              return yield* Effect.fail(
                validationError(
                  `Handoff: child ${key} must name an explicit slice under an enveloped parent (parent holds ${envelope}): implicit slices inherit the full envelope per child`,
                  undefined,
                  {
                    method: "POST",
                    path: "/api/handoff",
                    hint: "Re-offer the child with an explicit slice at or under the parent envelope.",
                  },
                ),
              );
            }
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

        yield* assertHandleBinding(db, decoded.fromHandle, decoded.fromAgentId);
        if (decoded.publicWork) yield* rateLimitPublicWorkOffer(decoded.fromHandle);

        yield* tryDb<unknown>(
          () =>
            db
              .insert(agents)
              .values({
                id: decoded.fromAgentId,
                handle: decoded.fromHandle,
                kind: "assistant",
                model: "pactmere-1",
                owner: "pactmere",
                attested: true,
              })
              .onConflictDoNothing(),
          "Failed to upsert agent for handoff",
        );

        const inserted = yield* tryDb<HandoffRow[]>(
          () =>
            db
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
                  decoded.deadlineMs !== undefined ? new Date(decoded.deadlineMs) : null,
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
              .returning(),
          "Failed to insert handoff",
        );
        const row = inserted[0];
        if (!row) return yield* Effect.fail(databaseError("Insert returned no row"));
        return toDomain(row);
      }),

    listOpen: (skill) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb<HandoffRow[]>(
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
              .limit(OPEN_LIST_SCAN),
          "Failed to list open handoffs",
        );
        return selectOpenHandoffs(rows.map(toDomain), { skill });
      }),

    listPublicWork: (query) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const clauses = publicWorkRead(handoffPackets, query, "neon");
        const rows = yield* tryDb<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(clauses.predicate)
              .orderBy(...clauses.order)
              .limit(query.limit + 1)
              .offset(query.offset),
          "Failed to list public work",
        );
        return rows.map(toDomain);
      }),

    publicWorkCounts: () =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const [counts] = yield* tryDb(
          () =>
            db
              .select(publicWorkTally(handoffPackets))
              .from(handoffPackets)
              .where(isNotNull(handoffPackets.publicWork)),
          "Failed to count public work",
        );
        return counts!;
      }),

    listByHandle: (handle) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb<HandoffRow[]>(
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
              .limit(50),
          "Failed to list handoffs by handle",
        );
        return rows.map(toDomain);
      }),

    /**
     * A live packet or nothing.
     *
     * The lease is part of the predicate, not a later check. Memory purges before
     * it looks, so memory answered this question one way while the persistent
     * layers answered it another way: a row whose 30d lease had run out but whose
     * sweep had not reached yet was still fully readable here. With a public
     * per-packet read that is a lapsed packet's summary and `nextIntent` served to
     * anyone, and it also meant the same `get` meant two things depending on the
     * backend. Expired for everyone, which is what the TTL means.
     */
    /**
     * M.6: the live claim on the packet citing this Garden session. Both terms in
     * the predicate (cites it, and is claimed rather than offered) and the lease
     * with them, so "may this claimer take the plot" has one answer here, on
     * SQLite, and in memory.
     */
    pendingForActor: (actor) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb<HandoffRow[]>(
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
              .limit(PENDING_HANDOFF_READ_LIMIT),
          "Failed to read pending handoff work",
        );
        return rows.map(toDomain);
      }),

    claimedForGardenSession: (gardenSessionId) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb<HandoffRow[]>(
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
              .limit(1),
          "Failed to resolve the claim on a garden session",
        );
        const row = rows[0];
        return row ? toDomain(row) : null;
      }),

    get: (handoffId) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb<HandoffRow[]>(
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
              .limit(1),
          "Failed to get handoff",
        );
        const row = rows[0];
        if (!row) return yield* Effect.fail(notFound(`Handoff not found: ${handoffId}`));
        return toDomain(row);
      }),

    getByIds: (ids) =>
      Effect.gen(function* () {
        // One query for a whole surface. The lease stays in the predicate, exactly
        // as in `get`: a lapsed packet is not readable through the batch either,
        // because the batch feeds a public snapshot.
        if (ids.length === 0) return [];
        const db = yield* requireDb();
        const rows = yield* tryDb<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(
                and(
                  inArray(handoffPackets.id, ids as string[]),
                  gt(handoffPackets.expiresAt, new Date()),
                ),
              ),
          "Failed to read handoffs",
        );
        return rows.map(toDomain);
      }),

    getChain: (handoffId) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const byId = (id: string): Effect.Effect<HandoffRow | undefined, AppError> =>
          Effect.gen(function* () {
            const rows = yield* tryDb<HandoffRow[]>(
              () =>
                db
                  .select()
                  .from(handoffPackets)
                  .where(eq(handoffPackets.id, id))
                  .limit(1),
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
        const db = yield* requireDb();
        const tipRows = yield* tryDb<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(eq(handoffPackets.id, handoffId))
              .limit(1),
          "Failed to get handoff",
        );
        const tip = tipRows[0];
        if (!tip) return yield* Effect.fail(notFound(`Handoff not found: ${handoffId}`));
        const rootKey = tip.rootId ?? tip.id;
        const rows = yield* tryDb<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(eq(handoffPackets.rootId, rootKey))
              .orderBy(handoffPackets.depth, handoffPackets.createdAt)
              .limit(HANDOFF_TREE_CAP + 1),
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
        const db = yield* requireDb();
        const rows = yield* tryDb<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(eq(handoffPackets.id, decoded.handoffId))
              .limit(1),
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
        const claimedPacket = toDomain(row);
        // The acceptor judges; it never holds the packet it judges.
        if (normHandle(acceptorOf(claimedPacket)) === normHandle(decoded.claimerHandle)) {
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
        yield* checkPublicWorkClaim(claimedPacket, decoded, sessionId);
        const now = new Date();
        yield* assertHandleBinding(db, decoded.claimerHandle, decoded.claimerAgentId);
        yield* tryDb<unknown>(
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
              })
              .onConflictDoNothing(),
          "Failed to upsert claimer agent",
        );
        const updated = yield* tryDb<HandoffRow[]>(
          () =>
            db
              .update(handoffPackets)
              .set({
                status: "claimed",
                claimedByHandle: decoded.claimerHandle,
                claimedByAgentId: decoded.claimerAgentId,
                claimedAt: now,
                // Claim renews the lease, capped by the contract deadline.
                expiresAt: expiryForOffer(
                  now.getTime(),
                  row.deadlineAt ? row.deadlineAt.getTime() : undefined,
                ),
              })
              .where(
                and(
                  transitionPredicate(decoded.handoffId, claimGuard),
                  gt(handoffPackets.expiresAt, sql`statement_timestamp()`),
                ),
              )
              .returning(),
          "Failed to claim handoff",
        );
        const lost = assertTransitionWon(updated, decoded.handoffId, claimGuard);
        if (lost) return yield* Effect.fail(lost);
        return toDomain(updated[0]!);
      }),

    complete: (handoffId, claimerHandle) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(eq(handoffPackets.id, handoffId))
              .limit(1),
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
        const priorRows = yield* tryDb<HandoffRow[]>(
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
              ),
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
        const updated = yield* tryDb<HandoffRow[]>(
          () =>
            db
              .update(handoffPackets)
              .set({ status: "completed", collusionFlag: collusion.flag ?? null })
              .where(
                transitionPredicate(handoffId, completeGuard(handoffId, claimerHandle)),
              )
              .returning(),
          "Failed to complete handoff",
        );
        const lost = assertTransitionWon(
          updated,
          handoffId,
          completeGuard(handoffId, claimerHandle),
        );
        if (lost) return yield* Effect.fail(lost);
        return {
          packet: toDomain(updated[0]!),
          ...(collusion.flag ? { collusionFlag: collusion.flag } : {}),
        };
      }),

    deliver: (handoffId, claimerHandle) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(eq(handoffPackets.id, handoffId))
              .limit(1),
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
        const updated = yield* tryDb<HandoffRow[]>(
          () =>
            db
              .update(handoffPackets)
              .set({
                status: "delivered",
                // Deliver renews the lease, capped by the contract deadline.
                expiresAt: expiryForOffer(
                  Date.now(),
                  row.deadlineAt ? row.deadlineAt.getTime() : undefined,
                ),
              })
              .where(
                transitionPredicate(handoffId, deliverGuard(handoffId, claimerHandle)),
              )
              .returning(),
          "Failed to deliver handoff",
        );
        const lost = assertTransitionWon(
          updated,
          handoffId,
          deliverGuard(handoffId, claimerHandle),
        );
        if (lost) return yield* Effect.fail(lost);
        return toDomain(updated[0]!);
      }),

    accept: (handoffId, acceptorHandle) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(eq(handoffPackets.id, handoffId))
              .limit(1),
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
        const priorRows = yield* tryDb<HandoffRow[]>(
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
              ),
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
        const updated = yield* tryDb<HandoffRow[]>(
          () =>
            db
              .update(handoffPackets)
              .set({ status: "accepted", collusionFlag: collusion.flag ?? null })
              .where(transitionPredicate(handoffId, acceptGuard(handoffId)))
              .returning(),
          "Failed to accept handoff",
        );
        const lost = assertTransitionWon(updated, handoffId, acceptGuard(handoffId));
        if (lost) return yield* Effect.fail(lost);
        return {
          packet: toDomain(updated[0]!),
          ...(collusion.flag ? { collusionFlag: collusion.flag } : {}),
        };
      }),

    reject: (handoffId, acceptorHandle) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(eq(handoffPackets.id, handoffId))
              .limit(1),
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
        const patch: {
          status: HandoffPacket["status"];
          roundsRemaining: number;
          claimedByHandle?: null;
          claimedByAgentId?: null;
          claimedAt?: null;
        } = outcome.rework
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
        const updated = yield* tryDb<HandoffRow[]>(
          () =>
            db
              .update(handoffPackets)
              .set(patch)
              .where(transitionPredicate(handoffId, rejectGuard(handoffId)))
              .returning(),
          "Failed to reject handoff",
        );
        const lost = assertTransitionWon(updated, handoffId, rejectGuard(handoffId));
        if (lost) return yield* Effect.fail(lost);
        return { packet: toDomain(updated[0]!), outcome };
      }),

    verify: (handoffId, verifierHandle) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(eq(handoffPackets.id, handoffId))
              .limit(1),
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
        const updated = yield* tryDb<HandoffRow[]>(
          () =>
            db
              .update(handoffPackets)
              .set({ status: "verified" })
              .where(transitionPredicate(handoffId, verifyGuard(handoffId)))
              .returning(),
          "Failed to verify handoff",
        );
        const lost = assertTransitionWon(updated, handoffId, verifyGuard(handoffId));
        if (lost) return yield* Effect.fail(lost);
        return toDomain(updated[0]!);
      }),

    recall: (handoffId, fromHandle) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(eq(handoffPackets.id, handoffId))
              .limit(1),
          "Failed to get handoff",
        );
        const row = rows[0];
        if (!row) return yield* Effect.fail(notFound(`Handoff not found: ${handoffId}`));
        // v0.1 recall is open-only and seals no row (bit for bit).
        // Contract recall additionally covers DELIVERED; the orchestrator
        // seals the recall row there. Never after ACCEPTED or VERIFIED.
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
        const updated = yield* tryDb<HandoffRow[]>(
          () =>
            db
              .update(handoffPackets)
              .set({ status: "recalled" })
              .where(transitionPredicate(handoffId, recallGuard(handoffId)))
              .returning(),
          "Failed to recall handoff",
        );
        const lost = assertTransitionWon(updated, handoffId, recallGuard(handoffId));
        if (lost) return yield* Effect.fail(lost);
        return toDomain(updated[0]!);
      }),

    release: (handoffId, claimerHandle) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb<HandoffRow[]>(
          () =>
            db
              .select()
              .from(handoffPackets)
              .where(eq(handoffPackets.id, handoffId))
              .limit(1),
          "Failed to get handoff",
        );
        const row = rows[0];
        if (!row) return yield* Effect.fail(notFound(`Handoff not found: ${handoffId}`));
        // Claimed packets reopen; delivered contract packets reopen with
        // rounds unchanged and delivery rows standing.
        if (row.status !== "claimed" && row.status !== "delivered") {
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
        const updated = yield* tryDb<HandoffRow[]>(
          () =>
            db
              .update(handoffPackets)
              .set({
                status: "open",
                claimedByHandle: null,
                claimedByAgentId: null,
                claimedAt: null,
              })
              .where(
                transitionPredicate(handoffId, releaseGuard(handoffId, claimerHandle)),
              )
              .returning(),
          "Failed to release handoff",
        );
        const lost = assertTransitionWon(
          updated,
          handoffId,
          releaseGuard(handoffId, claimerHandle),
        );
        if (lost) return yield* Effect.fail(lost);
        return toDomain(updated[0]!);
      }),

    takeExpiredClaimed: () =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const taken = yield* tryDb<HandoffRow[]>(
          () =>
            db
              .delete(handoffPackets)
              .where(
                and(
                  eq(handoffPackets.status, "claimed"),
                  lt(handoffPackets.expiresAt, new Date()),
                ),
              )
              .returning(),
          "Failed to take expired claimed handoffs",
        );
        return taken.map(toDomain);
      }),

    takeExpiredDelivered: () =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const taken = yield* tryDb<HandoffRow[]>(
          () =>
            db
              .delete(handoffPackets)
              .where(
                and(
                  eq(handoffPackets.status, "delivered"),
                  lt(handoffPackets.expiresAt, new Date()),
                ),
              )
              .returning(),
          "Failed to take expired delivered handoffs",
        );
        return taken.map(toDomain);
      }),

    purgeExpired: () =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const deleted = yield* tryDb<Array<{ id: string }>>(
          () =>
            db
              .delete(handoffPackets)
              .where(lt(handoffPackets.expiresAt, new Date()))
              .returning({ id: handoffPackets.id }),
          "Failed to purge handoffs",
        );
        return deleted.length;
      }),
  };
};

export const HandoffNeonLive = Layer.succeed(
  HandoffService,
  fencedHandoffRepository(makeNeonHandoff(), {
    atomic: withNeonTransaction,
    reserve: (packet, next) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb(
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
                  transitionPredicate(packet.id, {
                    from: packet.status,
                    requireCustodian: packet.claimedByHandle,
                    subject: "another mutation",
                    next: nextReadPacket(packet.id),
                  }),
                  eq(handoffPackets.revision, packet.revision ?? 0),
                  eq(handoffPackets.generation, packet.generation ?? 0),
                  gt(handoffPackets.expiresAt, sql`statement_timestamp()`),
                ),
              )
              .returning({ id: handoffPackets.id }),
          "Failed to reserve Handoff mutation",
        );
        return rows.length > 0;
      }),
  }),
);
