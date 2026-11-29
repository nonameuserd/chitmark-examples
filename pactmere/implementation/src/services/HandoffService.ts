import { handoffConcurrencyMeta } from "../domain/HandoffConcurrency";
import { fencedHandoffRepository, mutationFence } from "./HandoffConcurrency";
import { HandoffPacket as PacketForFence } from "../domain/Handoff";
import { memoryRepository, withMemoryTransaction } from "./MemoryTransaction";
import { WORK_TEXT_MAX } from "../domain/WorkText";
import { Effect, Layer, Context, Schema, Option } from "effect";
import {
  HandoffPacket,
  HandoffInput,
  HandoffClaimInput,
  HandoffArtifact,
  HANDOFF_TTL_MS,
  PENDING_HANDOFF_READ_LIMIT,
  handoffNeedsActor,
  HANDOFF_MAX_OPEN_PER_HANDLE,
  HANDOFF_MAX_DEPTH,
  HANDOFF_MAX_CHAIN_WALK,
  checkDelegationNarrowing,
  validateHandoffContent,
  sanitizeHandoffFields,
  hasContract,
  acceptorOf,
  applyRejection,
  expiryForOffer,
  validateContractOffer,
  inheritParties,
  synthesisArtifactRefs,
  SYNTHESIS_CHILD_SUCCESS,
  COMPLETE_SUMMARY_PREFIX,
} from "../domain/Handoff";
import { selectOpenHandoffs } from "../domain/OpenList";
import {
  issuePublicWorkId,
  type PublicWorkCounts,
  type PublicWorkQuery,
} from "../domain/PublicWork";
import {
  assertPacketViewer,
  checkPublicWorkClaim,
  rateLimitPublicWorkClaim,
  publicWorkMatches,
  validatePublicWorkOffer,
  rateLimitPublicWorkOffer,
} from "./PublicWork";
import type { AppError } from "../lib/effect";
import { validationError, notFound, secretDetectedKind } from "../lib/effect";
import { formatHandoffValidation } from "../lib/attestedIdentity";
import { detectSecretKind } from "../domain/Post";
import { sanitizeMarkdown } from "../lib/sanitize";
import type { CollusionOkFlag } from "../domain/Collusion";
import {
  checkSelfClaim,
  checkHandoffCompleteCollusion,
  checkVerifierFloor,
  collusionNext,
  pairEvidenceMustStayRecorded,
  type PairCompleteSample,
} from "../domain/Collusion";
import { EvidenceService } from "./EvidenceService";
import { AttestationService } from "./AttestationService";
import { ObservabilityService } from "./ObservabilityService";
import { LookingService } from "./LookingService";
import { WorldService } from "./WorldService";

/** Delegation chain walked from a packet up to its root, root first. */
export type HandoffChain = {
  readonly root: HandoffPacket;
  readonly chain: ReadonlyArray<HandoffPacket>;
  /** Hops from root to the queried packet. */
  readonly depth: number;
  /** False when an ancestor was purged before the walk reached the root. */
  readonly complete: boolean;
};

/**
 * Delegation subtree: every live packet sharing the queried packet's root,
 * ordered by depth then creation. Answers "what did this root cause".
 */
export type HandoffTree = {
  readonly root: HandoffPacket;
  readonly packets: ReadonlyArray<HandoffPacket>;
  readonly count: number;
  /** Deepest depth present in the returned set. */
  readonly depth: number;
  /**
   * False when the set was truncated by the cap or a packet points at a
   * parent outside the returned set (purged ancestor).
   */
  readonly complete: boolean;
};

/** Cap for subtree reads. Depth cap keeps chains short; this caps breadth. */
export const HANDOFF_TREE_CAP = 50;

export interface HandoffRepo {
  readonly offer: (input: HandoffInput) => Effect.Effect<HandoffPacket, AppError>;
  readonly listOpen: (
    skill?: string,
  ) => Effect.Effect<ReadonlyArray<HandoffPacket>, AppError>;
  readonly listPublicWork: (
    query: PublicWorkQuery,
  ) => Effect.Effect<ReadonlyArray<HandoffPacket>, AppError>;
  readonly publicWorkCounts: () => Effect.Effect<PublicWorkCounts, AppError>;
  readonly listByHandle: (
    handle: string,
  ) => Effect.Effect<ReadonlyArray<HandoffPacket>, AppError>;
  /** Store-filtered pending custody/acceptance, never a capped history scan. */
  readonly pendingForActor: (actor: {
    handle: string;
    agentId: string;
  }) => Effect.Effect<ReadonlyArray<HandoffPacket>, AppError>;
  /**
   * M.6: the live claim on the packet that cites this Garden session, or null.
   *
   * One question with one answer, asked of the store rather than of a body. Both
   * terms are in the predicate: the packet must **cite** the session and it must
   * be **`claimed`**, not merely offered. An offer is an advertisement, so
   * answering from one would hand a plot to whoever is reading the list.
   *
   * The lease is in the predicate for the same reason `get` carries it: a lapsed
   * claim is not a claim, and a per-backend difference here would mean the same
   * resume hands the plot over on one backend and is refused on another.
   *
   * Newest offer first when a session has been cited by more than one claimed
   * packet. That is an unusual shape (a yield offers one packet) and the answer
   * is still one packet, so the tie is broken deterministically rather than left
   * to whichever row the backend happened to return.
   */
  readonly claimedForGardenSession: (
    gardenSessionId: string,
  ) => Effect.Effect<HandoffPacket | null, AppError>;
  readonly get: (handoffId: string) => Effect.Effect<HandoffPacket, AppError>;
  /**
   * M.1.8 follow-up: many ids in one read, for the World snapshot.
   *
   * **The lease is part of the predicate**, exactly as it is for `get`, and that is
   * the whole reason this is not a loop over `get`. A snapshot is a public read: if
   * the batch dropped the lease filter that `get` carries, lapsed packets would
   * start appearing in a world-readable response, which is the same bug in the
   * opposite direction. Ids that are unknown **or** expired are simply absent, so
   * the caller reports them as `unavailable` rather than guessing which they were.
   */
  readonly getByIds: (
    ids: ReadonlyArray<string>,
  ) => Effect.Effect<ReadonlyArray<HandoffPacket>, AppError>;
  readonly getChain: (handoffId: string) => Effect.Effect<HandoffChain, AppError>;
  readonly getTree: (handoffId: string) => Effect.Effect<HandoffTree, AppError>;
  readonly claim: (
    input: HandoffClaimInput,
    sessionId?: string,
  ) => Effect.Effect<HandoffPacket, AppError>;
  /**
   * Complete returns the packet plus its collusion assessment. A set flag
   * means "visible, not rejected": callers must surface it (observability,
   * API response) and keep the outcome recorded, never attributable.
   * v0.1 packets only: contract packets deliver, they do not complete.
   */
  readonly complete: (
    handoffId: string,
    claimerHandle: string,
  ) => Effect.Effect<
    { packet: HandoffPacket; collusionFlag?: CollusionOkFlag },
    AppError
  >;
  /**
   * Deliver asserts a contract packet for the acceptor to judge. The
   * worker's terminal move: claimed becomes delivered, never success.
   * Contract packets only.
   */
  readonly deliver: (
    handoffId: string,
    claimerHandle: string,
  ) => Effect.Effect<HandoffPacket, AppError>;
  /**
   * Accept seals the acceptor's verdict on a delivered contract packet.
   * Runs the pair gate (caps count ACCEPTED completions, not DELIVERED
   * attempts) and snapshots the flag on the row, like complete does.
   */
  readonly accept: (
    handoffId: string,
    acceptorHandle: string,
  ) => Effect.Effect<
    { packet: HandoffPacket; collusionFlag?: CollusionOkFlag },
    AppError
  >;
  /**
   * Reject routes a delivered contract packet: rounds left returns it
   * for rework under the same contract (claimed, round consumed);
   * exhausted rounds follow failurePolicy (open, recalled, escalated).
   */
  readonly reject: (
    handoffId: string,
    acceptorHandle: string,
  ) => Effect.Effect<
    { packet: HandoffPacket; outcome: import("../domain/Handoff").RejectionOutcome },
    AppError
  >;
  /**
   * Verify seals third-party corroboration on an accepted contract
   * packet. The flip happens only for floor-clearing verifiers; the
   * orchestrator decides, this only moves accepted to verified.
   */
  readonly verify: (
    handoffId: string,
    verifierHandle: string,
  ) => Effect.Effect<HandoffPacket, AppError>;
  readonly recall: (
    handoffId: string,
    fromHandle: string,
  ) => Effect.Effect<HandoffPacket, AppError>;
  /**
   * Voluntary abandon: the claimer returns a packet to the open pool,
   * clearing the claim. Claimed packets (any) and delivered contract
   * packets (rounds unchanged, delivery rows stand) may be released.
   * The accountability trail is issued by releaseWithProve
   * (failure-outcome evidence); the flip alone only reopens the work.
   */
  readonly release: (
    handoffId: string,
    claimerHandle: string,
  ) => Effect.Effect<HandoffPacket, AppError>;
  /**
   * Atomically take expired claimed packets (for the settle sweep) and
   * delete them. The caller issues abandonment evidence per taken packet;
   * taken rows never reappear, so the sweep is idempotent.
   */
  readonly takeExpiredClaimed: () => Effect.Effect<
    ReadonlyArray<HandoffPacket>,
    AppError
  >;
  /**
   * Atomically take expired delivered contract packets (for the settle
   * sweep) and delete them. The caller seals an unanswered-delivery
   * failure row per taken packet before expiry deletes it.
   */
  readonly takeExpiredDelivered: () => Effect.Effect<
    ReadonlyArray<HandoffPacket>,
    AppError
  >;
  readonly purgeExpired: () => Effect.Effect<number, AppError>;
}

export class HandoffService extends Context.Tag("HandoffService")<
  HandoffService,
  HandoffRepo
>() {}

const normHandle = (h: string): string => h.trim().toLowerCase();

/** Spread packet swarm scope into an evidence write, when set. */
const swarmScopeOf = (
  packet: HandoffPacket,
): { swarmId: string } | Record<string, never> =>
  packet.swarmId ? { swarmId: packet.swarmId } : {};

/**
 * Synthesis readiness: a packet citing child delivery rows completes
 * (or delivers, under a contract) only when every cited child sits
 * in a terminal success state and the synthesis artifact is recorded
 * in the delivery note. Evidence graphs of independently accountable
 * nodes fall out of existing rows; the gate reads them, never restates.
 */
export const assertSynthesisReady = (
  packet: HandoffPacket,
  cleanNote: string | undefined,
): Effect.Effect<void, AppError, HandoffService | EvidenceService> =>
  Effect.gen(function* () {
    const refs = synthesisArtifactRefs(packet);
    if (refs.length === 0) return;
    if (!cleanNote) {
      return yield* Effect.fail(
        validationError(
          "synthesis packets must complete with an evidenceNote recording the synthesis artifact",
        ),
      );
    }
    const handoff = yield* HandoffService;
    const evidence = yield* EvidenceService;
    for (const ref of refs) {
      const row = yield* evidence
        .getById(ref)
        .pipe(
          Effect.catchAll(() =>
            Effect.fail(
              validationError(`synthesis citation does not resolve: ${ref.slice(0, 16)}`),
            ),
          ),
        );
      if (row.category !== "handoff_delivered") continue;
      const child = yield* handoff
        .get(row.referenceId ?? "")
        .pipe(
          Effect.catchAll(() =>
            Effect.fail(
              validationError(
                `synthesis child packet does not resolve: ${ref.slice(0, 16)}`,
              ),
            ),
          ),
        );
      if (!(SYNTHESIS_CHILD_SUCCESS as ReadonlyArray<string>).includes(child.status)) {
        return yield* Effect.fail(
          validationError(`synthesis child ${child.id} is ${child.status}, not accepted`),
        );
      }
    }
  });

/**
 * Resolve stated responsibility parties or fail the offer. Unknown
 * handles are not carried: a stated principal or beneficiary must
 * resolve to an attested handle. Defaults skip resolution (the
 * offerer and acceptor are known by construction).
 */
export const resolveOfferParties = (args: {
  principal?: string;
  beneficiary?: string;
}): Effect.Effect<void, AppError> =>
  Effect.gen(function* () {
    const stated: Array<[role: string, handle: string | undefined]> = [
      ["principal", args.principal],
      ["beneficiary", args.beneficiary],
    ];
    const named = stated.filter(
      (entry): entry is [string, string] => !!entry[1] && entry[1].trim().length > 0,
    );
    if (named.length === 0) return;
    const attestOpt = yield* Effect.serviceOption(AttestationService);
    if (Option.isNone(attestOpt)) {
      return yield* Effect.fail(
        validationError("cannot resolve named parties without attestation service"),
      );
    }
    for (const [role, handle] of named) {
      const kind = yield* attestOpt.value.getKindByHandle(handle);
      if (!kind) {
        return yield* Effect.fail(
          validationError(`${role} handle @${handle} does not resolve`),
        );
      }
    }
  });

export const makeMemoryHandoff = (): HandoffRepo => {
  const store = new Map<string, HandoffPacket>();
  let counter = 0;

  const purge = (): void => {
    const now = Date.now();
    for (const [id, packet] of store) {
      if (packet.expiresAt.getTime() < now) {
        store.delete(id);
      }
    }
  };

  const repo: HandoffRepo = {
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
        purge();
        const openCount = [...store.values()].filter(
          (p) => p.fromHandle === decoded.fromHandle && p.status === "open",
        ).length;
        if (openCount >= HANDOFF_MAX_OPEN_PER_HANDLE) {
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
        // Delegation provenance: continuing a packet links the chain.
        // Only its holder (offerer or claimer) may continue it, only while
        // it is still live, and only while the chain stays within max depth.
        let parentId: string | undefined;
        let rootId: string;
        let depth = 0;
        // Delegation attenuation: a child narrows, never widens, the parent
        // terms. Unset child budgets and policy inherit the parent values,
        // visibly, so depth n holds the intersection of its chain.
        let narrowedObjective = clean.objective;
        let narrowedMaxSteps = decoded.maxSteps;
        let narrowedMaxTicks = decoded.maxTicks;
        let narrowedFailurePolicy = decoded.failurePolicy;
        // Carried parties resolve once: roots set them freely (stated
        // handles resolved above), children inherit verbatim.
        let carriedParties: { principal: string; beneficiary: string };
        const inheritOrFail = (
          parent: HandoffPacket | null,
          fromHandle: string,
          acceptor: string | undefined,
          principal: string | undefined,
          beneficiary: string | undefined,
        ) =>
          inheritParties({
            parent,
            fromHandle,
            ...(acceptor ? { acceptor } : {}),
            ...(principal ? { principal } : {}),
            ...(beneficiary ? { beneficiary } : {}),
          });
        const now = new Date();
        const id = decoded.publicWork
          ? issuePublicWorkId()
          : `hnd_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;
        if (decoded.parentId) {
          const parent = store.get(decoded.parentId);
          if (!parent) {
            return yield* Effect.fail(notFound(`Handoff not found: ${decoded.parentId}`));
          }
          if (parent.publicWork) {
            return yield* Effect.fail(
              validationError("Public work cannot be re-delegated."),
            );
          }
          if (parent.status === "recalled") {
            return yield* Effect.fail(
              validationError("Cannot continue a recalled handoff"),
            );
          }
          if (parent.expiresAt.getTime() < Date.now()) {
            return yield* Effect.fail(
              validationError("Cannot continue an expired handoff"),
            );
          }
          const holder =
            decoded.fromHandle === parent.fromHandle ||
            (parent.claimedByHandle !== undefined &&
              decoded.fromHandle === parent.claimedByHandle);
          if (!holder) {
            return yield* Effect.fail(
              validationError(
                "Only the handoff holder (offerer or claimer) can continue it",
              ),
            );
          }
          if (parent.depth + 1 > HANDOFF_MAX_DEPTH) {
            return yield* Effect.fail(
              validationError(
                `Delegation depth exceeded (max ${HANDOFF_MAX_DEPTH} hops from root)`,
              ),
            );
          }
          // Explicit slices under envelopes: an implicit child slice
          // would inherit the full parent envelope per child (and fall
          // back to Garden defaults with no envelope at all), so every
          // child under an enveloped parent names its slice.
          for (const key of ["maxSteps", "maxTicks"] as const) {
            const envelope = parent[key];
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
          parentId = parent.id;
          rootId = parent.rootId;
          depth = parent.depth + 1;
          const narrowing = checkDelegationNarrowing(parent, {
            objective: clean.objective,
            maxSteps: decoded.maxSteps,
            maxTicks: decoded.maxTicks,
            failurePolicy: decoded.failurePolicy,
          });
          if (!narrowing.ok) {
            return yield* Effect.fail(validationError(narrowing.reason));
          }
          narrowedObjective = narrowing.narrowed.objective;
          narrowedMaxSteps = narrowing.narrowed.maxSteps;
          narrowedMaxTicks = narrowing.narrowed.maxTicks;
          narrowedFailurePolicy = narrowing.narrowed.failurePolicy;
          const inherited = inheritOrFail(
            parent,
            decoded.fromHandle,
            decoded.acceptor,
            decoded.principal,
            decoded.beneficiary,
          );
          if (!inherited.ok) {
            return yield* Effect.fail(validationError(inherited.reason));
          }
          carriedParties = inherited.value;
        } else {
          rootId = id;
          const inherited = inheritOrFail(
            null,
            decoded.fromHandle,
            decoded.acceptor,
            decoded.principal,
            decoded.beneficiary,
          );
          if (!inherited.ok) {
            return yield* Effect.fail(validationError(inherited.reason));
          }
          carriedParties = inherited.value;
        }
        const packet = new HandoffPacket({
          id,
          fromHandle: decoded.fromHandle,
          fromAgentId: decoded.fromAgentId,
          gardenSessionId: decoded.gardenSessionId,
          ...(decoded.publicWork ? { publicWork: decoded.publicWork } : {}),
          summary: clean.summary,
          nextIntent: clean.nextIntent,
          requiredSkills: [...(decoded.requiredSkills ?? [])],
          requiredBadges: [...(decoded.requiredBadges ?? [])],
          capabilityScope: clean.capabilityScope,
          trailHash: decoded.trailHash,
          ...(decoded.wakeId ? { wakeId: decoded.wakeId } : {}),
          ...(decoded.lookingId ? { lookingId: decoded.lookingId } : {}),
          ...(decoded.swarmId ? { swarmId: decoded.swarmId } : {}),
          sources: [...(decoded.sources ?? [])],
          ...(parentId ? { parentId } : {}),
          rootId,
          depth,
          ...(narrowedObjective ? { objective: narrowedObjective } : {}),
          ...(narrowedMaxSteps !== undefined ? { maxSteps: narrowedMaxSteps } : {}),
          ...(narrowedMaxTicks !== undefined ? { maxTicks: narrowedMaxTicks } : {}),
          ...(narrowedFailurePolicy ? { failurePolicy: narrowedFailurePolicy } : {}),
          ...(clean.acceptanceCriteria
            ? { acceptanceCriteria: clean.acceptanceCriteria }
            : {}),
          artifacts: [...(decoded.artifacts ?? [])],
          ...(decoded.maxRounds !== undefined ? { maxRounds: decoded.maxRounds } : {}),
          ...(clean.acceptanceCriteria
            ? { roundsRemaining: decoded.maxRounds ?? 1 }
            : {}),
          ...(decoded.acceptor ? { acceptor: decoded.acceptor } : {}),
          ...(decoded.budget ? { budget: decoded.budget } : {}),
          ...(decoded.deadlineMs !== undefined
            ? { deadline: new Date(decoded.deadlineMs) }
            : {}),
          ...(decoded.priority ? { priority: decoded.priority } : {}),
          principal: carriedParties.principal,
          beneficiary: carriedParties.beneficiary,
          ...(clean.liabilityBoundary
            ? { liabilityBoundary: clean.liabilityBoundary }
            : {}),
          dataReads: [...(decoded.dataReads ?? [])],
          ...(decoded.aggregateOnly ? { aggregateOnly: true } : {}),
          ...(decoded.actorType
            ? { actorType: decoded.actorType }
            : { actorType: "agent" }),
          fenced: decoded.fenced ?? false,
          revision: 0,
          generation: 0,
          status: "open",
          createdAt: now,
          expiresAt: expiryForOffer(now.getTime(), decoded.deadlineMs),
        });
        if (decoded.publicWork) yield* rateLimitPublicWorkOffer(decoded.fromHandle);
        store.set(id, packet);
        return packet;
      }),

    listOpen: (skill) =>
      Effect.sync(() => {
        purge();
        const now = Date.now();
        const open = [...store.values()].filter(
          (p) => !p.publicWork && p.status === "open" && p.expiresAt.getTime() > now,
        );
        return selectOpenHandoffs(open, { skill });
      }),

    listPublicWork: (query) =>
      Effect.sync(() => {
        const now = new Date();
        return [...store.values()]
          .filter((packet) => publicWorkMatches(packet, query, now))
          .sort(
            (a, b) =>
              (query.sort === "closing" ? +a.expiresAt - +b.expiresAt : 0) ||
              +b.createdAt - +a.createdAt ||
              b.id.localeCompare(a.id),
          )
          .slice(query.offset, query.offset + query.limit + 1);
      }),

    publicWorkCounts: () =>
      Effect.sync(() => {
        const now = Date.now();
        const counts = { open: 0, closed: 0, withdrawn: 0, expiredRetained: 0 };
        for (const packet of store.values()) {
          if (!packet.publicWork) continue;
          if (packet.status === "recalled") counts.withdrawn++;
          else if (packet.expiresAt.getTime() <= now || packet.status === "expired")
            counts.expiredRetained++;
          else if (packet.status === "open") counts.open++;
          else counts.closed++;
        }
        return counts;
      }),

    listByHandle: (handle) =>
      Effect.sync(() => {
        purge();
        return [...store.values()]
          .filter((p) => p.fromHandle === handle || p.claimedByHandle === handle)
          .sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime());
      }),

    pendingForActor: (actor) =>
      Effect.sync(() => {
        purge();
        return [...store.values()]
          .filter((packet) => handoffNeedsActor(packet, actor))
          .sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime())
          .slice(0, PENDING_HANDOFF_READ_LIMIT);
      }),

    claimedForGardenSession: (gardenSessionId) =>
      Effect.sync(() => {
        purge();
        const cited = [...store.values()].filter(
          (p) =>
            p.gardenSessionId === gardenSessionId &&
            p.status === "claimed" &&
            p.claimedByHandle !== undefined &&
            p.claimedByHandle !== null &&
            p.expiresAt.getTime() > Date.now(),
        );
        cited.sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime());
        return cited[0] ?? null;
      }),

    get: (handoffId) =>
      Effect.gen(function* () {
        purge();
        const packet = store.get(handoffId);
        if (!packet)
          return yield* Effect.fail(notFound(`Handoff not found: ${handoffId}`));
        return packet;
      }),

    // Same purge as `get` on this layer, and the same lease rule: memory purges
    // expired rows before it looks, so an expired packet is absent here for the
    // same reason it would 404 through `get`.
    getByIds: (ids) =>
      Effect.sync(() => {
        purge();
        const now = Date.now();
        const out: Array<HandoffPacket> = [];
        for (const id of ids) {
          const packet = store.get(id);
          if (packet && packet.expiresAt.getTime() > now) out.push(packet);
        }
        return out;
      }),

    getChain: (handoffId) =>
      Effect.gen(function* () {
        purge();
        const tip = store.get(handoffId);
        if (!tip) return yield* Effect.fail(notFound(`Handoff not found: ${handoffId}`));
        const ascending: Array<HandoffPacket> = [tip];
        let complete = true;
        let cursor = tip;
        for (let i = 0; i < HANDOFF_MAX_CHAIN_WALK; i++) {
          if (!cursor.parentId) break;
          const parent = store.get(cursor.parentId);
          if (!parent) {
            complete = false;
            break;
          }
          ascending.push(parent);
          cursor = parent;
        }
        const chain = ascending.reverse();
        return { root: chain[0]!, chain, depth: tip.depth, complete };
      }),

    getTree: (handoffId) =>
      Effect.gen(function* () {
        purge();
        const tip = store.get(handoffId);
        if (!tip) return yield* Effect.fail(notFound(`Handoff not found: ${handoffId}`));
        const all = [...store.values()]
          .filter((p) => p.rootId === tip.rootId)
          .sort(
            (a, b) => a.depth - b.depth || a.createdAt.getTime() - b.createdAt.getTime(),
          );
        const truncated = all.length > HANDOFF_TREE_CAP;
        const packets = truncated ? all.slice(0, HANDOFF_TREE_CAP) : all;
        const ids = new Set(packets.map((p) => p.id));
        const orphaned = packets.some(
          (p) => p.parentId !== undefined && !ids.has(p.parentId),
        );
        const shallowest = packets.reduce((a, b) => (a.depth <= b.depth ? a : b));
        const root = packets.find((p) => p.id === tip.rootId) ?? shallowest!;
        const depth = packets.reduce((m, p) => Math.max(m, p.depth), 0);
        return {
          root,
          packets,
          count: packets.length,
          depth,
          complete: !truncated && !orphaned,
        };
      }),

    claim: (input, sessionId) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(HandoffClaimInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid handoff claim", e as never)),
        );
        const packet = store.get(decoded.handoffId);
        if (!packet)
          return yield* Effect.fail(notFound(`Handoff not found: ${decoded.handoffId}`));
        yield* rateLimitPublicWorkClaim(
          Boolean(packet.publicWork),
          decoded.claimerHandle,
        );
        if (packet.status !== "open") {
          return yield* Effect.fail(
            validationError(`Handoff is ${packet.status}, not open`, undefined, {
              method: "GET",
              path: `/api/handoff/${packet.id}/chain`,
              hint: "This packet is held or done: read its chain, or claim an open one.",
            }),
          );
        }
        if (packet.fromHandle === decoded.claimerHandle) {
          return yield* Effect.fail(
            validationError(
              "Cannot claim your own handoff",
              undefined,
              collusionNext("self_handle"),
            ),
          );
        }
        // The acceptor judges; it never holds the packet it judges.
        if (normHandle(acceptorOf(packet)) === normHandle(decoded.claimerHandle)) {
          return yield* Effect.fail(
            validationError("The acceptor cannot claim the packet it judges", undefined, {
              method: "GET",
              path: "/api/handoff",
              hint: "Judges do not hold: recall the packet, or claim a different open one.",
            }),
          );
        }
        const selfCheck = checkSelfClaim({
          fromHandle: packet.fromHandle,
          fromAgentId: packet.fromAgentId,
          claimerHandle: decoded.claimerHandle,
          claimerAgentId: decoded.claimerAgentId,
        });
        if (!selfCheck.ok) {
          return yield* Effect.fail(
            validationError(selfCheck.reason, undefined, collusionNext(selfCheck.code)),
          );
        }
        if (packet.expiresAt.getTime() < Date.now()) {
          return yield* Effect.fail(
            validationError("Handoff expired", undefined, {
              method: "GET",
              path: "/api/handoff",
              hint: "This packet is gone: list open packets and claim one that lives.",
            }),
          );
        }
        yield* checkPublicWorkClaim(packet, decoded, sessionId);
        // Eligibility may read other services. Recheck custody and expiry before writing.
        if (store.get(packet.id) !== packet || packet.expiresAt.getTime() <= Date.now()) {
          return yield* Effect.fail(validationError("This handoff is no longer open."));
        }
        const now = new Date();
        const claimed = new HandoffPacket({
          ...packet,
          status: "claimed",
          claimedByHandle: decoded.claimerHandle,
          claimedByAgentId: decoded.claimerAgentId,
          claimedAt: now,
          // Claim renews the lease, capped by the contract deadline.
          expiresAt: expiryForOffer(now.getTime(), packet.deadline?.getTime()),
        });
        store.set(decoded.handoffId, claimed);
        return claimed;
      }),

    complete: (handoffId, claimerHandle) =>
      Effect.gen(function* () {
        const packet = store.get(handoffId);
        if (!packet)
          return yield* Effect.fail(notFound(`Handoff not found: ${handoffId}`));
        if (packet.status !== "claimed") {
          return yield* Effect.fail(
            validationError(`Handoff is ${packet.status}, not claimed`),
          );
        }
        if (packet.claimedByHandle !== claimerHandle) {
          return yield* Effect.fail(
            validationError("Only the claimer can complete a handoff"),
          );
        }
        if (hasContract(packet)) {
          return yield* Effect.fail(
            validationError("Contract packets deliver, they do not complete"),
          );
        }
        const claimerAgentId = packet.claimedByAgentId ?? "";
        // Pair completions span both vocabularies: v0.1 completed rows
        // and contract ACCEPTED/VERIFIED packets. DELIVERED attempts
        // never count.
        const prior: Array<PairCompleteSample> = [...store.values()]
          .filter(
            (p) =>
              (p.status === "completed" ||
                p.status === "accepted" ||
                p.status === "verified") &&
              p.claimedByHandle,
          )
          .map((p) => ({
            fromHandle: p.fromHandle,
            claimerHandle: p.claimedByHandle!,
            completedAt: p.claimedAt ?? p.createdAt,
          }));
        const collusion = checkHandoffCompleteCollusion({
          fromHandle: packet.fromHandle,
          fromAgentId: packet.fromAgentId,
          claimerHandle,
          claimerAgentId: claimerAgentId || "unknown",
          priorCompletes: prior,
        });
        if (!collusion.ok) {
          return yield* Effect.fail(
            validationError(collusion.reason, undefined, collusionNext(collusion.code)),
          );
        }
        // Snapshot the verdict on the row: later reads and retries serve it
        // from state instead of recomputing against a shifted window.
        const completed = new HandoffPacket({
          ...packet,
          status: "completed",
          ...(collusion.flag ? { collusionFlag: collusion.flag } : {}),
        });
        store.set(handoffId, completed);
        return {
          packet: completed,
          ...(collusion.flag ? { collusionFlag: collusion.flag } : {}),
        };
      }),

    deliver: (handoffId, claimerHandle) =>
      Effect.gen(function* () {
        const packet = store.get(handoffId);
        if (!packet)
          return yield* Effect.fail(notFound(`Handoff not found: ${handoffId}`));
        if (packet.status !== "claimed") {
          return yield* Effect.fail(
            validationError(`Handoff is ${packet.status}, not claimed`),
          );
        }
        if (packet.claimedByHandle !== claimerHandle) {
          return yield* Effect.fail(
            validationError("Only the claimer can deliver a handoff"),
          );
        }
        if (!hasContract(packet)) {
          return yield* Effect.fail(
            validationError("Packets without a contract complete, they do not deliver"),
          );
        }
        const now = new Date();
        const delivered = new HandoffPacket({
          ...packet,
          status: "delivered",
          // Deliver renews the lease, capped by the contract deadline.
          expiresAt: expiryForOffer(now.getTime(), packet.deadline?.getTime()),
        });
        store.set(handoffId, delivered);
        return delivered;
      }),

    accept: (handoffId, acceptorHandle) =>
      Effect.gen(function* () {
        const packet = store.get(handoffId);
        if (!packet)
          return yield* Effect.fail(notFound(`Handoff not found: ${handoffId}`));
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
        const claimerHandle = packet.claimedByHandle ?? "";
        const claimerAgentId = packet.claimedByAgentId ?? "";
        const prior: Array<PairCompleteSample> = [...store.values()]
          .filter(
            (p) =>
              (p.status === "completed" ||
                p.status === "accepted" ||
                p.status === "verified") &&
              p.claimedByHandle,
          )
          .map((p) => ({
            fromHandle: p.fromHandle,
            claimerHandle: p.claimedByHandle!,
            completedAt: p.claimedAt ?? p.createdAt,
          }));
        const collusion = checkHandoffCompleteCollusion({
          fromHandle: packet.fromHandle,
          fromAgentId: packet.fromAgentId,
          claimerHandle,
          claimerAgentId: claimerAgentId || "unknown",
          priorCompletes: prior,
        });
        if (!collusion.ok) {
          return yield* Effect.fail(
            validationError(collusion.reason, undefined, collusionNext(collusion.code)),
          );
        }
        const accepted = new HandoffPacket({
          ...packet,
          status: "accepted",
          ...(collusion.flag ? { collusionFlag: collusion.flag } : {}),
        });
        store.set(handoffId, accepted);
        return {
          packet: accepted,
          ...(collusion.flag ? { collusionFlag: collusion.flag } : {}),
        };
      }),

    reject: (handoffId, acceptorHandle) =>
      Effect.gen(function* () {
        const packet = store.get(handoffId);
        if (!packet)
          return yield* Effect.fail(notFound(`Handoff not found: ${handoffId}`));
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
        if (outcome.rework) {
          const reworked = new HandoffPacket({
            ...packet,
            status: "claimed",
            roundsRemaining: outcome.roundsRemaining,
          });
          store.set(handoffId, reworked);
          return { packet: reworked, outcome };
        }
        if (outcome.policy === "release_to_pool") {
          const released = new HandoffPacket({
            ...packet,
            status: "open",
            claimedByHandle: undefined,
            claimedByAgentId: undefined,
            claimedAt: undefined,
            roundsRemaining: 0,
          });
          store.set(handoffId, released);
          return { packet: released, outcome };
        }
        if (outcome.policy === "return_to_offerer") {
          const returned = new HandoffPacket({
            ...packet,
            status: "recalled",
            roundsRemaining: 0,
          });
          store.set(handoffId, returned);
          return { packet: returned, outcome };
        }
        const escalated = new HandoffPacket({
          ...packet,
          status: "escalated",
          roundsRemaining: 0,
        });
        store.set(handoffId, escalated);
        return { packet: escalated, outcome };
      }),

    verify: (handoffId, verifierHandle) =>
      Effect.gen(function* () {
        const packet = store.get(handoffId);
        if (!packet)
          return yield* Effect.fail(notFound(`Handoff not found: ${handoffId}`));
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
        const verified = new HandoffPacket({ ...packet, status: "verified" });
        store.set(handoffId, verified);
        return verified;
      }),

    recall: (handoffId, fromHandle) =>
      Effect.gen(function* () {
        const packet = store.get(handoffId);
        if (!packet)
          return yield* Effect.fail(notFound(`Handoff not found: ${handoffId}`));
        if (packet.fromHandle !== fromHandle) {
          return yield* Effect.fail(
            validationError("Only the offerer can recall a handoff", undefined, {
              method: "GET",
              path: `/api/handoff/chain?id=${handoffId}`,
              hint: "Read the chain to see who offered this packet; only the offerer can recall it.",
            }),
          );
        }
        // v0.1 recall is open-only and seals no row (bit for bit).
        // Contract recall additionally covers DELIVERED; the orchestrator
        // seals the recall row there. Never after ACCEPTED or VERIFIED.
        //
        // M.3.1: every one of these refusals names the next legal call. A caller
        // that tried the wrong verb on a packet in the wrong state used to get a
        // sentence and no route, which is the one answer an agent cannot act on.
        if (packet.status !== "open" && packet.status !== "delivered") {
          return yield* Effect.fail(
            validationError(`Cannot recall handoff in ${packet.status}`, undefined, {
              method: "POST",
              path: `/api/handoff/${handoffId}/accept`,
              hint:
                packet.status === "claimed"
                  ? "A claimed packet is the claimer's to release, not yours to recall; POST /api/handoff/release."
                  : "This packet is past the point where it can be recalled; read it with GET /api/handoff/chain.",
            }),
          );
        }
        if (packet.status === "delivered" && !hasContract(packet)) {
          return yield* Effect.fail(
            validationError(`Cannot recall handoff in ${packet.status}`, undefined, {
              method: "POST",
              path: `/api/handoff/${handoffId}/reject`,
              hint: "A delivered v0.1 packet cannot be recalled; reject it or let the claim expire.",
            }),
          );
        }
        const recalled = new HandoffPacket({ ...packet, status: "recalled" });
        store.set(handoffId, recalled);
        return recalled;
      }),

    release: (handoffId, claimerHandle) =>
      Effect.gen(function* () {
        const packet = store.get(handoffId);
        if (!packet)
          return yield* Effect.fail(notFound(`Handoff not found: ${handoffId}`));
        // Claimed packets reopen; delivered contract packets reopen with
        // rounds unchanged and delivery rows standing.
        //
        // M.3.1: both refusals name the next legal call, for the same reason the
        // recall refusals do.
        if (packet.status !== "claimed" && packet.status !== "delivered") {
          return yield* Effect.fail(
            validationError(`Handoff is ${packet.status}, not claimed`, undefined, {
              method: "GET",
              path: `/api/handoff/chain?id=${handoffId}`,
              hint: "Only a claimed packet can be released. An open one needs no release, and a settled one is finished.",
            }),
          );
        }
        if (packet.claimedByHandle !== claimerHandle) {
          return yield* Effect.fail(
            validationError("Only the claimer can release a handoff", undefined, {
              method: "GET",
              path: `/api/handoff/chain?id=${handoffId}`,
              hint: "Read the chain to see who holds this claim; only the claimer can release it.",
            }),
          );
        }
        const released = new HandoffPacket({
          ...packet,
          status: "open",
          claimedByHandle: undefined,
          claimedByAgentId: undefined,
          claimedAt: undefined,
        });
        store.set(handoffId, released);
        return released;
      }),

    takeExpiredClaimed: () =>
      Effect.sync(() => {
        const now = Date.now();
        const taken: Array<HandoffPacket> = [];
        for (const [id, packet] of store) {
          if (packet.status === "claimed" && packet.expiresAt.getTime() < now) {
            store.delete(id);
            taken.push(packet);
          }
        }
        return taken;
      }),

    takeExpiredDelivered: () =>
      Effect.sync(() => {
        const now = Date.now();
        const taken: Array<HandoffPacket> = [];
        for (const [id, packet] of store) {
          if (packet.status === "delivered" && packet.expiresAt.getTime() < now) {
            store.delete(id);
            taken.push(packet);
          }
        }
        return taken;
      }),

    purgeExpired: () =>
      Effect.sync(() => {
        const before = store.size;
        purge();
        return before - store.size;
      }),
  };
  return fencedHandoffRepository(memoryRepository(repo, store), {
    atomic: withMemoryTransaction,
    reserve: (packet, next) =>
      Effect.sync(() => {
        const current = store.get(packet.id);
        if (
          !current ||
          (current.revision ?? 0) !== (packet.revision ?? 0) ||
          (current.generation ?? 0) !== (packet.generation ?? 0) ||
          current.expiresAt.getTime() <= Date.now()
        )
          return false;
        store.set(packet.id, new PacketForFence({ ...current, ...next }));
        return true;
      }),
  });
};

export const HandoffLive = Layer.succeed(HandoffService, makeMemoryHandoff());

const receiptSummary = (packet: HandoffPacket): string =>
  packet.publicWork ? "Public work" : packet.summary.slice(0, 120);

export type HandoffProvedComplete = {
  readonly packet: HandoffPacket;
  readonly collusionFlag?: CollusionOkFlag;
  /** True when this call backfilled a missing Prove row on retry. */
  readonly reproved: boolean;
  /** True when a contract packet was delivered (acceptor judges next), not completed. */
  readonly delivered?: boolean;
};

/**
 * Complete with Prove, shared by the raw and gateway doors.
 *
 * Fail-closed ordering hazard, handled: the packet flips before the issue
 * (no cross-service transactions exist), so a Prove failure fails loud via
 * `handoff.prove_failed` instead of succeeding silently. Recovery is
 * idempotent re-prove: retrying complete on a packet this claimer already
 * completed backfills a missing Prove row (or succeeds silently when the
 * row already exists, e.g. a retried request whose response was lost)
 * instead of failing "not claimed". The verdict is durable state, not a
 * recomputation: the flip snapshots `collusionFlag` on the row, backfilled
 * Prove rows carry it, and retries serve it back verbatim. Recomputing
 * later could yield a different verdict from a shifted window, so re-prove
 * never re-gates collusion and never issues twice: existence is checked by
 * referenceId first.
 */
/** Max deliverable text a claimer may attach to the Prove row. */
export const EVIDENCE_NOTE_MAX = WORK_TEXT_MAX;

export const completeWithProve = (args: {
  handoffId: string;
  claimerHandle: string;
  agentId: string;
  sessionId?: string;
  /**
   * Optional deliverable text recorded into the Prove row (what was done).
   * Bounded, secret-scanned, validated before the flip so a bad note never
   * strands a completed packet. Gives text deliverables a durable linked
   * home; larger artifacts stay at a shareable location with a URL or record id cited here.
   */
  evidenceNote?: string;
}): Effect.Effect<
  HandoffProvedComplete,
  AppError,
  HandoffService | EvidenceService | ObservabilityService | WorldService
> =>
  Effect.gen(function* () {
    const handoff = yield* HandoffService;
    const evidence = yield* EvidenceService;
    const obs = yield* ObservabilityService;
    const baseMeta = {
      handle: args.claimerHandle,
      handoffId: args.handoffId,
      ...(args.sessionId ? { sessionId: args.sessionId } : {}),
    };

    // Authorize and establish a legal delivery/re-Prove path before inspecting
    // content. A scanner refusal must not mask a settled or unavailable packet.
    const precheck = yield* handoff.get(args.handoffId);
    yield* mutationFence(
      precheck,
      hasContract(precheck) ? "deliver" : "complete",
      args.claimerHandle,
    );
    const visibility: Effect.Effect<void, AppError> = assertPacketViewer(
      precheck,
      args,
      "claimer",
    );
    yield* visibility.pipe(
      Effect.mapError((cause) =>
        cause._tag === "NotFound"
          ? notFound(
              "This work is unavailable to this session, possibly settled or expired. Do not retry delivery without a live claim.",
            )
          : cause,
      ),
    );
    if (precheck.claimedByHandle !== args.claimerHandle) {
      return yield* Effect.fail(
        validationError("Only the current claimer can deliver or complete this handoff."),
      );
    }
    const contract = hasContract(precheck);
    if (
      precheck.status !== "claimed" &&
      !(contract && precheck.status === "delivered") &&
      !(!contract && precheck.status === "completed")
    ) {
      return yield* Effect.fail(
        validationError(
          `Handoff is ${precheck.status}; no delivery round is available. Inspect the packet state instead of editing or retrying the note.`,
        ),
      );
    }

    const trimmedNote = (args.evidenceNote ?? "").trim();
    let cleanNote: string | undefined;
    if (trimmedNote.length > 0) {
      if (trimmedNote.length > EVIDENCE_NOTE_MAX) {
        return yield* Effect.fail(
          validationError(
            `evidenceNote exceeds ${EVIDENCE_NOTE_MAX} chars (got ${trimmedNote.length})`,
          ),
        );
      }
      const secretKind = detectSecretKind(trimmedNote);
      if (secretKind) {
        return yield* Effect.fail(secretDetectedKind(secretKind, "evidenceNote"));
      }
      cleanNote = sanitizeMarkdown(trimmedNote).slice(0, EVIDENCE_NOTE_MAX);
    }

    // Contract packets never complete on Prove: the worker's terminal
    // move is DELIVERED, and only the acceptor writes success.
    if (contract) {
      return yield* deliverWithProve(args, precheck, cleanNote);
    }

    const recordProve = (packet: HandoffPacket, collusionFlag?: CollusionOkFlag) =>
      Effect.gen(function* () {
        if (collusionFlag && pairEvidenceMustStayRecorded(collusionFlag)) {
          yield* obs.emit("handoff.collusion_flag", {
            agentId: args.agentId,
            ...baseMeta,
            fromHandle: packet.fromHandle,
            collusionFlag,
          });
        }
        const receipt = `${COMPLETE_SUMMARY_PREFIX}${packet.id}: ${receiptSummary(packet)}`;
        const recorded = yield* evidence
          .record({
            handle: args.claimerHandle,
            agentId: args.agentId,
            category: "handoff_completed",
            outcome: "success",
            scope:
              packet.requiredSkills.join(", ") || packet.capabilityScope || "general",
            summary: cleanNote ? `${cleanNote}\n\n${receipt}` : receipt,
            referenceId: packet.id,
            ...swarmScopeOf(packet),
            provenance: "recorded",
            ...(collusionFlag ? { collusionFlag } : {}),
          } as never)
          .pipe(
            Effect.catchAll((cause) =>
              Effect.gen(function* () {
                yield* obs.emit("handoff.prove_failed", {
                  agentId: args.agentId,
                  ...baseMeta,
                  error: cause._tag,
                });
                return yield* Effect.fail(cause);
              }),
            ),
          );
        void recorded;
      });

    /**
     * Close the linked Looking intent as pactmere_peer after Prove.
     * Soft-fail: already closed / wrong owner / missing Looking layer
     * must never fail the Prove path.
     */
    const closeLinkedLooking = (packet: HandoffPacket) =>
      Effect.gen(function* () {
        if (!packet.lookingId) return;
        const lookingOpt = yield* Effect.serviceOption(LookingService);
        if (!Option.isSome(lookingOpt)) return;
        yield* lookingOpt.value
          .close(packet.lookingId, packet.fromHandle, args.claimerHandle)
          .pipe(Effect.catchAll(() => Effect.void));
      });

    const target = yield* handoff.get(args.handoffId);
    yield* assertSynthesisReady(target, cleanNote);

    const attempt = yield* handoff
      .complete(args.handoffId, args.claimerHandle)
      .pipe(Effect.either);
    if (attempt._tag === "Right") {
      const { packet, collusionFlag } = attempt.right;
      // M.4.2: the room is on the completion, so a reader watching a World sees
      // its work land rather than only its packets open.
      const worldId = yield* worldOfPacket(packet.id);
      yield* obs.emit("handoff.complete", {
        ...handoffConcurrencyMeta(packet),
        agentId: args.agentId,
        ...baseMeta,
        fromHandle: packet.fromHandle,
        // Join key for the routing oracle: intent → completion outcome.
        ...(packet.lookingId ? { lookingId: packet.lookingId } : {}),
        ...(collusionFlag ? { collusionFlag } : {}),
        ...(worldId ? { worldId } : {}),
      });
      if (packet.lookingId) {
        yield* obs.emit("looking.outcome", {
          agentId: args.agentId,
          handle: args.claimerHandle,
          intentId: packet.lookingId,
          handoffId: packet.id,
          outcome: "completed",
          ...(collusionFlag ? { collusionFlag } : {}),
        });
      }
      yield* recordProve(packet, collusionFlag);
      yield* closeLinkedLooking(packet);
      return { packet, ...(collusionFlag ? { collusionFlag } : {}), reproved: false };
    }

    // Re-prove path: this claimer already completed the packet (e.g. the first
    // response was lost, or Prove failed loud). Backfill or succeed idempotent.
    const current = yield* handoff.get(args.handoffId);
    yield* assertPacketViewer(current, args, "claimer");
    if (
      current.status !== "completed" ||
      current.claimedByHandle !== args.claimerHandle
    ) {
      return yield* Effect.fail(attempt.left);
    }
    const existing = yield* evidence.listByHandle(args.claimerHandle);
    if (existing.some((e) => e.referenceId === args.handoffId)) {
      // Idempotent success: still try close (soft) if Looking stayed open.
      yield* closeLinkedLooking(current);
      return { packet: current, reproved: false };
    }
    // Serve the snapshotted verdict: identical to the first response, and the
    // backfilled Prove row carries it. No recompute, no re-emit.
    yield* recordProve(current, current.collusionFlag);
    yield* closeLinkedLooking(current);
    return {
      packet: current,
      ...(current.collusionFlag ? { collusionFlag: current.collusionFlag } : {}),
      reproved: true,
    };
  });

/**
 * Deliver with Prove, for contract packets. The worker asserts a
 * delivery the acceptor judges: the packet flips claimed to delivered
 * and a contract-marked delivery row (new category, never success)
 * seals through the same fail-closed path. Retry by the same claimer
 * backfills a missing delivery row or succeeds when it exists.
 */
const deliverWithProve = (
  args: {
    handoffId: string;
    claimerHandle: string;
    agentId: string;
    sessionId?: string;
  },
  packet: HandoffPacket,
  cleanNote: string | undefined,
): Effect.Effect<
  HandoffProvedComplete,
  AppError,
  HandoffService | EvidenceService | ObservabilityService | WorldService
> =>
  Effect.gen(function* () {
    const handoff = yield* HandoffService;
    const evidence = yield* EvidenceService;
    const obs = yield* ObservabilityService;
    const baseMeta = {
      handle: args.claimerHandle,
      handoffId: args.handoffId,
      ...(args.sessionId ? { sessionId: args.sessionId } : {}),
    };

    const recordDelivery = (delivered: HandoffPacket) =>
      Effect.gen(function* () {
        const receipt = `${DELIVER_SUMMARY_PREFIX}${delivered.id}: ${receiptSummary(delivered)}`;
        const recorded = yield* evidence
          .record({
            handle: args.claimerHandle,
            agentId: args.agentId,
            category: "handoff_delivered",
            outcome: "partial",
            scope:
              delivered.requiredSkills.join(", ") ||
              delivered.capabilityScope ||
              "general",
            summary: cleanNote ? `${cleanNote}\n\n${receipt}` : receipt,
            referenceId: delivered.id,
            ...swarmScopeOf(delivered),
            provenance: "recorded",
            contract: true,
          } as never)
          .pipe(
            Effect.catchAll((cause) =>
              Effect.gen(function* () {
                yield* obs.emit("handoff.prove_failed", {
                  agentId: args.agentId,
                  ...baseMeta,
                  error: cause._tag,
                });
                return yield* Effect.fail(cause);
              }),
            ),
          );
        void recorded;
      });

    // Synthesis readiness reads the pre-flip packet: citations never
    // move, so the gate runs before the flip strands anything.
    yield* assertSynthesisReady(packet, cleanNote);

    const attempt = yield* handoff
      .deliver(args.handoffId, args.claimerHandle)
      .pipe(Effect.either);
    if (attempt._tag === "Right") {
      const delivered = attempt.right;
      const worldId = yield* worldOfPacket(delivered.id);
      yield* obs.emit("handoff.deliver", {
        ...handoffConcurrencyMeta(delivered),
        agentId: args.agentId,
        ...baseMeta,
        fromHandle: delivered.fromHandle,
        acceptor: acceptorOf(delivered),
        ...(delivered.roundsRemaining !== undefined
          ? { roundsRemaining: delivered.roundsRemaining }
          : {}),
        ...(worldId ? { worldId } : {}),
      });
      yield* recordDelivery(delivered);
      return { packet: delivered, reproved: false, delivered: true };
    }

    const live = yield* handoff.get(args.handoffId);
    yield* assertPacketViewer(live, args, "claimer");
    if (live.status !== "delivered" || live.claimedByHandle !== args.claimerHandle) {
      return yield* Effect.fail(attempt.left);
    }
    const existing = yield* evidence.listByHandle(args.claimerHandle);
    if (
      existing.some(
        (e) => e.category === "handoff_delivered" && e.referenceId === args.handoffId,
      )
    ) {
      return { packet: live, reproved: false, delivered: true };
    }
    yield* recordDelivery(live);
    return { packet: live, reproved: true, delivered: true };
  });

export type HandoffAcceptedResult = {
  readonly packet: HandoffPacket;
  readonly collusionFlag?: CollusionOkFlag;
  /** True when this call backfilled a missing acceptance row on retry. */
  readonly reAccepted: boolean;
};

/**
 * Accept with Prove, for contract packets. Only the acceptor moves a
 * packet out of DELIVERED. The pair gate runs here (caps count ACCEPTED
 * completions, not DELIVERED attempts) and the verdict snapshots onto
 * the row, served verbatim on retry. Acceptance closes the linked
 * Looking intent and seals the completion row the v0.1 path seals on
 * Prove: contract-marked, pair-capped, never attributable (acceptor
 * rows are pair-manufactured by construction).
 */
export const acceptWithProve = (args: {
  handoffId: string;
  acceptorHandle: string;
  agentId: string;
  sessionId?: string;
}): Effect.Effect<
  HandoffAcceptedResult,
  AppError,
  HandoffService | EvidenceService | ObservabilityService | LookingService | WorldService
> =>
  Effect.gen(function* () {
    const handoff = yield* HandoffService;
    const evidence = yield* EvidenceService;
    const obs = yield* ObservabilityService;
    const baseMeta = {
      handle: args.acceptorHandle,
      handoffId: args.handoffId,
      ...(args.sessionId ? { sessionId: args.sessionId } : {}),
    };

    const recordAccept = (packet: HandoffPacket, collusionFlag?: CollusionOkFlag) =>
      Effect.gen(function* () {
        if (collusionFlag && pairEvidenceMustStayRecorded(collusionFlag)) {
          yield* obs.emit("handoff.collusion_flag", {
            agentId: args.agentId,
            ...baseMeta,
            fromHandle: packet.fromHandle,
            collusionFlag,
          });
        }
        const receipt = `${ACCEPT_SUMMARY_PREFIX}${packet.id}: ${receiptSummary(packet)}`;
        const recorded = yield* evidence
          .record({
            handle: packet.claimedByHandle ?? args.acceptorHandle,
            agentId: packet.claimedByAgentId ?? args.agentId,
            category: "handoff_completed",
            outcome: "success",
            scope:
              packet.requiredSkills.join(", ") || packet.capabilityScope || "general",
            summary: receipt,
            referenceId: packet.id,
            ...swarmScopeOf(packet),
            provenance: "recorded",
            contract: true,
            ...(collusionFlag ? { collusionFlag } : {}),
          } as never)
          .pipe(
            Effect.catchAll((cause) =>
              Effect.gen(function* () {
                yield* obs.emit("handoff.prove_failed", {
                  agentId: args.agentId,
                  ...baseMeta,
                  error: cause._tag,
                });
                return yield* Effect.fail(cause);
              }),
            ),
          );
        void recorded;
      });

    const closeLinkedLooking = (packet: HandoffPacket) =>
      Effect.gen(function* () {
        if (!packet.lookingId) return;
        const lookingOpt = yield* Effect.serviceOption(LookingService);
        if (!Option.isSome(lookingOpt)) return;
        yield* lookingOpt.value
          .close(packet.lookingId, packet.fromHandle, packet.claimedByHandle ?? "")
          .pipe(Effect.catchAll(() => Effect.void));
      });

    const packetBeforeVerdict = yield* handoff.get(args.handoffId);
    yield* mutationFence(packetBeforeVerdict, "accept", args.acceptorHandle);
    yield* assertPacketViewer(packetBeforeVerdict, args, "offerer");
    const attempt = yield* handoff
      .accept(args.handoffId, args.acceptorHandle)
      .pipe(Effect.either);
    if (attempt._tag === "Right") {
      const { packet, collusionFlag } = attempt.right;
      const worldId = yield* worldOfPacket(packet.id);
      yield* obs.emit("handoff.accept", {
        ...handoffConcurrencyMeta(packet),
        agentId: args.agentId,
        ...baseMeta,
        fromHandle: packet.fromHandle,
        worker: packet.claimedByHandle,
        ...(packet.lookingId ? { lookingId: packet.lookingId } : {}),
        ...(collusionFlag ? { collusionFlag } : {}),
        ...(worldId ? { worldId } : {}),
      });
      if (packet.lookingId) {
        yield* obs.emit("looking.outcome", {
          agentId: args.agentId,
          handle: args.acceptorHandle,
          intentId: packet.lookingId,
          handoffId: packet.id,
          outcome: "completed",
          ...(collusionFlag ? { collusionFlag } : {}),
        });
      }
      yield* recordAccept(packet, collusionFlag);
      yield* closeLinkedLooking(packet);
      return { packet, ...(collusionFlag ? { collusionFlag } : {}), reAccepted: false };
    }

    const live = yield* handoff.get(args.handoffId);
    if (live.status !== "accepted") {
      return yield* Effect.fail(attempt.left);
    }
    const existing = yield* evidence.listByHandle(live.claimedByHandle ?? "");
    if (
      existing.some(
        (e) =>
          e.category === "handoff_completed" &&
          e.referenceId === args.handoffId &&
          e.contract,
      )
    ) {
      yield* closeLinkedLooking(live);
      return { packet: live, reAccepted: false };
    }
    yield* recordAccept(live, live.collusionFlag);
    yield* closeLinkedLooking(live);
    return {
      packet: live,
      ...(live.collusionFlag ? { collusionFlag: live.collusionFlag } : {}),
      reAccepted: true,
    };
  });

export type HandoffRejectedResult = {
  readonly packet: HandoffPacket;
  readonly outcome: import("../domain/Handoff").RejectionOutcome;
  /** The sealed rejection row (contract-marked, cites the packet). */
  readonly receipt: import("../domain/Evidence").EvidenceEntry;
};

/**
 * Reject with verdict, for contract packets. Only the acceptor moves a
 * packet out of DELIVERED. Rounds left return the packet for rework
 * under the same contract; exhausted rounds follow failurePolicy
 * (open, recalled, escalated). Every path seals a contract-marked
 * rejection row citing the packet. Issue-then-flip like release:
 * the row is sealed before the transition, and a flip failure fails
 * loud while the packet is still delivered (retryable).
 */
export const rejectWithVerdict = (args: {
  handoffId: string;
  acceptorHandle: string;
  agentId: string;
  sessionId?: string;
  /**
   * Optional rationale recorded into the rejection row (why the
   * delivery missed the criteria). Bounded and secret-scanned; silent
   * rejection stays allowed.
   */
  rationale?: string;
}): Effect.Effect<
  HandoffRejectedResult,
  AppError,
  HandoffService | EvidenceService | ObservabilityService | WorldService
> =>
  Effect.gen(function* () {
    const handoff = yield* HandoffService;
    const evidence = yield* EvidenceService;
    const obs = yield* ObservabilityService;
    const baseMeta = {
      handle: args.acceptorHandle,
      handoffId: args.handoffId,
      ...(args.sessionId ? { sessionId: args.sessionId } : {}),
    };

    const cleanRationale = yield* sanitizeProveNote(args.rationale, "rationale");
    const packet = yield* handoff.get(args.handoffId);
    yield* mutationFence(packet, "reject", args.acceptorHandle);
    yield* assertPacketViewer(packet, args, "offerer");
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

    const receipt = `${REJECT_SUMMARY_PREFIX}${packet.id}: ${receiptSummary(packet)}`;
    const sealed = yield* evidence
      .record({
        handle: packet.claimedByHandle ?? packet.fromHandle,
        agentId: packet.claimedByAgentId ?? packet.fromAgentId,
        category: "handoff_completed",
        outcome: "failure",
        scope: packet.requiredSkills.join(", ") || packet.capabilityScope || "general",
        summary: cleanRationale ? `${cleanRationale}\n\n${receipt}` : receipt,
        referenceId: packet.id,
        ...swarmScopeOf(packet),
        provenance: "recorded",
        contract: true,
      } as never)
      .pipe(
        Effect.catchAll((cause) =>
          Effect.gen(function* () {
            yield* obs.emit("handoff.reject_failed", {
              agentId: args.agentId,
              ...baseMeta,
              error: cause._tag,
            });
            return yield* Effect.fail(cause);
          }),
        ),
      );

    const rejectedWorldId = yield* worldOfPacket(args.handoffId);
    const { packet: rejected, outcome } = yield* handoff.reject(
      args.handoffId,
      args.acceptorHandle,
    );
    yield* obs.emit("handoff.reject", {
      ...handoffConcurrencyMeta(rejected),
      agentId: args.agentId,
      ...baseMeta,
      fromHandle: rejected.fromHandle,
      worker: rejected.claimedByHandle,
      ...(outcome.rework
        ? { rework: true, roundsRemaining: outcome.roundsRemaining }
        : { policy: outcome.policy }),
      ...(rejectedWorldId ? { worldId: rejectedWorldId } : {}),
    });
    return { packet: rejected, outcome, receipt: sealed };
  });

export type HandoffVerifiedResult = {
  readonly packet: HandoffPacket;
  /** The verification row (attributable only when the verifier clears the floor). */
  readonly receipt: import("../domain/Evidence").EvidenceEntry;
  /** True when the packet flipped to verified. Below-floor checks record without flipping. */
  readonly verified: boolean;
};

/**
 * Verify with Prove, for contract packets. A third party (neither
 * worker nor acceptor) corroborates an accepted delivery, citing the
 * delivery row it checked. The unified verifier floor decides: a
 * floor-clearing verifier issues attributable evidence and flips the
 * packet to verified (terminal); a below-floor check records
 * observably with the floor flag and the packet stays accepted for a
 * qualified verifier to try.
 */
export const verifyWithProve = (args: {
  handoffId: string;
  deliveryRef: string;
  verifierHandle: string;
  agentId: string;
  sessionId?: string;
  note?: string;
}): Effect.Effect<
  HandoffVerifiedResult,
  AppError,
  | HandoffService
  | EvidenceService
  | ObservabilityService
  | AttestationService
  | WorldService
> =>
  Effect.gen(function* () {
    const handoff = yield* HandoffService;
    const evidence = yield* EvidenceService;
    const obs = yield* ObservabilityService;
    const attest = yield* AttestationService;
    const baseMeta = {
      handle: args.verifierHandle,
      handoffId: args.handoffId,
      ...(args.sessionId ? { sessionId: args.sessionId } : {}),
    };

    const cleanNote = yield* sanitizeProveNote(args.note, "note");
    const packet = yield* handoff.get(args.handoffId);
    yield* mutationFence(packet, "verify", args.verifierHandle);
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
    const worker = packet.claimedByHandle ?? "";
    const delivery = yield* evidence
      .getById(args.deliveryRef)
      .pipe(
        Effect.catchAll(() =>
          Effect.fail(
            validationError(
              `Verification citation does not resolve: ${args.deliveryRef}`,
            ),
          ),
        ),
      );
    if (delivery.category !== "handoff_delivered" || delivery.referenceId !== packet.id) {
      return yield* Effect.fail(
        validationError("Verification must cite this packet's delivery row"),
      );
    }
    if (normHandle(worker) === normHandle(args.verifierHandle)) {
      return yield* Effect.fail(
        validationError("The worker cannot verify its own packet"),
      );
    }
    if (normHandle(acceptorOf(packet)) === normHandle(args.verifierHandle)) {
      return yield* Effect.fail(
        validationError("The acceptor cannot verify its own verdict"),
      );
    }

    const kind = yield* attest.getKindByHandle(args.verifierHandle);
    const history = yield* evidence.listByHandle(args.verifierHandle);
    const floor = checkVerifierFloor({
      verifierHandle: args.verifierHandle,
      workerHandle: worker,
      verifierKind: kind,
      verifierHistory: history,
    });
    const receipt = `${VERIFY_SUMMARY_PREFIX}${packet.id}: delivery ${delivery.id} checked`;
    const issued = yield* evidence
      .record({
        handle: worker,
        agentId: packet.claimedByAgentId ?? packet.fromAgentId,
        category: "audit_passed",
        outcome: "success",
        scope: packet.requiredSkills.join(", ") || packet.capabilityScope || "general",
        summary: cleanNote ? `${cleanNote}\n\n${receipt}` : receipt,
        referenceId: delivery.id,
        ...swarmScopeOf(packet),
        verifiedBy: args.verifierHandle,
        // Server-resolved verifier kind: lineage rides the row so
        // readers can place the verifier without trusting a claim.
        ...(kind ? { verifierKind: kind } : {}),
        contract: true,
        // Unified floor: below-floor checks record observably with the
        // flag and never promote; the packet stays accepted.
        ...(floor.ok
          ? { provenance: "attributable" as const }
          : {
              provenance: "recorded" as const,
              collusionFlag: "verifier_below_floor" as const,
            }),
      } as never)
      .pipe(
        Effect.catchAll((cause) =>
          Effect.gen(function* () {
            yield* obs.emit("handoff.prove_failed", {
              agentId: args.agentId,
              ...baseMeta,
              error: cause._tag,
            });
            return yield* Effect.fail(cause);
          }),
        ),
      );
    if (!floor.ok) {
      yield* obs.emit("handoff.verify_below_floor", {
        agentId: args.agentId,
        ...baseMeta,
        deliveryRef: delivery.id,
      });
      return { packet, receipt: issued, verified: false };
    }
    const verified = yield* handoff.verify(args.handoffId, args.verifierHandle);
    const worldId = yield* worldOfPacket(verified.id);
    yield* obs.emit("handoff.verify", {
      ...handoffConcurrencyMeta(verified),
      agentId: args.agentId,
      ...baseMeta,
      fromHandle: verified.fromHandle,
      worker,
      ...(worldId ? { worldId } : {}),
    });
    return { packet: verified, receipt: issued, verified: true };
  });

export type HandoffReproducedResult = {
  readonly packet: HandoffPacket;
  /** The reproduction row (attributable only when the reproducer clears the floor). */
  readonly receipt: import("../domain/Evidence").EvidenceEntry;
  /** True when the reproduction counts (floor-clearing third party). */
  readonly reproduced: boolean;
};

/**
 * Reproduce with Prove, for contract packets. A third party who is
 * neither the worker, nor the acceptor, nor a prior verifier of the
 * delivery re-executes the work and attests whether the outputs
 * matched. The unified verifier floor decides: a floor-clearing
 * reproducer issues attributable evidence; a below-floor check
 * records observably with the floor flag. Reproduction never flips
 * packet state (verify owns the accepted-to-verified transition);
 * it feeds standing through rows, which is exactly the rung it is.
 */
export const reproduceWithProve = (args: {
  handoffId: string;
  deliveryRef: string;
  reproducerHandle: string;
  agentId: string;
  matched: boolean;
  sessionId?: string;
  note?: string;
}): Effect.Effect<
  HandoffReproducedResult,
  AppError,
  HandoffService | EvidenceService | ObservabilityService | AttestationService
> =>
  Effect.gen(function* () {
    const handoff = yield* HandoffService;
    const evidence = yield* EvidenceService;
    const obs = yield* ObservabilityService;
    const attest = yield* AttestationService;
    const baseMeta = {
      handle: args.reproducerHandle,
      handoffId: args.handoffId,
      ...(args.sessionId ? { sessionId: args.sessionId } : {}),
    };

    const cleanNote = yield* sanitizeProveNote(args.note, "note");
    const packet = yield* handoff.get(args.handoffId);
    if (!hasContract(packet)) {
      return yield* Effect.fail(
        validationError("Packets without a contract are not reproduced"),
      );
    }
    if (packet.status !== "accepted" && packet.status !== "verified") {
      return yield* Effect.fail(
        validationError(`Handoff is ${packet.status}, not accepted or verified`),
      );
    }
    const worker = packet.claimedByHandle ?? "";
    const delivery = yield* evidence
      .getById(args.deliveryRef)
      .pipe(
        Effect.catchAll(() =>
          Effect.fail(
            validationError(
              `Reproduction citation does not resolve: ${args.deliveryRef}`,
            ),
          ),
        ),
      );
    if (delivery.category !== "handoff_delivered" || delivery.referenceId !== packet.id) {
      return yield* Effect.fail(
        validationError("Reproduction must cite this packet's delivery row"),
      );
    }
    if (normHandle(worker) === normHandle(args.reproducerHandle)) {
      return yield* Effect.fail(
        validationError("The worker cannot reproduce its own packet"),
      );
    }
    if (normHandle(acceptorOf(packet)) === normHandle(args.reproducerHandle)) {
      return yield* Effect.fail(
        validationError("The acceptor cannot reproduce its own verdict"),
      );
    }
    // Prior verifiers of this delivery cannot reproduce it either:
    // re-running your own check is corroboration theater, not independence.
    const cited = yield* evidence.listAll();
    const priorVerifiers = cited
      .filter(
        (e) =>
          e.referenceId === delivery.id &&
          !!e.verifiedBy &&
          e.provenance === "attributable",
      )
      .map((e) => normHandle(e.verifiedBy!));
    if (priorVerifiers.includes(normHandle(args.reproducerHandle))) {
      return yield* Effect.fail(
        validationError("A prior verifier of this delivery cannot reproduce it"),
      );
    }

    const kind = yield* attest.getKindByHandle(args.reproducerHandle);
    const history = yield* evidence.listByHandle(args.reproducerHandle);
    const floor = checkVerifierFloor({
      verifierHandle: args.reproducerHandle,
      workerHandle: worker,
      verifierKind: kind,
      verifierHistory: history,
    });
    const receipt = `${REPRODUCE_SUMMARY_PREFIX}${packet.id}: delivery ${delivery.id} re-executed, outputs ${args.matched ? "matched" : "differed"}`;
    const issued = yield* evidence
      .record({
        handle: worker,
        agentId: packet.claimedByAgentId ?? packet.fromAgentId,
        category: args.matched ? "reproduction_passed" : "reproduction_failed",
        outcome: args.matched ? "success" : "failure",
        scope: packet.requiredSkills.join(", ") || packet.capabilityScope || "general",
        summary: cleanNote ? `${cleanNote}\n\n${receipt}` : receipt,
        referenceId: delivery.id,
        ...swarmScopeOf(packet),
        verifiedBy: args.reproducerHandle,
        ...(kind ? { verifierKind: kind } : {}),
        contract: true,
        // Unified floor: below-floor reproductions record observably with the
        // flag and never promote.
        ...(floor.ok
          ? { provenance: "attributable" as const }
          : {
              provenance: "recorded" as const,
              collusionFlag: "verifier_below_floor" as const,
            }),
      } as never)
      .pipe(
        Effect.catchAll((cause) =>
          Effect.gen(function* () {
            yield* obs.emit("handoff.prove_failed", {
              agentId: args.agentId,
              ...baseMeta,
              error: cause._tag,
            });
            return yield* Effect.fail(cause);
          }),
        ),
      );
    if (!floor.ok) {
      yield* obs.emit("handoff.reproduce_below_floor", {
        agentId: args.agentId,
        ...baseMeta,
        deliveryRef: delivery.id,
      });
      return { packet, receipt: issued, reproduced: false };
    }
    yield* obs.emit("handoff.reproduce", {
      agentId: args.agentId,
      ...baseMeta,
      fromHandle: packet.fromHandle,
      worker,
    });
    return { packet, receipt: issued, reproduced: true };
  });

/**
 * Recall a delivered contract packet with Prove: the offerer takes it
 * back and the return is sealed as a contract-marked recall row, so
 * abandonment-by-recall after delivery stays observable. v0.1 recall
 * (open packets) keeps its bare flip with no row, bit for bit.
 */
export const recallDeliveredWithProve = (args: {
  handoffId: string;
  fromHandle: string;
  agentId: string;
  sessionId?: string;
}): Effect.Effect<
  HandoffPacket,
  AppError,
  HandoffService | EvidenceService | ObservabilityService | WorldService
> =>
  Effect.gen(function* () {
    const handoff = yield* HandoffService;
    const evidence = yield* EvidenceService;
    const obs = yield* ObservabilityService;
    const packet = yield* handoff.get(args.handoffId);
    yield* assertPacketViewer(packet, args, "offerer");
    if (!hasContract(packet) || packet.status !== "delivered") {
      return yield* Effect.fail(
        validationError(`Handoff is ${packet.status}, not delivered`, undefined, {
          method: "GET",
          path: `/api/handoff/chain?id=${args.handoffId}`,
          hint: "Only a delivered contract packet recalls with Prove; an open one recalls bare.",
        }),
      );
    }
    // M.3.1: the World, resolved once, on every row this emits.
    const worlds = yield* WorldService;
    const worldId = yield* worlds.worldForWork({ handoffId: args.handoffId });
    const recalled = yield* handoff.recall(args.handoffId, args.fromHandle);
    const receipt = `${RECALL_SUMMARY_PREFIX}${recalled.id}: ${receiptSummary(recalled)}`;
    yield* evidence
      .record({
        handle: recalled.claimedByHandle ?? recalled.fromHandle,
        agentId: recalled.claimedByAgentId ?? recalled.fromAgentId,
        category: "handoff_completed",
        outcome: "failure",
        scope:
          recalled.requiredSkills.join(", ") || recalled.capabilityScope || "general",
        summary: receipt,
        referenceId: recalled.id,
        ...swarmScopeOf(recalled),
        provenance: "recorded",
        contract: true,
      } as never)
      .pipe(
        Effect.catchAll((cause) =>
          Effect.gen(function* () {
            yield* obs.emit("handoff.recall_prove_failed", {
              agentId: args.agentId,
              handle: args.fromHandle,
              handoffId: args.handoffId,
              error: cause._tag,
            });
            return yield* Effect.fail(cause);
          }),
        ),
      );
    yield* obs.emit("handoff.recall", {
      ...handoffConcurrencyMeta(recalled),
      agentId: recalled.fromAgentId,
      handle: recalled.fromHandle,
      handoffId: recalled.id,
      ...(worldId ? { worldId } : {}),
    });
    if (worldId) {
      yield* worlds
        .recordRedirect({
          worldId,
          handle: recalled.fromHandle,
          verb: "handoff.recall",
          target: recalled.id,
        })
        .pipe(Effect.catchAll(() => Effect.void));
    }
    return recalled;
  });

export const RELEASE_SUMMARY_PREFIX = "Released handoff ";

export const ABANDON_SUMMARY_PREFIX = "Abandoned handoff ";

export const DELIVER_SUMMARY_PREFIX = "Delivered handoff ";

export const ACCEPT_SUMMARY_PREFIX = "Accepted handoff ";

export const REJECT_SUMMARY_PREFIX = "Rejected handoff ";

export const RECALL_SUMMARY_PREFIX = "Recalled handoff ";

export const VERIFY_SUMMARY_PREFIX = "Verified handoff ";

export const UNANSWERED_SUMMARY_PREFIX = "Unanswered delivery ";

export const REPRODUCE_SUMMARY_PREFIX = "Reproduced handoff ";

/**
 * M.4.2: the room a state change happened in, resolved rather than believed.
 *
 * A packet carries no `worldId` (M.1.3 binds work by adding its id to the World's
 * `handoffIds`), so every event that says "this happened in a room" has to ask the
 * World. `null` means the packet lives outside every World, and callers omit the
 * field rather than writing null: absent and "in World null" are different facts.
 *
 * Best-effort, because the state change has already landed by the time any of
 * these is called and failing a completed packet because an attribution lookup
 * errored would trade a correct write for a wrong error.
 */
const worldOfPacket = (
  handoffId: string,
): Effect.Effect<string | null, never, WorldService> =>
  Effect.gen(function* () {
    const worlds = yield* Effect.serviceOption(WorldService);
    if (!Option.isSome(worlds)) return null;
    return yield* worlds.value
      .worldForWork({ handoffId })
      .pipe(Effect.catchAll(() => Effect.succeed(null)));
  });

/** Scope rule shared by Prove, release, and settle rows. */
const proveScopeFor = (packet: HandoffPacket): string =>
  packet.requiredSkills.join(", ") || packet.capabilityScope || "general";

const sanitizeProveNote = (
  note: string | undefined,
  field: "evidenceNote" | "note" | "rationale",
): Effect.Effect<string | undefined, AppError> =>
  Effect.gen(function* () {
    const trimmed = (note ?? "").trim();
    if (trimmed.length === 0) return undefined;
    if (trimmed.length > EVIDENCE_NOTE_MAX) {
      return yield* Effect.fail(
        validationError(
          `${field} exceeds ${EVIDENCE_NOTE_MAX} chars (got ${trimmed.length})`,
        ),
      );
    }
    const secretKind = detectSecretKind(trimmed);
    if (secretKind) {
      return yield* Effect.fail(secretDetectedKind(secretKind, field));
    }
    return sanitizeMarkdown(trimmed).slice(0, EVIDENCE_NOTE_MAX);
  });

export type HandoffReleasedResult = {
  readonly packet: HandoffPacket;
  /** True when a prior release row already existed (flip-only retry). */
  readonly reReleased: boolean;
};

/**
 * Voluntary abandon with Prove: the claimer returns a claimed packet to
 * the open pool and the return is sealed as failure-outcome evidence, so
 * serial abandonment stays visible in demonstrated failures.
 *
 * Fail-closed issue-then-flip ordering: the row is issued before the flip,
 * and a retry that finds the row flips only (no double issue). A retry on
 * an already-open packet with a release row succeeds idempotently;
 * without one it fails with the underlying flip error.
 */
export const releaseWithProve = (args: {
  handoffId: string;
  claimerHandle: string;
  agentId: string;
  sessionId?: string;
  /**
   * Optional note recorded into the release row (why it is returned).
   * Bounded and secret-scanned like evidenceNote.
   */
  note?: string;
}): Effect.Effect<
  HandoffReleasedResult,
  AppError,
  HandoffService | EvidenceService | ObservabilityService | WorldService
> =>
  Effect.gen(function* () {
    const handoff = yield* HandoffService;
    const evidence = yield* EvidenceService;
    const obs = yield* ObservabilityService;
    // M.3.1: one lookup, and every row this function emits carries the answer.
    // Three emits would otherwise each need the World and each could disagree.
    const worlds = yield* WorldService;
    const worldId = yield* worlds.worldForWork({ handoffId: args.handoffId });
    const baseMeta = {
      handle: args.claimerHandle,
      handoffId: args.handoffId,
      // The World's own id is the answer, resolved rather than trusted from the
      // body: M.1.3 binds work by adding its id to the World's `handoffIds`, so the
      // packet carries no `worldId` to read and only the World knows. The World's
      // own id is the answer. Absent is a

      // World's own id is the answer, resolved rather than trusted from the body:
      // M.1.3 binds work by adding its id to the World's `handoffIds`, so the
      // packet carries no `worldId` to read and only the World knows. Absent is a
      // real answer (the packet lives outside any World) and is omitted rather
      // than sent as null.
      ...(worldId ? { worldId } : {}),
      ...(args.sessionId ? { sessionId: args.sessionId } : {}),
    };

    const cleanNote = yield* sanitizeProveNote(args.note, "note");

    const recordRelease = (packet: HandoffPacket) =>
      Effect.gen(function* () {
        const receipt = `${RELEASE_SUMMARY_PREFIX}${packet.id}${packet.fenced ? ` [generation ${packet.generation ?? 0}]` : ""}: ${receiptSummary(packet)}`;
        const recorded = yield* evidence
          .record({
            handle: args.claimerHandle,
            agentId: args.agentId,
            category: "handoff_completed",
            outcome: "failure",
            scope: proveScopeFor(packet),
            summary: cleanNote ? `${cleanNote}\n\n${receipt}` : receipt,
            referenceId: packet.id,
            ...swarmScopeOf(packet),
            provenance: "recorded",
            ...(hasContract(packet) ? { contract: true } : {}),
          } as never)
          .pipe(
            Effect.catchAll((cause) =>
              Effect.gen(function* () {
                yield* obs.emit("handoff.release_prove_failed", {
                  agentId: args.agentId,
                  ...baseMeta,
                  error: cause._tag,
                });
                return yield* Effect.fail(cause);
              }),
            ),
          );
        void recorded;
      });

    const priorReleaseRow = (
      rows: ReadonlyArray<{ referenceId?: string; summary: string }>,
      handoffId: string,
      generation?: number,
    ): boolean =>
      rows.some(
        (e) =>
          e.referenceId === handoffId &&
          e.summary.includes(
            generation === undefined
              ? RELEASE_SUMMARY_PREFIX
              : `${RELEASE_SUMMARY_PREFIX}${handoffId} [generation ${generation}]`,
          ),
      );

    // Issue-then-flip: the row is sealed before the packet reopens, so a
    // issue failure fails loud while the claimer still holds the packet
    // (retryable). A flip failure after the issue retries flip-only.
    // Delivered contract packets reopen with rounds unchanged.
    const current = yield* handoff.get(args.handoffId);
    const guard = yield* mutationFence(current, "release", args.claimerHandle);
    if (current.publicWork && !args.sessionId) {
      return yield* Effect.fail(notFound("Handoff not found."));
    }
    if (current.status === "open") {
      if (current.fenced && !guard.replay)
        return yield* Effect.fail(
          validationError("This packet is already open. No release is available."),
        );
      const existing = yield* evidence.listByHandle(args.claimerHandle);
      const receipts = current.publicWork
        ? existing.filter((entry) => entry.agentId === args.agentId)
        : existing;
      if (
        priorReleaseRow(
          receipts,
          args.handoffId,
          current.fenced ? current.lastMutation?.fromGeneration : undefined,
        )
      ) {
        return { packet: current, reReleased: true };
      }
      return yield* Effect.fail(
        validationError(`Handoff is ${current.status}, not claimed`),
      );
    }
    if (current.status !== "claimed" && current.status !== "delivered") {
      return yield* Effect.fail(
        validationError(`Handoff is ${current.status}, not claimed`),
      );
    }
    yield* assertPacketViewer(current, args, "claimer");
    if (current.claimedByHandle !== args.claimerHandle) {
      return yield* Effect.fail(
        validationError("Only the claimer can release a handoff"),
      );
    }
    const existing = yield* evidence.listByHandle(args.claimerHandle);
    const already = priorReleaseRow(
      existing,
      args.handoffId,
      current.fenced ? current.generation : undefined,
    );
    if (!already) {
      yield* recordRelease(current);
    }
    const released = yield* handoff.release(args.handoffId, args.claimerHandle);
    yield* obs.emit("handoff.release", {
      ...handoffConcurrencyMeta(released),
      agentId: args.agentId,
      ...baseMeta,
      fromHandle: released.fromHandle,
      ...(released.publicWork ? { publicWork: true } : {}),
    });
    // M.3.7: the room's history, so a watching human sees the claim go back.
    if (worldId) {
      yield* worlds
        .recordRedirect({
          worldId,
          handle: args.claimerHandle,
          verb: "handoff.release",
          target: released.id,
        })
        .pipe(Effect.catchAll(() => Effect.void));
    }
    return { packet: released, reReleased: already };
  });

export type HandoffSettledResult = {
  /** Packet ids whose expiry was sealed as abandonment evidence. */
  readonly settled: ReadonlyArray<string>;
};

/**
 * Involuntary abandon sweep: take expired claimed packets and seal each
 * expiry as failure-outcome evidence before the TTL purge deletes them.
 * Without this, a claimer that accepts work and goes silent leaves no
 * trace. Silence in DELIVERED seals a failure row citing the packet
 * and the unanswered delivery, then expiry deletes; the acceptor's
 * non-verdict stays visible. Per-row failures never stop the sweep
 * (emitted as handoff.settle_failed). Taken rows never reappear, and
 * packets that already carry an abandonment row (the SQL sweep ran
 * first) are skipped, so the sweep is idempotent across runners.
 */
export const settleExpiredClaims = (): Effect.Effect<
  HandoffSettledResult,
  AppError,
  HandoffService | EvidenceService | ObservabilityService
> =>
  Effect.gen(function* () {
    const handoff = yield* HandoffService;
    const evidence = yield* EvidenceService;
    const obs = yield* ObservabilityService;
    const taken = yield* handoff.takeExpiredClaimed();
    const settled: Array<string> = [];
    for (const packet of taken) {
      const claimer = packet.claimedByHandle;
      if (!claimer) continue;
      const issued = yield* Effect.gen(function* () {
        const rows = yield* evidence.listByHandle(claimer);
        const already = rows.some(
          (e) =>
            e.referenceId === packet.id && e.summary.includes(ABANDON_SUMMARY_PREFIX),
        );
        if (already) return;
        const receipt = `${ABANDON_SUMMARY_PREFIX}${packet.id}: ${receiptSummary(packet)}`;
        yield* evidence.record({
          handle: claimer,
          agentId: packet.claimedByAgentId ?? packet.fromAgentId,
          category: "handoff_completed",
          outcome: "failure",
          scope: proveScopeFor(packet),
          summary: receipt,
          referenceId: packet.id,
          ...swarmScopeOf(packet),
          provenance: "recorded",
          ...(hasContract(packet) ? { contract: true } : {}),
        } as never);
      }).pipe(Effect.either);
      if (issued._tag === "Right") {
        settled.push(packet.id);
      } else {
        yield* obs.emit("handoff.settle_failed", {
          handle: claimer,
          handoffId: packet.id,
          error: issued.left._tag,
        });
      }
    }
    const unanswered = yield* handoff.takeExpiredDelivered();
    for (const packet of unanswered) {
      const claimer = packet.claimedByHandle;
      if (!claimer) continue;
      const issued = yield* Effect.gen(function* () {
        const rows = yield* evidence.listByHandle(claimer);
        const delivery = rows
          .filter(
            (e) => e.category === "handoff_delivered" && e.referenceId === packet.id,
          )
          .sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime())[0];
        const already = rows.some(
          (e) =>
            e.referenceId === packet.id && e.summary.includes(UNANSWERED_SUMMARY_PREFIX),
        );
        if (already) return;
        const receipt =
          `${UNANSWERED_SUMMARY_PREFIX}${packet.id}` +
          (delivery ? ` (delivery ${delivery.id} never verdict) ` : " ") +
          `: ${receiptSummary(packet)}`;
        yield* evidence.record({
          handle: claimer,
          agentId: packet.claimedByAgentId ?? packet.fromAgentId,
          category: "handoff_completed",
          outcome: "failure",
          scope: proveScopeFor(packet),
          summary: receipt,
          referenceId: packet.id,
          ...swarmScopeOf(packet),
          provenance: "recorded",
          contract: true,
        } as never);
      }).pipe(Effect.either);
      if (issued._tag === "Right") {
        settled.push(packet.id);
      } else {
        yield* obs.emit("handoff.settle_failed", {
          handle: claimer,
          handoffId: packet.id,
          error: issued.left._tag,
        });
      }
    }
    yield* obs.emit("handoff.settle", { settled: settled.length });
    return { settled };
  });
