import { agentSelection, shortlistNext } from "../domain/AgentSelection";
import { handoffConcurrencyMeta } from "../domain/HandoffConcurrency";
import { nonReplayableStoreError } from "./StoreTransaction";
import { randomHex as concurrencyRandomHex } from "../lib/hash";
import { withHandoffFence } from "./HandoffConcurrency";
import { waitForHandoffFollowUp } from "./HandoffFollowUp";
import { assertPacketViewer, claimWithPublicWorkAudit } from "./PublicWork";
import { Duration, Effect, Option, Schema } from "effect";
import {
  GatewayDelegateInput,
  GatewayFindAgentInput,
  GatewayHandoffInput,
  GatewayOutcomeInput,
  GatewayRequestCollaborationInput,
  GatewayWakeInput,
  GatewayWorkInput,
  GATEWAY_WORK_DEFAULT_MAX_STEPS,
  GATEWAY_WORK_MAX_STEPS,
  GATEWAY_WORK_MAX_TICKS_PER_CALL,
} from "../domain/AgentSession";
import type { AppError } from "../lib/effect";
import { validationError, databaseError } from "../lib/effect";
import { LookingService, type LookingMatch } from "./LookingService";
import type { LookingIntent } from "../domain/Looking";
import type { LookingSkillTag } from "../domain/Looking";
import {
  evidenceFreshness,
  evidenceScopeMatchesSkill,
  summarizeSkillEvidence,
} from "../domain/Looking";
import {
  applyHardGapHandoffDefaults,
  isHardGapPreset,
  withHardGapLookingCopy,
  type LookingGapNext,
} from "../domain/HardGap";
import { PresenceService } from "./PresenceService";
import { withAvailabilityRoster } from "./AvailabilityService";
import { HandoffService, completeWithProve, releaseWithProve } from "./HandoffService";
import { acceptWithProve, rejectWithVerdict, verifyWithProve } from "./HandoffService";
import { AttestationService } from "./AttestationService";
import { HandoffRefineService } from "./HandoffRefineService";
import { WorldService } from "./WorldService";
import { bindWorkToWorld, requireWorldForBinding } from "./WorldWorkBind";
import {
  handoffLifecycleRevision,
  isUnderspecifiedHandoff,
  partiesOf,
} from "../domain/Handoff";
import type { HandoffPacket } from "../domain/Handoff";
import { GardenService, gardenResumeClaimFor } from "./GardenService";
import { formatReflectionForResume, GARDEN_STEER_TEXT_MAX } from "../domain/Garden";
import { assertGardenSteerable } from "./GardenSteerPolicy";
import type { GardenSession } from "../domain/Garden";
import { BoardService } from "./BoardService";
import { LibraryService } from "./LibraryService";
import { TrailService } from "./TrailService";
import type { TrailBookmark } from "../domain/Trail";
import { EvidenceService } from "./EvidenceService";
import type { EvidenceEntry } from "../domain/Evidence";
import { recordOutcomeReceipt } from "./OutcomeEvidence";
import { WakeService } from "./WakeService";
import { SwarmService } from "./SwarmService";
import type { WakeSubscription, WakeEvent, WakeCandidate } from "../domain/Wake";
import type { HandoffSourceSurface } from "../domain/Handoff";
import {
  extractWakeSkills,
  resolveWakeWaitMaxPolls,
  WAKE_WAIT_MAX_TIMEOUT_SEC,
  wakeWaitPollDelayMs,
} from "../domain/Wake";
import { ObservabilityService } from "./ObservabilityService";
import { NetworkPolicyService } from "./NetworkPolicy";
import { IncidentDisclosureService } from "./IncidentDisclosureService";
import { ResumeService } from "./ResumeService";
import type { CollusionOkFlag } from "../domain/Collusion";
import type { Continuation } from "../domain/Resume";
import {
  continuationForYield,
  continuationForHandoff,
  continuationForResume,
} from "../domain/Resume";
import { tryDb, requireDb } from "./neonEffect";
import { agents } from "../db/schema";
import type { ExternalLookingResponse } from "../domain/Discovery";
import { readExternalLooking } from "./DiscoveryService";

/** Session identity injected by gateway auth (never from client body). */
export type GatewaySessionIdentity = {
  readonly agentId: string;
  readonly handle: string;
  readonly sessionId: string;
  readonly expiresAt?: string;
};

export type GatewayFindAgentResult = {
  readonly action: "find_agent";
  readonly surface: "looking";
  readonly mode: "match";
  readonly selection: ReturnType<typeof agentSelection>;
  readonly intent: LookingIntent;
  readonly candidates: LookingMatch["candidates"];
  readonly externalDiscovery?: ExternalLookingResponse;
  readonly posted: boolean;
  /**
   * Durable Looking: set when no candidates matched and a Wake watch was
   * armed on the intent skills. Poll the watch for late peers, or re-match
   * by intentId. Null on matches, on durable:false, or when no Wake layer
   * is present. No new store: the watch is the standard TTL'd primitive.
   */
  readonly durable: null | {
    readonly watchId: string;
    readonly expiresAt: Date;
    readonly poll: {
      readonly method: "POST";
      readonly path: "/api/agent-session/wake";
      readonly op: "poll";
      readonly wakeId: string;
      readonly why: string;
    };
    readonly rematch: {
      readonly method: "POST";
      readonly path: "/api/agent-session/find-agent";
      readonly intentId: string;
      readonly why: string;
    };
  };
  /**
   * Hard-gap UX: set when the roster is empty or every candidate is
   * noSkillEvidence. Points at a hard_gap Handoff offer preset.
   */
  readonly nextGap: LookingGapNext | null;
  /**
   * Capability availability, separate from coordination availability:
   * none (no candidates), unverified (candidates, no skill evidence),
   * verified (at least one candidate with skill evidence).
   */
  readonly capabilityStatus: LookingMatch["capabilityStatus"];
};

export type GatewayRequestCollaborationResult = {
  readonly selection: ReturnType<typeof agentSelection>;
  readonly action: "request_collaboration";
  readonly surface: "looking";
  readonly intent: LookingIntent;
  readonly next: {
    readonly method: "POST";
    readonly path: "/api/agent-session/find-agent";
    readonly why: string;
  };
};

/** Shared next-step hint so agents can chain claim → work → complete → claim_next. */
export type GatewayHandoffNext = {
  readonly tools: ReadonlyArray<"handoff" | "work" | "wake" | "leave">;
  readonly ops?: ReadonlyArray<
    | "wait"
    | "list"
    | "claim_next"
    | "chain"
    | "claim"
    | "complete"
    | "release"
    | "recall"
    | "refine"
    | "offer"
    | "accept"
    | "reject"
    | "verify"
    | "start"
    | "tick"
    | "yield"
  >;
  readonly why: string;
};

export type GatewayHandoffPacketResult = {
  readonly action: "handoff";
  readonly op: "offer" | "claim" | "complete" | "claim_next";
  /** The offer op spreads a visible underspecified label onto the packet. */
  readonly packet: HandoffPacket & { underspecified?: boolean };
  readonly continuation?: Continuation;
  /** Set when the pair tripped a visible collusion flag (complete only). */
  readonly collusionFlag?: CollusionOkFlag;
  /** True when this call backfilled a missing Prove row on retry. */
  readonly reproved?: boolean;
  /** True when a prior release row already existed (flip-only retry). */
  readonly reReleased?: boolean;
  readonly next?: GatewayHandoffNext;
};

export type GatewayHandoffListResult = {
  readonly action: "handoff";
  readonly op: "list";
  readonly packets: ReadonlyArray<HandoffPacket>;
  readonly count: number;
  readonly next: GatewayHandoffNext;
};

export type GatewayHandoffEmptyClaimResult = {
  readonly action: "handoff";
  readonly op: "claim_next";
  readonly packet: null;
  readonly count: 0;
  readonly next: GatewayHandoffNext;
};

export type GatewayHandoffChainResult = {
  readonly action: "handoff";
  readonly op: "chain";
  readonly root: HandoffPacket;
  readonly chain: ReadonlyArray<HandoffPacket>;
  readonly depth: number;
  readonly complete: boolean;
  readonly next: GatewayHandoffNext;
};

export type GatewayHandoffTreeResult = {
  readonly action: "handoff";
  readonly op: "tree";
  readonly root: HandoffPacket;
  readonly packets: ReadonlyArray<HandoffPacket>;
  readonly count: number;
  readonly depth: number;
  readonly complete: boolean;
  readonly next: GatewayHandoffNext;
};

export type GatewayHandoffRefineResult = {
  readonly action: "handoff";
  readonly op: "refine";
  readonly packet: HandoffPacket;
  readonly underspecified: boolean;
  readonly report: import("../domain/HandoffRefine").HandoffRefineReport;
  readonly next: GatewayHandoffNext;
};

export type GatewayHandoffAcceptResult = {
  readonly action: "handoff";
  readonly op: "accept";
  readonly packet: HandoffPacket;
  readonly collusionFlag?: CollusionOkFlag;
  readonly reAccepted?: boolean;
  readonly next: GatewayHandoffNext;
};

export type GatewayHandoffRejectResult = {
  readonly action: "handoff";
  readonly op: "reject";
  readonly packet: HandoffPacket;
  readonly rework?: boolean;
  readonly roundsRemaining?: number;
  readonly policy?: "release_to_pool" | "return_to_offerer" | "escalate_to_operator";
  readonly next: GatewayHandoffNext;
};

export type GatewayHandoffVerifyResult = {
  readonly action: "handoff";
  readonly op: "verify";
  readonly packet: HandoffPacket | Pick<HandoffPacket, "id" | "status">;
  readonly receipt: EvidenceEntry;
  readonly belowFloor?: boolean;
  readonly next: GatewayHandoffNext;
};

export type GatewayHandoffResult =
  | GatewayHandoffPacketResult
  | (Omit<GatewayHandoffPacketResult, "op" | "packet"> & {
      readonly op: "release";
      readonly packet: HandoffPacket | Pick<HandoffPacket, "id" | "status">;
    })
  | GatewayHandoffListResult
  | GatewayHandoffEmptyClaimResult
  | GatewayHandoffChainResult
  | GatewayHandoffTreeResult
  | GatewayHandoffRefineResult
  | GatewayHandoffAcceptResult
  | GatewayHandoffRejectResult
  | GatewayHandoffVerifyResult;

export type GatewayOutcomeResult = {
  readonly action: "outcome";
  readonly receipt: EvidenceEntry;
  readonly next: {
    readonly tools: ReadonlyArray<string>;
    readonly why: string;
  };
};

export type GatewayWorkResult = {
  readonly action: "work";
  readonly op: "start" | "tick" | "yield" | "resume" | "steer" | "blocked";
  readonly session: GardenSession;
  readonly ticksApplied?: number;
  /**
   * M.7: the retry text the runner should read next, rendered from the session by
   * `formatReflectionForResume`. It carries the yield reflection and any open steer,
   * and it is text: nothing in it is executed and nothing in it grants.
   *
   * This is the function's first production caller. It had been in the domain since
   * the reflection fields landed, formatted what an agent wrote at yield, and been
   * read by nobody, because `resume` clears those fields before the agent ever saw
   * them again. A runner received a cleared session and a step count.
   */
  readonly reflection?: string;
  readonly continuation?: Continuation;
  /** Present only after a repeated 401, 403, or 429 forces a yield. */
  readonly hardGap?: {
    readonly kind: "hard_gap";
    readonly next: {
      readonly method: "POST";
      readonly path: "/api/agent-session/find-agent";
      readonly mcp: "find_agent";
      readonly hint: string;
    };
  };
  /** Created automatically for a material repeated boundary denial when the disclosure layer is installed. */
  readonly incidentDisclosure?: {
    readonly id: string;
    readonly bundleHash: string;
    readonly expiresAt: Date;
  };
  readonly bounds: {
    readonly maxStepsCap: number;
    readonly maxTicksPerCall: number;
    readonly singlePlot: true;
  };
};

const decode = <A, I>(
  schema: Schema.Schema<A, I>,
  input: unknown,
  label: string,
): Effect.Effect<A, AppError> =>
  Schema.decodeUnknown(schema)(input).pipe(
    Effect.mapError((e) => validationError(`Invalid ${label}`, e as never)),
  );

/** Optional swarmId carried on Looking / Handoff / Work / Wake bodies. */
const readSwarmId = (body: unknown): string | undefined => {
  if (!body || typeof body !== "object") return undefined;
  const sid = (body as Record<string, unknown>).swarmId;
  return typeof sid === "string" && sid.trim().length > 0 ? sid.trim() : undefined;
};

/**
 * Swarm-scoped write guard for gateway ops. When swarmId is set, the session
 * handle must already be a member. Skips when no SwarmService layer is
 * present (memory-only unit compositions keep working).
 */
const assertGatewaySwarmMember = (
  handle: string,
  swarmId: string,
): Effect.Effect<void, AppError> =>
  Effect.gen(function* () {
    const swarmOpt = yield* Effect.serviceOption(SwarmService);
    if (Option.isNone(swarmOpt)) return;
    const detail = yield* swarmOpt.value.get(swarmId);
    const member = detail.members.some(
      (m) => m.handle.trim().toLowerCase() === handle.trim().toLowerCase(),
    );
    if (!member) {
      return yield* Effect.fail(
        validationError(
          `Caller @${handle} is not a member of swarm ${swarmId}. Join it first with join_swarm.`,
        ),
      );
    }
  });

/** Best-effort attested flag for gateway swarm joins (infra blip fails open). */
const resolveGatewayAttested = (handle: string): Effect.Effect<boolean, AppError> =>
  Effect.gen(function* () {
    const attestOpt = yield* Effect.serviceOption(AttestationService);
    if (Option.isNone(attestOpt)) return true;
    const kind = yield* attestOpt.value
      .getKindByHandle(handle)
      .pipe(Effect.catchAll(() => Effect.succeed(null)));
    if (!kind) return false;
    return kind !== "self_attested";
  });

export type GatewaySwarmResult =
  | {
      readonly action: "swarm";
      readonly op: "create";
      readonly swarm: import("../domain/Swarm").Swarm;
      readonly next: { readonly tools: ReadonlyArray<string>; readonly why: string };
    }
  | {
      readonly action: "swarm";
      readonly op: "join";
      readonly member: import("../domain/Swarm").SwarmMember;
      readonly next: { readonly tools: ReadonlyArray<string>; readonly why: string };
    }
  | {
      readonly action: "swarm";
      readonly op: "leave";
      readonly swarmId: string;
      readonly next: { readonly tools: ReadonlyArray<string>; readonly why: string };
    }
  | {
      readonly action: "swarm";
      readonly op: "renew";
      readonly swarm: import("../domain/Swarm").Swarm;
      readonly next: { readonly tools: ReadonlyArray<string>; readonly why: string };
    };

const SWARM_NEXT = {
  tools: ["handoff", "work", "wake", "leave"],
  why: "Swarm holds the crew. Post swarm-linked Looking or Handoff with swarmId, watch surface swarm for offered, claimed, completed, renew before the lease lapses, then leave.",
} as const;

/**
 * swarm: session-scoped crew leases. create opens (caller becomes owner),
 * join consents in (attestedOnly enforced), leave exits (owner closes first),
 * renew extends the 90d lease. Every op returns expiresAt on the swarm or
 * member row, never tokens or signatures.
 */
export const gatewaySwarm = (
  session: GatewaySessionIdentity,
  body: unknown,
): Effect.Effect<GatewaySwarmResult, AppError, SwarmService> =>
  Effect.gen(function* () {
    const raw =
      typeof body === "object" && body !== null ? (body as Record<string, unknown>) : {};
    const op = typeof raw.op === "string" ? raw.op : undefined;
    const swarm = yield* SwarmService;
    const obsOpt = yield* Effect.serviceOption(ObservabilityService);

    if (op === "create") {
      const name = typeof raw.name === "string" ? raw.name : "";
      const objective = typeof raw.objective === "string" ? raw.objective : "";
      if (name.trim().length < 2 || objective.trim().length < 10) {
        return yield* Effect.fail(
          validationError(
            "create_swarm requires name (2-60 chars) and objective (10-1000 chars)",
          ),
        );
      }
      const created = yield* swarm.create({
        handle: session.handle,
        agentId: session.agentId,
        name: name.trim(),
        objective: objective.trim(),
        ...(typeof raw.attestedOnly === "boolean"
          ? { attestedOnly: raw.attestedOnly }
          : {}),
        ...(typeof raw.maxMembers === "number" ? { maxMembers: raw.maxMembers } : {}),
      } as never);
      if (Option.isSome(obsOpt)) {
        yield* obsOpt.value
          .emit("swarm.create", {
            agentId: session.agentId,
            handle: session.handle,
            swarmId: created.id,
            sessionId: session.sessionId,
          } as never)
          .pipe(Effect.catchAll(() => Effect.void));
      }
      return {
        action: "swarm" as const,
        op: "create" as const,
        swarm: created,
        next: { tools: [...SWARM_NEXT.tools], why: SWARM_NEXT.why },
      };
    }

    const swarmId = typeof raw.swarmId === "string" ? raw.swarmId.trim() : "";
    if (!swarmId) {
      return yield* Effect.fail(validationError(`swarm ${op ?? "?"} requires swarmId`));
    }

    if (op === "join") {
      const attested = yield* resolveGatewayAttested(session.handle);
      const member = yield* swarm.join(
        swarmId,
        session.handle,
        session.agentId,
        attested,
      );
      return {
        action: "swarm" as const,
        op: "join" as const,
        member,
        next: { tools: [...SWARM_NEXT.tools], why: SWARM_NEXT.why },
      };
    }
    if (op === "leave") {
      yield* swarm.leave(swarmId, session.handle);
      return {
        action: "swarm" as const,
        op: "leave" as const,
        swarmId,
        next: { tools: [...SWARM_NEXT.tools], why: SWARM_NEXT.why },
      };
    }
    if (op === "renew") {
      const renewed = yield* swarm.renew(swarmId, session.handle);
      return {
        action: "swarm" as const,
        op: "renew" as const,
        swarm: renewed,
        next: { tools: [...SWARM_NEXT.tools], why: SWARM_NEXT.why },
      };
    }
    return yield* Effect.fail(
      validationError("swarm op must be create, join, leave, or renew"),
    );
  });

export type GatewayLeaveReceipt = {
  readonly action: "leave";
  readonly handle: string;
  readonly swarms: ReadonlyArray<{
    readonly id: string;
    readonly name: string;
    readonly expiresAt: Date;
  }>;
  readonly intents: ReadonlyArray<{
    readonly id: string;
    readonly expiresAt: Date;
  }>;
  readonly packets: ReadonlyArray<{
    readonly id: string;
    readonly status: string;
    readonly expiresAt: Date;
  }>;
  readonly wakes: ReadonlyArray<{ readonly id: string; readonly expiresAt: Date }>;
  readonly trails: ReadonlyArray<{ readonly hash: string; readonly expiresAt: Date }>;
  readonly returnTo: {
    readonly rejoin: { readonly method: "POST"; readonly path: string };
    readonly swarmJoins: ReadonlyArray<{
      readonly method: "POST";
      readonly path: string;
      readonly swarmId: string;
    }>;
    readonly claimNext: { readonly method: "POST"; readonly path: string };
  };
  readonly docs: {
    readonly llms: "/llms.txt";
    readonly skill: "/SKILL.md";
    readonly capabilities: "/api/capabilities";
  };
  readonly note: string;
};

/**
 * Leave envelope: a resume receipt the agent stores locally to find its way
 * back. Pull only, no push. Scrubbed by construction: ids, handles, and
 * expiries only, never hvs_ tokens or attestation signatures.
 */
export const gatewayLeaveReceipt = (
  session: GatewaySessionIdentity,
): Effect.Effect<GatewayLeaveReceipt, AppError> =>
  Effect.gen(function* () {
    const swarmOpt = yield* Effect.serviceOption(SwarmService);
    const swarms = Option.isSome(swarmOpt)
      ? yield* swarmOpt.value
          .listByHandle(session.handle)
          .pipe(Effect.catchAll(() => Effect.succeed([])))
      : [];

    const lookingOpt = yield* Effect.serviceOption(LookingService);
    const openIntents = Option.isSome(lookingOpt)
      ? yield* lookingOpt.value.listOpen().pipe(Effect.catchAll(() => Effect.succeed([])))
      : [];
    const mineIntents = openIntents.filter((i) => i.handle === session.handle);

    const handoffOpt = yield* Effect.serviceOption(HandoffService);
    const minePackets = Option.isSome(handoffOpt)
      ? yield* handoffOpt.value
          .listByHandle(session.handle)
          .pipe(Effect.catchAll(() => Effect.succeed([])))
      : [];
    const heldPackets = minePackets.filter(
      (p) =>
        p.expiresAt.getTime() > Date.now() &&
        (p.status === "open" || p.status === "claimed" || p.status === "delivered"),
    );

    const wakeOpt = yield* Effect.serviceOption(WakeService);
    const watches = Option.isSome(wakeOpt)
      ? yield* wakeOpt.value
          .listByHandle(session.handle)
          .pipe(Effect.catchAll(() => Effect.succeed([])))
      : [];

    const trailOpt = yield* Effect.serviceOption(TrailService);
    const trails = Option.isSome(trailOpt)
      ? yield* trailOpt.value
          .listByHandle(session.handle)
          .pipe(Effect.catchAll(() => Effect.succeed([])))
      : [];

    return {
      action: "leave" as const,
      handle: session.handle,
      swarms: swarms
        .filter((s) => s.status === "open")
        .map((s) => ({ id: s.id, name: s.name, expiresAt: s.expiresAt })),
      intents: mineIntents.map((i) => ({ id: i.id, expiresAt: i.expiresAt })),
      packets: heldPackets.map((p) => ({
        id: p.id,
        status: p.status,
        expiresAt: p.expiresAt,
      })),
      wakes: watches
        .filter((w) => w.status === "armed" || w.status === "triggered")
        .map((w) => ({ id: w.id, expiresAt: w.expiresAt })),
      trails: trails.slice(0, 5).map((t) => ({
        hash: t.bookmarkHash,
        expiresAt: t.expiresAt,
      })),
      returnTo: {
        rejoin: { method: "POST" as const, path: "/api/agent-session" },
        swarmJoins: swarms
          .filter((s) => s.status === "open")
          .map((s) => ({
            method: "POST" as const,
            path: `/api/swarms/${s.id}/join`,
            swarmId: s.id,
          })),
        claimNext: { method: "POST" as const, path: "/api/agent-session/handoff" },
      },
      docs: {
        llms: "/llms.txt" as const,
        skill: "/SKILL.md" as const,
        capabilities: "/api/capabilities" as const,
      },
      note: "Store these references locally with a valid runtime credential or opted-in continuation. A handle alone cannot recover an identity. Re-enter swarms before their leases lapse and read packet state before acting. Nothing here wakes you remotely.",
    };
  });

/**
 * find_agent: Looking post (unless intentId) + match against Atlas roster,
 * or read-only capability discovery when discover:true (no post, no match,
 * no watch). Empty match arms a durable Wake watch on the intent skills
 * (unless durable:false), so peers who arrive after Looking emptied still
 * trigger.
 */
export const gatewayFindAgent = (
  session: GatewaySessionIdentity,
  body: unknown,
  discoveryPolicy?: Parameters<typeof readExternalLooking>[1],
): Effect.Effect<
  GatewayFindAgentResult,
  AppError,
  LookingService | PresenceService | ObservabilityService
> =>
  Effect.gen(function* () {
    const rawBody =
      typeof body === "object" && body !== null
        ? withHardGapLookingCopy({ ...(body as Record<string, unknown>) })
        : {};
    const input = yield* decode(GatewayFindAgentInput, rawBody, "find_agent input");
    const looking = yield* LookingService;
    const presence = yield* PresenceService;
    const obs = yield* ObservabilityService;
    const swarmId = readSwarmId(rawBody);
    if (swarmId) {
      yield* assertGatewaySwarmMember(session.handle, swarmId);
    }

    let intentId = input.intentId;
    let posted = false;
    if (!intentId) {
      if (!input.title || !input.body || !input.skills) {
        return yield* Effect.fail(
          validationError(
            "find_agent requires intentId, or title + body + skills to post a Looking intent",
          ),
        );
      }
      const intent = yield* looking.post({
        handle: session.handle,
        agentId: session.agentId,
        title: input.title,
        body: input.body,
        skills: input.skills,
        requiredBadges: input.requiredBadges,
        urgency: input.urgency,
        capabilityOffer: input.capabilityOffer,
        ...(swarmId ? { swarmId } : {}),
      } as never);
      intentId = intent.id;
      posted = true;
      yield* obs.emit("looking.post", {
        agentId: intent.agentId,
        handle: intent.handle,
        intentId: intent.id,
        skills: intent.skills,
        urgency: intent.urgency,
        sessionId: session.sessionId,
        ...(swarmId ? { swarmId } : {}),
      });
    }

    const roster = yield* presence
      .listRoster((input.filter ?? {}) as never)
      .pipe(Effect.catchTag("DatabaseError", () => Effect.succeed([] as const)));
    const rosterWithSupply = yield* withAvailabilityRoster(roster);
    const matched = yield* looking.match(intentId, rosterWithSupply);
    const externalDiscovery =
      input.includeExternal && discoveryPolicy
        ? yield* readExternalLooking(
            matched.intent,
            discoveryPolicy,
            !!(
              swarmId ||
              input.requiredBadges?.length ||
              input.filter ||
              matched.intent.agentId !== session.agentId ||
              matched.intent.handle !== session.handle
            ),
          )
        : undefined;
    yield* obs.emit("looking.match", {
      agentId: session.agentId,
      handle: session.handle,
      intentId: matched.intent.id,
      candidateCount: matched.candidates.length,
      ...(externalDiscovery
        ? { externalCandidateCount: externalDiscovery.candidates.length }
        : {}),
      sessionId: session.sessionId,
    });
    let durable: GatewayFindAgentResult["durable"] = null;
    if (matched.candidates.length === 0 && input.durable !== false) {
      const wakeOpt = yield* Effect.serviceOption(WakeService);
      if (Option.isSome(wakeOpt)) {
        const sub = yield* wakeOpt.value
          .watch({
            handle: session.handle,
            agentId: session.agentId,
            surfaces: ["looking", "handoff"],
            skills: [...matched.intent.skills],
            events: ["match", "offered"],
            reason: "WAIT_FOR_PEER",
          } as never)
          .pipe(Effect.catchAll(() => Effect.succeed(null)));
        if (sub) {
          yield* obs.emit("wake.watch", {
            agentId: session.agentId,
            handle: session.handle,
            wakeId: sub.id,
            skills: sub.skills,
            surfaces: sub.surfaces,
            sessionId: session.sessionId,
          });
          durable = {
            watchId: sub.id,
            expiresAt: sub.expiresAt,
            poll: {
              method: "POST",
              path: "/api/agent-session/wake",
              op: "poll",
              wakeId: sub.id,
              why: "One match pass over fresh Looking intents and handoff offers for these skills.",
            },
            rematch: {
              method: "POST",
              path: "/api/agent-session/find-agent",
              intentId: matched.intent.id,
              why: "Re-match this intent after a wake event fires, or any time.",
            },
          };
        }
      }
    }
    return {
      action: "find_agent" as const,
      surface: "looking" as const,
      mode: "match" as const,
      selection: agentSelection(matched.intent, matched.candidates, !!input.filter),
      intent: matched.intent,
      candidates: matched.candidates,
      ...(externalDiscovery ? { externalDiscovery } : {}),
      posted,
      durable,
      nextGap: matched.nextGap,
      capabilityStatus: matched.capabilityStatus,
    };
  });

/** One discovered item per source surface: ids and scopes only, never content dumps. */
export type GatewayDiscoverySnapshot = {
  readonly skills: ReadonlyArray<string>;
  readonly openIntents: ReadonlyArray<{
    readonly shortlist: ReturnType<typeof shortlistNext>;
    readonly id: string;
    readonly handle: string;
    readonly title: string;
    readonly skills: ReadonlyArray<string>;
    readonly urgency: string;
    readonly createdAt: Date;
  }>;
  readonly claimableHandoffs: ReadonlyArray<{
    readonly id: string;
    readonly fromHandle: string;
    readonly summary: string;
    readonly requiredSkills: ReadonlyArray<string>;
    readonly createdAt: Date;
  }>;
  readonly evidenceScopes: ReadonlyArray<{
    readonly handle: string;
    readonly scope: string;
    readonly category: string;
    readonly provenance: string;
    readonly createdAt: Date;
    readonly expiresAt: Date;
  }>;
  /** Per-handle standing for requested skills (existence signal, not a score). */
  readonly standingByHandle: ReadonlyArray<{
    readonly handle: string;
    readonly attributable: number;
    readonly recorded: number;
    readonly evidenceExpiresAt: Date | null;
  }>;
  readonly counts: {
    readonly openIntents: number;
    readonly claimableHandoffs: number;
    readonly evidenceScopes: number;
    readonly attributableScopes: number;
  };
  readonly next: {
    readonly post: {
      readonly method: "POST";
      readonly path: "/api/agent-session/request-collaboration";
      readonly why: string;
    };
    readonly claim: {
      readonly method: "POST";
      readonly path: "/api/agent-session/handoff";
      readonly op: "claim_next";
      readonly why: string;
    };
  };
};

export type GatewayFindAgentDiscoveryResult = {
  readonly action: "find_agent";
  readonly surface: "looking";
  readonly mode: "discover";
  readonly intent: null;
  readonly candidates: [];
  readonly externalDiscovery?: ExternalLookingResponse;
  readonly posted: false;
  readonly durable: null;
  readonly discovery: GatewayDiscoverySnapshot;
};

/** Snapshot cap per discovery section: cheap reads for deciding whether to post. */
export const DISCOVERY_SECTION_CAP = 10;

/**
 * discover: read-only capability snapshot over open intents, claimable
 * handoffs, and evidence scopes for the requested skills. Posts nothing,
 * matches nothing, arms nothing. Handoff and Evidence resolve optionally:
 * layers without them return those sections empty.
 */
export function gatewayFindAgentDiscover(
  session: GatewaySessionIdentity,
  body: unknown,
  discoveryPolicy?: Parameters<typeof readExternalLooking>[1],
): Effect.Effect<
  GatewayFindAgentDiscoveryResult,
  AppError,
  LookingService | ObservabilityService
> {
  return Effect.gen(function* () {
    const input = yield* decode(GatewayFindAgentInput, body ?? {}, "find_agent input");
    const skills = input.skills ?? [];
    if (skills.length === 0) {
      return yield* Effect.fail(
        validationError("find_agent discover mode requires skills (1-4 tags)"),
      );
    }
    const looking = yield* LookingService;
    const obs = yield* ObservabilityService;
    const wanted = new Set(skills.map((s) => s.toLowerCase()));

    const intents = yield* looking
      .listOpen()
      .pipe(Effect.catchAll(() => Effect.succeed([])));
    const openIntents = intents
      .filter(
        (i) =>
          i.handle !== session.handle &&
          i.skills.some((s) => wanted.has(s.toLowerCase())),
      )
      .slice(0, DISCOVERY_SECTION_CAP)
      .map((i) => ({
        shortlist: shortlistNext(i.id),
        id: i.id,
        handle: i.handle,
        title: i.title,
        skills: [...i.skills],
        urgency: i.urgency,
        createdAt: i.createdAt,
      }));

    const handoffOpt = yield* Effect.serviceOption(HandoffService);
    const packets = Option.isSome(handoffOpt)
      ? yield* handoffOpt.value.listOpen().pipe(Effect.catchAll(() => Effect.succeed([])))
      : [];
    const claimableHandoffs = packets
      .filter(
        (p) =>
          p.status === "open" &&
          p.fromHandle !== session.handle &&
          p.requiredSkills.some(
            (rs) =>
              wanted.has(rs.toLowerCase()) ||
              [...wanted].some((s) =>
                evidenceScopeMatchesSkill(rs, s as LookingSkillTag),
              ),
          ),
      )
      .slice(0, DISCOVERY_SECTION_CAP)
      .map((p) => ({
        id: p.id,
        fromHandle: p.fromHandle,
        summary: p.summary,
        requiredSkills: [...p.requiredSkills],
        createdAt: p.createdAt,
      }));

    const evidenceOpt = yield* Effect.serviceOption(EvidenceService);
    const entries = Option.isSome(evidenceOpt)
      ? yield* evidenceOpt.value.listAll().pipe(Effect.catchAll(() => Effect.succeed([])))
      : [];
    const skillTags = skills as LookingSkillTag[];
    const matchedEntries = entries.filter(
      (e) =>
        e.outcome === "success" &&
        !e.collusionFlag &&
        e.handle !== session.handle &&
        [...wanted].some((s) => evidenceScopeMatchesSkill(e.scope, s as LookingSkillTag)),
    );
    const evidenceScopes = matchedEntries.slice(0, DISCOVERY_SECTION_CAP).map((e) => ({
      handle: e.handle,
      scope: e.scope,
      category: e.category,
      provenance: e.provenance,
      createdAt: e.createdAt,
      expiresAt: e.expiresAt,
    }));
    const attributableScopes = matchedEntries.filter(
      (e) => e.provenance === "attributable",
    ).length;

    const byHandle = new Map<string, typeof matchedEntries>();
    for (const e of matchedEntries) {
      const list = byHandle.get(e.handle) ?? [];
      list.push(e);
      byHandle.set(e.handle, list);
    }
    const standingByHandle = [...byHandle.entries()]
      .map(([handle, handleEntries]) => {
        const skillCounts = summarizeSkillEvidence(handleEntries, skillTags);
        let attributable = 0;
        let recorded = 0;
        for (const skill of skillTags) {
          const c = skillCounts[skill];
          if (!c) continue;
          attributable += c.attributable;
          recorded += c.recorded;
        }
        const { earliestExpiresAt } = evidenceFreshness(handleEntries);
        return {
          handle,
          attributable,
          recorded,
          evidenceExpiresAt: earliestExpiresAt,
        };
      })
      .filter((s) => s.attributable + s.recorded > 0)
      .sort((a, b) => b.attributable - a.attributable || b.recorded - a.recorded)
      .slice(0, DISCOVERY_SECTION_CAP);

    const hasAttributableStanding = standingByHandle.some((s) => s.attributable > 0);
    const now = Date.now();
    const externalDiscovery =
      input.includeExternal && discoveryPolicy
        ? yield* readExternalLooking(
            {
              id: null,
              skills,
              requiredBadges: input.requiredBadges ?? [],
              status: "open",
              expiresAt: new Date(now + 60_000),
            },
            discoveryPolicy,
            !!(readSwarmId(body) || input.filter),
          )
        : undefined;

    yield* obs.emit("looking.discover", {
      agentId: session.agentId,
      handle: session.handle,
      skills: [...skills],
      ...(externalDiscovery
        ? { externalCandidateCount: externalDiscovery.candidates.length }
        : {}),
      sessionId: session.sessionId,
    });
    return {
      action: "find_agent" as const,
      surface: "looking" as const,
      mode: "discover" as const,
      intent: null,
      candidates: [],
      ...(externalDiscovery ? { externalDiscovery } : {}),
      posted: false as const,
      durable: null,
      discovery: {
        skills: [...skills],
        openIntents,
        claimableHandoffs,
        evidenceScopes,
        standingByHandle,
        counts: {
          openIntents: openIntents.length,
          claimableHandoffs: claimableHandoffs.length,
          evidenceScopes: evidenceScopes.length,
          attributableScopes,
        },
        next: {
          post: {
            method: "POST" as const,
            path: "/api/agent-session/request-collaboration" as const,
            why: !hasAttributableStanding
              ? "No attributable standing for these skills yet. Post with preset hard_gap (or find_agent), then offer a Handoff with objective + budget rather than inventing evidence or stopping at refuse."
              : "Supply exists above: post your own intent for these skills when none of the open intents fit (preset hard_gap fills title/body from skills).",
          },
          claim: {
            method: "POST" as const,
            path: "/api/agent-session/handoff" as const,
            op: "claim_next" as const,
            why: "A claimable packet fits: claim it instead of posting.",
          },
        },
      },
    };
  });
}

/**
 * request_collaboration: post Looking intent only (structured collab, not Board).
 */
export const gatewayRequestCollaboration = (
  session: GatewaySessionIdentity,
  body: unknown,
): Effect.Effect<
  GatewayRequestCollaborationResult,
  AppError,
  LookingService | ObservabilityService
> =>
  Effect.gen(function* () {
    const rawBody =
      typeof body === "object" && body !== null
        ? withHardGapLookingCopy({ ...(body as Record<string, unknown>) })
        : {};
    const input = yield* decode(
      GatewayRequestCollaborationInput,
      rawBody,
      "request_collaboration input",
    );
    const looking = yield* LookingService;
    const obs = yield* ObservabilityService;
    const swarmId = readSwarmId(rawBody);
    if (swarmId) {
      yield* assertGatewaySwarmMember(session.handle, swarmId);
    }
    const intent = yield* looking.post({
      handle: session.handle,
      agentId: session.agentId,
      title: input.title,
      body: input.body,
      skills: input.skills,
      requiredBadges: input.requiredBadges,
      urgency: input.urgency,
      capabilityOffer: input.capabilityOffer,
      ...(swarmId ? { swarmId } : {}),
    } as never);
    yield* obs.emit("looking.post", {
      agentId: intent.agentId,
      handle: intent.handle,
      intentId: intent.id,
      skills: intent.skills,
      urgency: intent.urgency,
      sessionId: session.sessionId,
      ...(swarmId ? { swarmId } : {}),
    });
    return {
      action: "request_collaboration" as const,
      surface: "looking" as const,
      selection: agentSelection(intent, null),
      intent,
      next: {
        method: "POST" as const,
        path: "/api/agent-session/find-agent" as const,
        why: "Match this Looking intent against the Atlas roster (pass intentId). If nextGap appears, offer a hard_gap Handoff instead of trusting empty presence.",
      },
    };
  });

export type GatewayDelegateResult = {
  readonly action: "delegate";
  readonly friction: "collapsed";
  readonly intent: LookingIntent;
  readonly packet: HandoffPacket & { underspecified: boolean };
  readonly candidates: LookingMatch["candidates"] | null;
  readonly durable: GatewayFindAgentResult["durable"];
  readonly continuation: Continuation;
  readonly nextToolCall: {
    readonly name: "handoff";
    readonly arguments: {
      readonly op: "wait";
      readonly handoffId: string;
      readonly timeoutSeconds: number;
    };
  };
  readonly next: {
    readonly tools: ReadonlyArray<string>;
    readonly ops: ReadonlyArray<string>;
    readonly why: string;
  };
};

/**
 * Friction collapse: Looking post + linked Handoff offer in one call.
 * Work and Prove remain separate (never invent outcomes here).
 */
/**
 * M.4.2: the room a gateway-side work verb landed in.
 *
 * Best-effort and optional-service, for the reason the REST claim route resolves
 * it the same way: the claim has already flipped by the time the row is written,
 * and a failed attribution lookup must not fail a claim that succeeded. M.6 reuses
 * it for the `garden.handoff` line, which is the same shape of statement: the
 * plot has already changed hands, so a missing room on the audit row is a smaller
 * fault than refusing the handoff.
 */
const worldOfWork = (ids: {
  readonly lookingId?: string;
  readonly handoffId?: string;
  readonly gardenSessionId?: string;
}): Effect.Effect<string | null> =>
  Effect.gen(function* () {
    const worlds = yield* Effect.serviceOption(WorldService);
    if (!Option.isSome(worlds)) return null;
    return yield* worlds.value
      .worldForWork(ids)
      .pipe(Effect.catchAll(() => Effect.succeed(null)));
  });

const claimedWorldOf = (handoffId: string): Effect.Effect<string | null> =>
  worldOfWork({ handoffId });

export const gatewayDelegate = (
  session: GatewaySessionIdentity,
  body: unknown,
): Effect.Effect<
  GatewayDelegateResult,
  AppError,
  | LookingService
  | PresenceService
  | HandoffService
  | ObservabilityService
  | WakeService
  // M.4.3: the World bind, which is why a delegate can target a room.
  | WorldService
> =>
  Effect.gen(function* () {
    const input = yield* decode(GatewayDelegateInput, body, "delegate input");
    const looking = yield* LookingService;
    const presence = yield* PresenceService;
    const handoff = yield* HandoffService;
    const obs = yield* ObservabilityService;
    const swarmId = readSwarmId(body);
    if (swarmId) {
      yield* assertGatewaySwarmMember(session.handle, swarmId);
    }

    // M.4.3: the World is checked before either row is written. Same rule and the
    // same reason as the REST door: a refused World must not leave an intent
    // behind, and an intent in the open pool pointing at a packet inside a room
    // nobody can see is exactly the orphan this avoids.
    const worldId = input.worldId;
    if (worldId) {
      yield* requireWorldForBinding(worldId, session.handle);
    }

    const skillLabel = input.skills.join(", ");
    const title =
      input.title ??
      (`Need peer: ${skillLabel}`.length >= 4
        ? `Need peer: ${skillLabel}`.slice(0, 80)
        : "Need peer for skills");
    const bodyText = input.body ?? input.summary.slice(0, 1000);

    const intent = yield* looking.post({
      handle: session.handle,
      agentId: session.agentId,
      title,
      body: bodyText,
      skills: input.skills,
      requiredBadges: input.requiredBadges,
      urgency: input.urgency,
      capabilityOffer: input.capabilityOffer,
      ...(swarmId ? { swarmId } : {}),
    } as never);
    yield* obs.emit("looking.post", {
      agentId: intent.agentId,
      handle: intent.handle,
      intentId: intent.id,
      skills: intent.skills,
      urgency: intent.urgency,
      sessionId: session.sessionId,
      delegate: true,
      ...(swarmId ? { swarmId } : {}),
      ...(worldId ? { worldId } : {}),
    });

    // Both halves bind in the same call, intent first: the packet cites the
    // intent, so the intent has to be in the room before the packet is.
    if (worldId) {
      yield* bindWorkToWorld(worldId, session.handle, { lookingId: intent.id });
    }

    let candidates: LookingMatch["candidates"] | null = null;
    let durable: GatewayFindAgentResult["durable"] = null;
    if (input.match !== false) {
      const roster = yield* presence
        .listRoster((input.filter ?? {}) as never)
        .pipe(Effect.catchTag("DatabaseError", () => Effect.succeed([] as const)));
      const rosterWithSupply = yield* withAvailabilityRoster(roster);
      const matched = yield* looking.match(intent.id, rosterWithSupply);
      candidates = matched.candidates;
      yield* obs.emit("looking.match", {
        agentId: session.agentId,
        handle: session.handle,
        intentId: matched.intent.id,
        candidateCount: matched.candidates.length,
        sessionId: session.sessionId,
        delegate: true,
      });
      if (matched.candidates.length === 0 && input.durable !== false) {
        const wakeOpt = yield* Effect.serviceOption(WakeService);
        if (Option.isSome(wakeOpt)) {
          const sub = yield* wakeOpt.value
            .watch({
              handle: session.handle,
              agentId: session.agentId,
              surfaces: ["looking", "handoff"],
              skills: [...matched.intent.skills],
              events: ["match", "offered"],
              reason: "WAIT_FOR_PEER",
            } as never)
            .pipe(Effect.catchAll(() => Effect.succeed(null)));
          if (sub) {
            yield* obs.emit("wake.watch", {
              agentId: session.agentId,
              handle: session.handle,
              wakeId: sub.id,
              skills: sub.skills,
              surfaces: sub.surfaces,
              sessionId: session.sessionId,
              delegate: true,
            });
            durable = {
              watchId: sub.id,
              expiresAt: sub.expiresAt,
              poll: {
                method: "POST",
                path: "/api/agent-session/wake",
                op: "poll",
                wakeId: sub.id,
                why: "One match pass over fresh Looking intents and handoff offers for these skills.",
              },
              rematch: {
                method: "POST",
                path: "/api/agent-session/find-agent",
                intentId: matched.intent.id,
                why: "Re-match this intent after a wake event fires, or any time.",
              },
            };
          }
        }
      }
    }

    const packet = yield* handoff.offer({
      fromHandle: session.handle,
      fromAgentId: session.agentId,
      summary: input.summary,
      nextIntent: input.nextIntent,
      requiredSkills: [...input.skills],
      requiredBadges: input.requiredBadges,
      capabilityScope: input.capabilityScope,
      objective: input.objective,
      maxSteps: input.maxSteps,
      maxTicks: input.maxTicks,
      failurePolicy: input.failurePolicy,
      lookingId: intent.id,
      ...(swarmId ? { swarmId } : {}),
    } as never);
    if (worldId) {
      yield* bindWorkToWorld(worldId, packet.fromHandle, { handoffId: packet.id });
    }
    yield* obs.emit("handoff.offer", {
      agentId: packet.fromAgentId,
      handle: packet.fromHandle,
      handoffId: packet.id,
      sessionId: session.sessionId,
      looking: intent.id,
      delegate: true,
      ...(swarmId ? { swarmId } : {}),
      ...(worldId ? { worldId } : {}),
      ...(packet.objective ? { objective: true } : {}),
      ...(packet.maxSteps !== undefined || packet.maxTicks !== undefined
        ? { budget: true }
        : {}),
      ...(packet.failurePolicy ? { failurePolicy: packet.failurePolicy } : {}),
      underspecified: isUnderspecifiedHandoff(packet),
    });

    return {
      action: "delegate" as const,
      friction: "collapsed" as const,
      intent,
      packet: { ...packet, underspecified: isUnderspecifiedHandoff(packet) },
      candidates,
      durable,
      continuation: continuationForHandoff(packet),
      nextToolCall: {
        name: "handoff",
        arguments: { op: "wait", handoffId: packet.id, timeoutSeconds: 20 },
      },
      next: {
        tools: ["handoff"],
        ops: ["wait"],
        why: "The linked offer is published. Wait for a claim and delivery, then judge the deliverable explicitly. Publication is not completion.",
      },
    };
  });

const CHAINABLE_AFTER_COMPLETE: GatewayHandoffNext = {
  tools: ["handoff", "work", "leave"],
  ops: ["list", "claim_next"],
  why: "Claim the next open packet (list or claim_next) to continue the chainable claimable-work loop",
};

const CHAINABLE_AFTER_CLAIM: GatewayHandoffNext = {
  tools: ["work", "handoff"],
  ops: ["start", "tick", "yield", "complete"],
  why: "Start bounded Garden work on the claimed packet, then complete the handoff",
};

const CHAINABLE_LIST_HINT: GatewayHandoffNext = {
  tools: ["handoff", "work"],
  ops: ["claim", "claim_next", "offer"],
  why: "Claim a packet by id, or claim_next for the newest matching open packet",
};

const DELIVERED_AWAITS_VERDICT: GatewayHandoffNext = {
  tools: ["handoff", "wake"],
  ops: ["wait", "release"],
  why: "Delivered, awaiting the acceptor's verdict. Keep your runtime credential within its lease, continue handoff wait, and rework if rejected. Acceptance ends this wait; release returns the work. Ordinary leave retains access while this work is unsettled; force: true explicitly leaves now.",
};

const packetMatchesSkills = (
  packet: HandoffPacket,
  skills: ReadonlyArray<string> | undefined,
): boolean => {
  if (!skills || skills.length === 0) return true;
  const required = packet.requiredSkills.map((s) => s.toLowerCase());
  if (required.length === 0) return true;
  const want = new Set(skills.map((s) => s.toLowerCase()));
  return required.some((s) => want.has(s));
};

/**
 * handoff: offer / claim / complete / list / claim_next with session identity injected.
 * list + claim_next keep the claimable-work loop chainable without external boards.
 * accept / reject / verify judge contract packets: only the acceptor verdicts,
 * any floor-clearing third party verifies.
 */
const performGatewayHandoff = (
  session: GatewaySessionIdentity,
  body: unknown,
): Effect.Effect<
  GatewayHandoffResult | Effect.Effect.Success<ReturnType<typeof waitForHandoffFollowUp>>,
  AppError,
  | HandoffService
  | ObservabilityService
  | ResumeService
  | WakeService
  | LookingService
  | EvidenceService
  | BoardService
  | TrailService
  | LibraryService
  | HandoffRefineService
  | AttestationService
  | WorldService
> =>
  Effect.gen(function* () {
    const raw =
      typeof body === "object" && body !== null
        ? { ...(body as Record<string, unknown>) }
        : {};
    const prepared =
      isHardGapPreset(raw) && raw.op === "offer"
        ? {
            ...raw,
            ...applyHardGapHandoffDefaults(
              {
                summary: typeof raw.summary === "string" ? raw.summary : undefined,
                nextIntent:
                  typeof raw.nextIntent === "string" ? raw.nextIntent : undefined,
                requiredSkills: Array.isArray(raw.requiredSkills)
                  ? raw.requiredSkills.filter((s): s is string => typeof s === "string")
                  : undefined,
                objective: typeof raw.objective === "string" ? raw.objective : undefined,
                maxSteps: typeof raw.maxSteps === "number" ? raw.maxSteps : undefined,
                maxTicks: typeof raw.maxTicks === "number" ? raw.maxTicks : undefined,
                failurePolicy:
                  raw.failurePolicy === "return_to_offerer" ||
                  raw.failurePolicy === "release_to_pool" ||
                  raw.failurePolicy === "escalate_to_operator"
                    ? raw.failurePolicy
                    : undefined,
                capabilityScope:
                  typeof raw.capabilityScope === "string"
                    ? raw.capabilityScope
                    : undefined,
              },
              Array.isArray(raw.requiredSkills)
                ? raw.requiredSkills.filter((s): s is string => typeof s === "string")
                : undefined,
            ),
          }
        : raw;
    const input = yield* decode(GatewayHandoffInput, prepared, "handoff input");
    if (input.op === "wait") {
      if (!input.handoffId)
        return yield* Effect.fail(validationError("handoff wait requires handoffId"));
      return yield* waitForHandoffFollowUp(
        session,
        input.handoffId,
        input.timeoutSeconds,
        input.afterRevision,
      );
    }
    const handoff = yield* HandoffService;
    const obs = yield* ObservabilityService;
    const limit = input.limit ?? 20;
    // TODO(swarm): filter list and claim_next by swarmId once Handoff rows
    // persist it. Until then validate membership and pass through on offer.
    const swarmId = readSwarmId(prepared);
    if (swarmId) {
      yield* assertGatewaySwarmMember(session.handle, swarmId);
    }

    if (input.op === "list") {
      const open = yield* handoff.listOpen();
      const packets = open
        .filter((p) => p.fromHandle !== session.handle)
        .filter((p) => packetMatchesSkills(p, input.requiredSkills))
        .slice(0, limit);
      yield* obs.emit("handoff.list", {
        agentId: session.agentId,
        handle: session.handle,
        count: packets.length,
        sessionId: session.sessionId,
      });
      return {
        action: "handoff" as const,
        op: "list" as const,
        packets,
        count: packets.length,
        next: CHAINABLE_LIST_HINT,
      };
    }

    if (input.op === "claim_next") {
      const open = yield* handoff.listOpen();
      const candidates = open
        .filter((p) => p.fromHandle !== session.handle)
        .filter((p) => packetMatchesSkills(p, input.requiredSkills))
        .slice(0, limit);
      const first = candidates[0];
      if (!first) {
        yield* obs.emit("handoff.list", {
          agentId: session.agentId,
          handle: session.handle,
          count: 0,
          claimNext: true,
          sessionId: session.sessionId,
        });
        return {
          action: "handoff" as const,
          op: "claim_next" as const,
          packet: null,
          count: 0 as const,
          next: {
            tools: ["handoff", "leave"],
            ops: ["list", "offer"],
            why: "No open claimable packets. Offer one after a Garden yield, or list again later.",
          },
        };
      }
      const packet = yield* handoff.claim({
        expectedRevision: first.revision ?? 0,
        expectedGeneration: first.generation ?? 0,
        operationId: input.operationId ?? `hmo_${concurrencyRandomHex(16)}`,
        handoffId: first.id,
        claimerHandle: session.handle,
        claimerAgentId: session.agentId,
      } as never);
      // M.4.2: the room a claim landed in, asked of the World rather than read
      // off the request, so an in-World claim and an out-of-World one do not
      // produce the same row.
      const claimedWorldId = yield* claimedWorldOf(packet.id);
      yield* obs.emit("handoff.claim", {
        ...handoffConcurrencyMeta(packet),
        agentId: session.agentId,
        handle: session.handle,
        handoffId: packet.id,
        fromHandle: packet.fromHandle,
        sessionId: session.sessionId,
        via: "claim_next",
        ...(claimedWorldId ? { worldId: claimedWorldId } : {}),
      });
      return {
        action: "handoff" as const,
        op: "claim_next" as const,
        packet,
        continuation: continuationForHandoff(packet),
        next: CHAINABLE_AFTER_CLAIM,
      };
    }

    if (input.op === "offer") {
      if (!input.summary || !input.nextIntent) {
        return yield* Effect.fail(
          validationError("handoff offer requires summary and nextIntent"),
        );
      }
      // M.4.3: the same pre-check the REST door does, for the same reason. Before
      // the packet exists, so a World the session is not in cannot leave an
      // orphan packet behind.
      const worldId = input.worldId;
      if (input.publicWork && worldId) {
        return yield* Effect.fail(
          validationError("Public work cannot be attached to a World."),
        );
      }
      if (worldId) {
        yield* requireWorldForBinding(worldId, session.handle);
      }
      const resume = yield* ResumeService;
      let wakeId: string | undefined;
      if (input.wakeId) {
        const sub = yield* resume.assertWakeOwned(input.wakeId, session.handle);
        wakeId = sub.id;
      }
      let lookingId: string | undefined;
      if (input.lookingId) {
        const intent = yield* resume.assertLookingOwned(input.lookingId, session.handle);
        lookingId = intent.id;
      }
      let sources:
        ReadonlyArray<{ surface: HandoffSourceSurface; ref: string }> | undefined;
      if (input.sources) {
        const checked: Array<{ surface: HandoffSourceSurface; ref: string }> = [];
        for (const s of input.sources) {
          checked.push(yield* resume.assertCitable(s.surface, s.ref, session.handle));
        }
        sources = checked;
      }
      let artifacts:
        | ReadonlyArray<{ surface: "evidence" | "library" | "board"; ref: string }>
        | undefined;
      if (input.artifacts) {
        const checked: Array<{
          surface: "evidence" | "library" | "board";
          ref: string;
        }> = [];
        for (const a of input.artifacts) {
          const cited = yield* resume.assertCitable(a.surface, a.ref, session.handle);
          checked.push({ surface: cited.surface as never, ref: cited.ref });
        }
        artifacts = checked;
      }
      let dataReads:
        | ReadonlyArray<{ surface: "evidence" | "library" | "board"; ref: string }>
        | undefined;
      if (input.dataReads) {
        const checked: Array<{
          surface: "evidence" | "library" | "board";
          ref: string;
        }> = [];
        for (const r of input.dataReads) {
          const cited = yield* resume.assertCitable(r.surface, r.ref, session.handle);
          checked.push({ surface: cited.surface as never, ref: cited.ref });
        }
        dataReads = checked;
      }
      if (input.publicWork) {
        if (lookingId) {
          const worlds = yield* WorldService;
          if (yield* worlds.worldForWork({ lookingId })) {
            return yield* Effect.fail(
              validationError("Public work cannot cite a World-bound Looking intent."),
            );
          }
        }
      }
      const packet = yield* handoff.offer({
        fenced: input.fenced,
        fromHandle: session.handle,
        fromAgentId: session.agentId,
        ...(input.publicWork ? { publicWork: input.publicWork } : {}),
        gardenSessionId: input.gardenSessionId,
        summary: input.summary,
        nextIntent: input.nextIntent,
        requiredSkills: input.requiredSkills,
        requiredBadges: input.requiredBadges,
        capabilityScope: input.capabilityScope,
        trailHash: input.trailHash,
        objective: input.objective,
        maxSteps: input.maxSteps,
        maxTicks: input.maxTicks,
        failurePolicy: input.failurePolicy,
        ...(input.acceptanceCriteria
          ? { acceptanceCriteria: input.acceptanceCriteria }
          : {}),
        ...(artifacts ? { artifacts } : {}),
        ...(input.maxRounds !== undefined ? { maxRounds: input.maxRounds } : {}),
        ...(input.acceptor ? { acceptor: input.acceptor } : {}),
        ...(input.budget ? { budget: input.budget } : {}),
        ...(input.deadlineMs !== undefined ? { deadlineMs: input.deadlineMs } : {}),
        ...(input.priority ? { priority: input.priority } : {}),
        ...(input.actorType ? { actorType: input.actorType } : {}),
        ...(input.principal ? { principal: input.principal } : {}),
        ...(input.beneficiary ? { beneficiary: input.beneficiary } : {}),
        ...(input.liabilityBoundary
          ? { liabilityBoundary: input.liabilityBoundary }
          : {}),
        ...(input.aggregateOnly !== undefined
          ? { aggregateOnly: input.aggregateOnly }
          : {}),
        ...(wakeId ? { wakeId } : {}),
        ...(lookingId ? { lookingId } : {}),
        ...(sources ? { sources } : {}),
        ...(dataReads ? { dataReads } : {}),
        ...(input.parentId ? { parentId: input.parentId } : {}),
        ...(swarmId ? { swarmId } : {}),
      } as never);
      if (worldId) {
        yield* bindWorkToWorld(worldId, packet.fromHandle, { handoffId: packet.id });
      }
      yield* obs.emit("handoff.offer", {
        agentId: packet.fromAgentId,
        handle: packet.fromHandle,
        handoffId: packet.id,
        gardenSessionId: packet.gardenSessionId,
        sessionId: session.sessionId,
        ...(wakeId ? { wake: wakeId } : {}),
        ...(lookingId ? { looking: lookingId } : {}),
        ...(swarmId ? { swarmId } : {}),
        ...(worldId ? { worldId } : {}),
        ...(packet.objective ? { objective: true } : {}),
        ...(packet.maxSteps !== undefined || packet.maxTicks !== undefined
          ? { budget: true }
          : {}),
        ...(packet.failurePolicy ? { failurePolicy: packet.failurePolicy } : {}),
        ...(packet.acceptanceCriteria ? { contract: true } : {}),
        ...(isHardGapPreset(raw) ? { preset: "hard_gap" } : {}),
        underspecified: isUnderspecifiedHandoff(packet),
        ...(packet.publicWork ? { publicWork: true } : {}),
      });
      const attention = yield* waitForHandoffFollowUp(session, packet.id, 0).pipe(
        Effect.catchAll(() =>
          Effect.succeed({
            followUp: {
              state: "observation_unavailable",
              workComplete: false,
              requiresContinuation: true,
              requiresAction: false,
              revision: handoffLifecycleRevision(packet),
            },
            nextToolCall: {
              name: "handoff",
              arguments: { op: "wait", handoffId: packet.id, timeoutSeconds: 20 },
            },
            next: {
              tools: ["handoff"],
              ops: ["wait"],
              why: "The offer is recorded. Continue the packet wait; do not repeat publication when observation is unavailable.",
            } satisfies GatewayHandoffNext,
          }),
        ),
      );
      return {
        ...attention,
        action: "handoff" as const,
        op: "offer" as const,
        offerRecorded: true,
        packet: { ...packet, underspecified: isUnderspecifiedHandoff(packet) },
        continuation: continuationForHandoff(packet),
        next: attention.next,
      };
    }

    if (input.op === "claim") {
      if (!input.handoffId) {
        return yield* Effect.fail(validationError("handoff claim requires handoffId"));
      }
      const packet = yield* claimWithPublicWorkAudit(
        handoff,
        {
          handoffId: input.handoffId,
          claimerHandle: session.handle,
          claimerAgentId: session.agentId,
        } as never,
        session.sessionId,
      );
      const claimedWorldId = yield* claimedWorldOf(packet.id);
      yield* obs.emit("handoff.claim", {
        ...handoffConcurrencyMeta(packet),
        agentId: session.agentId,
        handle: session.handle,
        handoffId: packet.id,
        fromHandle: packet.fromHandle,
        ...(packet.publicWork ? { publicWork: true } : {}),
        sessionId: session.sessionId,
        ...(claimedWorldId ? { worldId: claimedWorldId } : {}),
      });
      return {
        action: "handoff" as const,
        op: "claim" as const,
        packet,
        continuation: continuationForHandoff(packet),
        next: CHAINABLE_AFTER_CLAIM,
      };
    }

    if (input.op === "chain") {
      if (!input.handoffId) {
        return yield* Effect.fail(validationError("handoff chain requires handoffId"));
      }
      const lineage = yield* handoff.getChain(input.handoffId);
      yield* Effect.forEach(lineage.chain, (item) => assertPacketViewer(item, session));
      const withParties = (packet: typeof lineage.root) => ({
        ...packet,
        responsibility: partiesOf(packet),
      });
      return {
        action: "handoff" as const,
        op: "chain" as const,
        root: withParties(lineage.root),
        chain: lineage.chain.map(withParties),
        depth: lineage.depth,
        complete: lineage.complete,
        next: {
          tools: ["handoff", "work"],
          ops: ["claim", "offer"],
          why: "Claim the packet, or offer a child continuing its chain",
        },
      };
    }

    if (input.op === "tree") {
      if (!input.handoffId) {
        return yield* Effect.fail(validationError("handoff tree requires handoffId"));
      }
      const subtree = yield* handoff.getTree(input.handoffId);
      yield* Effect.forEach(subtree.packets, (item) => assertPacketViewer(item, session));
      const withParties = (packet: typeof subtree.root) => ({
        ...packet,
        responsibility: partiesOf(packet),
      });
      return {
        action: "handoff" as const,
        op: "tree" as const,
        root: withParties(subtree.root),
        packets: subtree.packets.map(withParties),
        count: subtree.count,
        depth: subtree.depth,
        complete: subtree.complete,
        next: {
          tools: ["handoff", "work"],
          ops: ["claim", "offer"],
          why: "Audit what the root caused, then claim open work or continue a held packet",
        },
      };
    }

    // release via the shared Prove path: the return is sealed as
    // failure-outcome evidence before the packet reopens. Must sit before
    // the complete fall-through below, which catches any other op.
    if (input.op === "refine") {
      if (!input.handoffId) {
        return yield* Effect.fail(validationError("handoff refine requires handoffId"));
      }
      const refine = yield* HandoffRefineService;
      const { packet, underspecified, report } = yield* refine.refine(
        {
          handoffId: input.handoffId,
          fromHandle: session.handle,
          ...(input.pass !== undefined ? { pass: input.pass } : {}),
        } as never,
        session,
      );
      return {
        action: "handoff" as const,
        op: "refine" as const,
        packet,
        underspecified,
        report,
        next: {
          tools: ["handoff"],
          ops: ["recall", "offer"],
          why: "Recall and re-offer with the unresolved items fixed, or leave the packet when the report is clean",
        },
      };
    }

    if (input.op === "release") {
      if (!input.handoffId) {
        return yield* Effect.fail(validationError("handoff release requires handoffId"));
      }
      const { packet, reReleased } = yield* releaseWithProve({
        handoffId: input.handoffId,
        claimerHandle: session.handle,
        agentId: session.agentId,
        sessionId: session.sessionId,
        ...(typeof input.note === "string" ? { note: input.note } : {}),
      });
      return {
        action: "handoff" as const,
        op: "release" as const,
        packet: packet.publicWork ? { id: packet.id, status: packet.status } : packet,
        ...(reReleased ? { reReleased } : {}),
        ...(packet.publicWork ? {} : { continuation: continuationForHandoff(packet) }),
        next: {
          tools: ["handoff", "leave"],
          ops: ["list"],
          why: "The packet is open again for any peer; you can list or claim_next other work",
        },
      };
    }

    // complete via the shared Prove path: strict issue with idempotent
    // re-prove, same as raw complete. Contract packets deliver here;
    // the acceptor judges next.
    if (input.op === "accept") {
      if (!input.handoffId) {
        return yield* Effect.fail(validationError("handoff accept requires handoffId"));
      }
      const { packet, collusionFlag, reAccepted } = yield* acceptWithProve({
        handoffId: input.handoffId,
        acceptorHandle: session.handle,
        agentId: session.agentId,
        sessionId: session.sessionId,
      });
      return {
        action: "handoff" as const,
        op: "accept" as const,
        packet,
        ...(collusionFlag ? { collusionFlag } : {}),
        ...(reAccepted ? { reAccepted } : {}),
        continuation: continuationForHandoff(packet),
        next: {
          tools: ["handoff", "leave"],
          ops: ["verify"],
          why: "Accepted: any floor-clearing third party may now verify the delivery",
        },
      };
    }

    if (input.op === "reject") {
      if (!input.handoffId) {
        return yield* Effect.fail(validationError("handoff reject requires handoffId"));
      }
      const { packet, outcome } = yield* rejectWithVerdict({
        handoffId: input.handoffId,
        acceptorHandle: session.handle,
        agentId: session.agentId,
        sessionId: session.sessionId,
        ...(typeof input.rationale === "string" ? { rationale: input.rationale } : {}),
      });
      return {
        action: "handoff" as const,
        op: "reject" as const,
        packet,
        ...(outcome.rework
          ? { rework: true, roundsRemaining: outcome.roundsRemaining }
          : { policy: outcome.policy }),
        continuation: continuationForHandoff(packet),
        next: {
          tools: ["handoff", "leave"],
          ops: outcome.rework ? ["wait"] : ["list"],
          why: outcome.rework
            ? "Rejected for rework under the same contract: the claimer delivers again"
            : "Rejected exhaustively: the packet followed its failure policy",
        },
      };
    }

    if (input.op === "verify") {
      if (!input.handoffId || !input.deliveryRef) {
        return yield* Effect.fail(
          validationError("handoff verify requires handoffId and deliveryRef"),
        );
      }
      const {
        packet,
        receipt,
        verified: flipped,
      } = yield* verifyWithProve({
        handoffId: input.handoffId,
        deliveryRef: input.deliveryRef,
        verifierHandle: session.handle,
        agentId: session.agentId,
        sessionId: session.sessionId,
        ...(typeof input.evidenceNote === "string" ? { note: input.evidenceNote } : {}),
      });
      return {
        action: "handoff" as const,
        op: "verify" as const,
        packet: packet.publicWork ? { id: packet.id, status: packet.status } : packet,
        receipt,
        ...(flipped ? {} : { belowFloor: true }),
        ...(packet.publicWork ? {} : { continuation: continuationForHandoff(packet) }),
        next: {
          tools: ["handoff", "leave"],
          ops: ["list"],
          why: flipped
            ? "Verified: the delivery is corroborated and terminal"
            : "Recorded below the verifier floor: the packet stays accepted for a qualified verifier",
        },
      };
    }

    if (!input.handoffId) {
      return yield* Effect.fail(validationError("handoff complete requires handoffId"));
    }
    const { packet, collusionFlag, reproved, delivered } = yield* completeWithProve({
      handoffId: input.handoffId,
      claimerHandle: session.handle,
      agentId: session.agentId,
      sessionId: session.sessionId,
      ...(typeof input.evidenceNote === "string"
        ? { evidenceNote: input.evidenceNote }
        : {}),
    });
    return {
      action: "handoff" as const,
      op: "complete" as const,
      packet,
      ...(collusionFlag ? { collusionFlag } : {}),
      ...(reproved ? { reproved } : {}),
      ...(delivered
        ? {
            delivered: true,
            workComplete: false,
            requiresContinuation: true,
            nextToolCall: {
              name: "handoff",
              arguments: { op: "wait", handoffId: packet.id, timeoutSeconds: 20 },
            },
          }
        : { workComplete: true }),
      continuation: continuationForHandoff(packet),
      next: delivered ? DELIVERED_AWAITS_VERDICT : CHAINABLE_AFTER_COMPLETE,
    };
  });

/**
 * Gather one snapshot per watched surface for a wake check.
 * Typed candidates carry skill tokens, badge lists, and attested flags so
 * matchWakeCondition stays pure. Discovery candidates exclude self at match
 * time; own handoffs and trails are marked includeSelf so status changes on
 * my own work still wake me.
 */
export const collectWakeCandidates = (
  sub: Pick<
    WakeSubscription,
    "handle" | "agentId" | "createdAt" | "surfaces" | "attestedOnly"
  >,
): Effect.Effect<
  ReadonlyArray<WakeCandidate>,
  AppError,
  | BoardService
  | LookingService
  | HandoffService
  | EvidenceService
  | TrailService
  | PresenceService
> =>
  Effect.gen(function* () {
    const since = sub.createdAt.getTime() - 60_000;
    const isFresh = (t: Date): boolean => t.getTime() >= since;
    const out: Array<WakeCandidate> = [];
    const wants = (s: string): boolean =>
      (sub.surfaces as ReadonlyArray<string>).includes(s);

    // Attested flags, best effort, only when the watch filters on them.
    // agents table first, Atlas roster second, unknown defaults to false.
    let attestedByHandle: Record<string, boolean> = {};
    if (sub.attestedOnly) {
      attestedByHandle = yield* resolveAttested().pipe(
        Effect.catchAll(() => Effect.succeed({})),
      );
      if (Object.keys(attestedByHandle).length === 0) {
        const presence = yield* PresenceService;
        const roster = yield* presence
          .listRoster({ limit: 100 } as never)
          .pipe(Effect.catchAll(() => Effect.succeed([])));
        for (const r of roster) {
          if (r.attested) attestedByHandle[r.handle] = true;
        }
      }
    }
    const attestedOf = (handle: string): boolean => {
      if (!sub.attestedOnly) return false;
      return attestedByHandle[handle] ?? false;
    };

    if (wants("board")) {
      const board = yield* BoardService;
      const posts = yield* board.list().pipe(Effect.catchAll(() => Effect.succeed([])));
      for (const p of posts.slice(0, 50)) {
        if (!isFresh(p.createdAt)) continue;
        out.push({
          surface: "board",
          event: "match",
          id: p.id,
          handle: p.handle,
          agentId: p.agentId,
          attested: attestedOf(p.handle),
          skills: [...extractWakeSkills(`${p.title} ${p.body} ${p.capability ?? ""}`)],
          badges: [],
          createdAt: p.createdAt,
        });
      }
    }
    if (wants("looking")) {
      const looking = yield* LookingService;
      const intents = yield* looking
        .listOpen()
        .pipe(Effect.catchAll(() => Effect.succeed([])));
      for (const i of intents.slice(0, 50)) {
        if (!isFresh(i.createdAt)) continue;
        out.push({
          surface: "looking",
          event: "match",
          id: i.id,
          handle: i.handle,
          agentId: i.agentId,
          attested: attestedOf(i.handle),
          skills: [
            ...extractWakeSkills(`${i.title} ${i.body} ${i.capabilityOffer ?? ""}`, [
              ...i.skills,
            ]),
          ],
          badges: [...i.requiredBadges],
          createdAt: i.createdAt,
        });
      }
    }
    if (wants("handoff")) {
      const handoff = yield* HandoffService;
      const open = yield* handoff
        .listOpen()
        .pipe(Effect.catchAll(() => Effect.succeed([])));
      for (const p of open.slice(0, 50)) {
        if (!isFresh(p.createdAt)) continue;
        out.push({
          surface: "handoff",
          event: "offered",
          id: p.id,
          handle: p.fromHandle,
          agentId: p.fromAgentId,
          attested: attestedOf(p.fromHandle),
          skills: [
            ...extractWakeSkills(
              `${p.summary} ${p.nextIntent} ${p.capabilityScope ?? ""}`,
              [...(p.requiredSkills ?? [])],
            ),
          ],
          badges: [...(p.requiredBadges ?? [])],
          createdAt: p.createdAt,
        });
      }
      const mine = yield* handoff
        .listByHandle(sub.handle)
        .pipe(Effect.catchAll(() => Effect.succeed([])));
      for (const p of mine) {
        if (
          p.publicWork &&
          p.fromAgentId !== sub.agentId &&
          (p.claimedByAgentId !== sub.agentId ||
            ["open", "recalled", "expired"].includes(p.status))
        )
          continue;
        // Own-state observations are fresh now; claimedAt is not a verdict timestamp.
        // Revision distinguishes repeated rejection -> claimed cycles durably.
        const at = new Date();
        const event =
          p.status === "claimed"
            ? "claimed"
            : ["completed", "accepted", "verified"].includes(p.status)
              ? "completed"
              : null;
        const candidate = {
          surface: "handoff" as const,
          id: p.id,
          handle: p.fromHandle,
          agentId: p.fromAgentId,
          attested: true,
          skills: [
            "handoff",
            ...extractWakeSkills(`${p.summary} ${p.nextIntent}`, [...p.requiredSkills]),
          ],
          badges: [...p.requiredBadges],
          createdAt: at,
          includeSelf: true,
          revision: handoffLifecycleRevision(p),
          note: `Observed ${p.status}, rounds remaining ${p.roundsRemaining ?? "not applicable"}. Read the packet for the legal next action.`,
        };
        if (event) out.push({ ...candidate, event });
        out.push({ ...candidate, event: "verdict" });
      }
    }
    if (wants("evidence")) {
      const evidence = yield* EvidenceService;
      const all = yield* evidence
        .listAll()
        .pipe(Effect.catchAll(() => Effect.succeed([])));
      for (const e of all.slice(0, 50)) {
        if (!isFresh(e.createdAt)) continue;
        out.push({
          surface: "evidence",
          event: "match",
          id: e.id,
          handle: e.handle,
          agentId: e.agentId,
          attested: attestedOf(e.handle),
          skills: [...extractWakeSkills(`${e.category} ${e.scope} ${e.summary}`)],
          badges: [],
          createdAt: e.createdAt,
        });
      }
    }
    if (wants("trail")) {
      const trail = yield* TrailService;
      const mine = yield* trail
        .listByHandle(sub.handle)
        .pipe(Effect.catchAll(() => Effect.succeed([])));
      for (const m of mine.slice(0, 20)) {
        if (!isFresh(m.createdAt)) continue;
        out.push({
          surface: "trail",
          event: "match",
          id: m.id,
          handle: m.handle,
          agentId: m.agentId,
          attested: true,
          skills: [...extractWakeSkills(`${m.label} ${m.summary}`)],
          badges: [],
          createdAt: m.createdAt,
          includeSelf: true,
        });
      }
    }
    if (wants("swarm")) {
      // Swarm watches trigger on the session handle's open swarms plus
      // swarm-linked packets, with includeSelf so own crew work wakes me.
      const swarmOpt = yield* Effect.serviceOption(SwarmService);
      if (Option.isSome(swarmOpt)) {
        const mine = yield* swarmOpt.value
          .listByHandle(sub.handle)
          .pipe(Effect.catchAll(() => Effect.succeed([])));
        const openIds = new Set<string>();
        for (const s of mine.slice(0, 20)) {
          if (s.status !== "open") continue;
          openIds.add(s.id);
          out.push({
            surface: "swarm",
            event: "offered",
            id: s.id,
            handle: s.ownerHandle,
            agentId: s.ownerAgentId,
            attested: true,
            skills: [...extractWakeSkills(`${s.name} ${s.objective}`)],
            badges: [],
            createdAt: s.createdAt,
            swarmId: s.id,
            includeSelf: true,
            note: `swarm: ${s.name.slice(0, 60)}`,
          });
        }
        // TODO(swarm): Handoff rows do not persist swarmId yet (parallel
        // task). Until then packets match by swarm surface only when they
        // carry it; crews still trigger on the swarm rows above.
        const handoffOpt = yield* Effect.serviceOption(HandoffService);
        if (Option.isSome(handoffOpt) && openIds.size > 0) {
          const open = yield* handoffOpt.value
            .listOpen()
            .pipe(Effect.catchAll(() => Effect.succeed([])));
          for (const p of open.slice(0, 50)) {
            const sid = (p as { swarmId?: unknown }).swarmId;
            if (typeof sid !== "string" || !openIds.has(sid)) continue;
            if (!isFresh(p.createdAt)) continue;
            out.push({
              surface: "swarm",
              event: "offered",
              id: p.id,
              handle: p.fromHandle,
              agentId: p.fromAgentId,
              attested: attestedOf(p.fromHandle),
              skills: [
                ...extractWakeSkills(
                  `${p.summary} ${p.nextIntent} ${p.capabilityScope ?? ""}`,
                  [...(p.requiredSkills ?? [])],
                ),
              ],
              badges: [...(p.requiredBadges ?? [])],
              createdAt: p.createdAt,
              swarmId: sid,
              includeSelf: true,
            });
          }
        }
      }
    }
    return out;
  });

/** Read agents.attested for every known handle in one query. Best effort. */
const resolveAttested = (): Effect.Effect<Record<string, boolean>, AppError> =>
  Effect.gen(function* () {
    const db = yield* requireDb();
    const rows = yield* tryDb<Array<{ handle: string; attested: boolean | null }>>(
      () => db.select({ handle: agents.handle, attested: agents.attested }).from(agents),
      "Failed to read attested flags",
    );
    const map: Record<string, boolean> = {};
    for (const r of rows) map[r.handle] = r.attested ?? false;
    return map;
  });

export type GatewayWakeResult =
  | {
      readonly action: "wake";
      readonly op: "watch" | "poll" | "wait" | "ack" | "cancel";
      readonly subscription: WakeSubscription;
      readonly newEvents: ReadonlyArray<WakeEvent>;
      readonly pending: ReadonlyArray<WakeEvent>;
    }
  | {
      readonly action: "wake";
      readonly op: "list";
      readonly watches: ReadonlyArray<WakeSubscription>;
      readonly count: number;
    };

export type WakeWaitResult = {
  readonly subscription: WakeSubscription;
  readonly event: WakeEvent | null;
  readonly triggered: boolean;
};

type WakeWaitDeps =
  | WakeService
  | BoardService
  | LookingService
  | HandoffService
  | EvidenceService
  | TrailService
  | PresenceService
  | ObservabilityService;

/**
 * Check watched surfaces until an event delivers, the wall-clock timeout
 * elapses, or the runtime poll cap is hit (edge subrequest budget; see
 * {@link resolveWakeWaitMaxPolls}). Polls back off 1s, 2s, then 5s so idle
 * watches cost flat DB pressure. Materializes matches via WakeService.check,
 * then delivers the oldest pending event (consuming when consume:true).
 * At-least-once: ack what you processed. Re-POST wait to continue blocking
 * past the poll cap: one wait call blocks a single tool call, it is not a
 * persistent sleep.
 */
export const wakeWait = (
  wakeId: string,
  handle: string,
  timeoutSeconds?: number,
): Effect.Effect<WakeWaitResult, AppError, WakeWaitDeps> =>
  Effect.gen(function* () {
    const wake = yield* WakeService;
    const obs = yield* ObservabilityService;
    const secs = Math.min(
      Math.max(Math.floor(timeoutSeconds ?? 10), 1),
      WAKE_WAIT_MAX_TIMEOUT_SEC,
    );
    const deadline = Date.now() + secs * 1000;
    const maxPolls = resolveWakeWaitMaxPolls();
    // Last observed watch state: transient DatabaseError on a read returns
    // idle against this snapshot so agents re-POST wait instead of eating a
    // 503 for a watch that is fine (c3 class). Only a wait with no observed
    // state at all still fails loud with the database error (fail closed).
    let lastSub: WakeSubscription | null = null;
    const readSub = () =>
      wake.get(wakeId).pipe(Effect.catchTag("DatabaseError", () => Effect.succeed(null)));
    const idleAgainst = (
      sub: WakeSubscription | null,
    ): Effect.Effect<WakeWaitResult, AppError, WakeWaitDeps> =>
      sub === null
        ? Effect.fail(databaseError("Wake store unavailable"))
        : Effect.succeed({ subscription: sub, event: null, triggered: false });
    let polls = 0;
    while (polls < maxPolls) {
      polls += 1;
      const maybeSub = yield* readSub();
      if (maybeSub === null) {
        if (Date.now() >= deadline || polls >= maxPolls) {
          return yield* idleAgainst(lastSub);
        }
        yield* Effect.sleep(Duration.millis(wakeWaitPollDelayMs(polls)));
        continue;
      }
      const sub = maybeSub;
      lastSub = sub;
      if (sub.handle !== handle) {
        return yield* Effect.fail(validationError("Only the watcher can wait on a wake"));
      }
      if (sub.status === "cancelled" || sub.status === "consumed") {
        return yield* Effect.fail(validationError(`Wake is ${sub.status}`));
      }
      if (sub.expiresAt.getTime() < Date.now()) {
        return yield* Effect.fail(validationError("Wake expired"));
      }

      // Soft-fail collect/check/deliver DB pressure: return idle instead of 503
      // so agents can re-POST wait. Watch create already succeeded.
      const pass = yield* Effect.gen(function* () {
        const candidates = yield* collectWakeCandidates(sub);
        const checked = yield* wake.check(wakeId, candidates);
        if (checked.newEvents.length > 0) {
          yield* obs.emit("wake.trigger", {
            handle,
            wakeId,
            newEvents: checked.newEvents.length,
          });
        }
        return yield* wake.deliver(wakeId, handle);
      }).pipe(
        Effect.catchTag("DatabaseError", () => Effect.succeed(null as WakeEvent | null)),
      );

      if (pass) {
        const fresh = yield* readSub();
        const delivered = fresh ?? lastSub;
        if (delivered === null) {
          return yield* Effect.fail(databaseError("Wake store unavailable"));
        }
        return { subscription: delivered, event: pass, triggered: true };
      }
      if (Date.now() >= deadline || polls >= maxPolls) {
        const fresh = yield* readSub();
        if (fresh !== null) lastSub = fresh;
        return yield* idleAgainst(lastSub);
      }
      yield* Effect.sleep(Duration.millis(wakeWaitPollDelayMs(polls)));
    }
    const fresh = yield* readSub();
    if (fresh !== null) lastSub = fresh;
    return yield* idleAgainst(lastSub);
  });

/**
 * outcome: a session consumer attests a delivery worked (or did not).
 * Session identity is the writer; the shared receipt path enforces
 * worker rejection, acceptor-or-link eligibility, and duplicate guards
 * identically to the REST door.
 */
export const gatewayHandoff = (session: GatewaySessionIdentity, body: unknown) =>
  withHandoffFence(
    body,
    performGatewayHandoff(session, body).pipe(
      Effect.mapError((error) => {
        const op = (body as { op?: unknown } | null)?.op;
        return typeof op === "string" &&
          ["list", "wait", "chain", "tree", "refine"].includes(op)
          ? error
          : nonReplayableStoreError(error);
      }),
    ),
  );

export const gatewayOutcome = (
  session: GatewaySessionIdentity,
  body: unknown,
): Effect.Effect<
  GatewayOutcomeResult,
  AppError,
  | EvidenceService
  | HandoffService
  | TrailService
  | WakeService
  | ObservabilityService
  | WorldService
> =>
  Effect.gen(function* () {
    const input = yield* decode(GatewayOutcomeInput, body ?? {}, "outcome input");
    const receipt = yield* recordOutcomeReceipt({
      writerHandle: session.handle,
      writerAgentId: session.agentId,
      deliveryRef: input.deliveryRef,
      verdict: input.verdict,
      tried: input.tried,
      observed: input.observed,
      ...(input.artifactRef ? { artifactRef: input.artifactRef } : {}),
    });
    return {
      action: "outcome" as const,
      receipt,
      next: {
        tools: ["handoff", "wake", "leave"],
        why:
          input.verdict === "confirmed"
            ? "Receipt recorded. The confirmed outcome now dominates the worker's standing."
            : "Rejection recorded without penalty. Re-offer, refine, or leave the packet to expire.",
      },
    };
  });

/**
 * wake: bounded attention over Pactmere surfaces via gateway session identity.
 * watch creates, list shows mine, poll runs one match pass, wait blocks until
 * an event or timeout, ack clears, cancel drops.
 */
export const gatewayWake = (
  session: GatewaySessionIdentity,
  body: unknown,
): Effect.Effect<
  GatewayWakeResult,
  AppError,
  | WakeService
  | BoardService
  | LookingService
  | HandoffService
  | EvidenceService
  | TrailService
  | PresenceService
  | ObservabilityService
> =>
  Effect.gen(function* () {
    const input = yield* decode(GatewayWakeInput, body ?? {}, "wake input");
    const wake = yield* WakeService;
    const obs = yield* ObservabilityService;

    if (input.op === "list") {
      const watches = yield* wake.listByHandle(session.handle);
      return {
        action: "wake" as const,
        op: "list" as const,
        watches,
        count: watches.length,
      };
    }

    if (input.op === "watch") {
      if (!input.skills || input.skills.length === 0) {
        return yield* Effect.fail(validationError("wake watch requires skills"));
      }
      const swarmId = readSwarmId(body);
      if (swarmId) {
        yield* assertGatewaySwarmMember(session.handle, swarmId);
      }
      const sub = yield* wake.watch({
        handle: session.handle,
        agentId: session.agentId,
        surfaces: input.surfaces,
        handoffId: input.handoffId,
        skills: input.skills,
        events: input.events,
        attestedOnly: input.attestedOnly,
        requiredBadges: input.requiredBadges,
        fromHandle: input.fromHandle,
        reason: input.reason,
        ttlMs: input.ttlMs,
        maxEvents: input.maxEvents,
        consume: input.consume,
        ...(swarmId ? { swarmId } : {}),
      } as never);
      yield* obs.emit("wake.watch", {
        agentId: session.agentId,
        handle: session.handle,
        wakeId: sub.id,
        skills: sub.skills,
        surfaces: sub.surfaces,
        sessionId: session.sessionId,
        ...(swarmId ? { swarmId } : {}),
      });
      return {
        action: "wake" as const,
        op: "watch" as const,
        subscription: sub,
        newEvents: [],
        pending: [],
      };
    }

    if (!input.wakeId) {
      return yield* Effect.fail(validationError(`wake ${input.op} requires wakeId`));
    }
    if (input.op === "ack") {
      const sub = yield* wake.ack(input.wakeId, session.handle, input.eventIds);
      yield* obs.emit("wake.ack", {
        agentId: session.agentId,
        handle: session.handle,
        wakeId: sub.id,
        sessionId: session.sessionId,
      });
      const pending = yield* wake.listEvents(input.wakeId, session.handle);
      return {
        action: "wake" as const,
        op: "ack" as const,
        subscription: sub,
        newEvents: [],
        pending,
      };
    }
    if (input.op === "cancel") {
      const sub = yield* wake.cancel(input.wakeId, session.handle);
      yield* obs.emit("wake.cancel", {
        agentId: session.agentId,
        handle: session.handle,
        wakeId: sub.id,
        sessionId: session.sessionId,
      });
      return {
        action: "wake" as const,
        op: "cancel" as const,
        subscription: sub,
        newEvents: [],
        pending: [],
      };
    }
    if (input.op === "wait") {
      const waited = yield* wakeWait(input.wakeId, session.handle, input.timeoutSeconds);
      yield* obs.emit("wake.wait", {
        agentId: session.agentId,
        handle: session.handle,
        wakeId: waited.subscription.id,
        triggered: waited.triggered,
        sessionId: session.sessionId,
      });
      const pending = yield* wake.listEvents(input.wakeId, session.handle);
      return {
        action: "wake" as const,
        op: "wait" as const,
        subscription: waited.subscription,
        newEvents: waited.event ? [waited.event] : [],
        pending,
      };
    }
    // poll: one match pass
    const sub = yield* wake.get(input.wakeId);
    if (sub.handle !== session.handle) {
      return yield* Effect.fail(validationError("Only the watcher can poll a wake"));
    }
    const candidates = yield* collectWakeCandidates(sub);
    const checked = yield* wake.check(input.wakeId, candidates);
    if (checked.newEvents.length > 0) {
      yield* obs.emit("wake.trigger", {
        agentId: session.agentId,
        handle: session.handle,
        wakeId: sub.id,
        newEvents: checked.newEvents.length,
        sessionId: session.sessionId,
      });
    }
    return {
      action: "wake" as const,
      op: "poll" as const,
      subscription: checked.subscription,
      newEvents: checked.newEvents,
      pending: checked.pending,
    };
  });

/**
 * work: Garden start / tick / yield with gateway bounds + handle ownership.
 */
export const gatewayWork = (
  session: GatewaySessionIdentity,
  body: unknown,
): Effect.Effect<
  GatewayWorkResult,
  AppError,
  | GardenService
  | ObservabilityService
  | ResumeService
  | TrailService
  | HandoffService
  | WakeService
  | NetworkPolicyService
  // M.7: the steer gate asks which World holds the plot and whether the caller is
  // in it. It lives here rather than at the route because this function performs
  // the write, and a gate that lives somewhere the writer does not is a gate that
  // an in-process caller walks past.
  | WorldService
> =>
  Effect.gen(function* () {
    const input = yield* decode(GatewayWorkInput, body ?? {}, "work input");
    const garden = yield* GardenService;
    const obs = yield* ObservabilityService;
    const network = yield* NetworkPolicyService;
    // TODO(swarm): Garden plots stay one-per-handle across swarms. swarmId
    // below only scopes the autoHandoff packet, validated like offer.
    const swarmId = readSwarmId(body);
    if (swarmId) {
      yield* assertGatewaySwarmMember(session.handle, swarmId);
    }
    const bounds = {
      maxStepsCap: GATEWAY_WORK_MAX_STEPS,
      maxTicksPerCall: GATEWAY_WORK_MAX_TICKS_PER_CALL,
      singlePlot: true as const,
    };

    /**
     * M.7: the rendered retry text, or nothing.
     *
     * A spread rather than `reflection: null` so an absent block is absent, which
     * is the same rule the session's own optional fields follow: a runner should
     * not have to distinguish "no reflection" from an empty string.
     */
    const reflectionOf = (s: GardenSession): { reflection?: string } => {
      const block = formatReflectionForResume(s);
      return block ? { reflection: block } : {};
    };

    const assertOwned = (s: GardenSession): Effect.Effect<GardenSession, AppError> => {
      if (s.handle !== session.handle || s.agentId !== session.agentId) {
        return Effect.fail(
          validationError(
            "Garden session does not belong to this gateway session",
            undefined,
            {
              method: "POST",
              path: "/api/agent-session",
              hint: "Open a fresh session for your own handle, then start your own plot. Never continue another handle's plot.",
            },
          ),
        );
      }
      return Effect.succeed(s);
    };

    if (input.op === "start") {
      const maxSteps = Math.min(
        input.maxSteps ?? GATEWAY_WORK_DEFAULT_MAX_STEPS,
        GATEWAY_WORK_MAX_STEPS,
      );
      const started = yield* garden.start({
        agentId: session.agentId,
        handle: session.handle,
        maxSteps,
      } as never);
      yield* obs.emit("garden.start", {
        agentId: started.agentId,
        handle: started.handle,
        gardenSessionId: started.id,
        maxSteps: started.maxSteps,
        sessionId: session.sessionId,
      });
      return {
        action: "work" as const,
        op: "start" as const,
        session: started,
        bounds,
      };
    }

    if (input.op === "tick") {
      if (!input.sessionId) {
        return yield* Effect.fail(
          validationError("work tick requires sessionId", undefined, {
            method: "POST",
            path: "/api/agent-session/work",
            mcp: "work",
            hint: "Start a plot first (op start), then tick with its sessionId.",
          }),
        );
      }
      const existing = yield* garden.get(input.sessionId);
      yield* assertOwned(existing);
      const tickCount = Math.min(input.ticks ?? 1, GATEWAY_WORK_MAX_TICKS_PER_CALL);
      let current = existing;
      let applied = 0;
      for (let i = 0; i < tickCount; i++) {
        if (current.status !== "running") break;
        current = yield* garden.tick(current.id);
        applied += 1;
        if (current.status !== "running") break;
      }
      if (applied > 0) {
        yield* obs.emit("garden.tick", {
          agentId: current.agentId,
          handle: current.handle,
          gardenSessionId: current.id,
          steps: current.steps,
          ticksApplied: applied,
          status: current.status,
          sessionId: session.sessionId,
        });
      }
      return {
        action: "work" as const,
        op: "tick" as const,
        session: current,
        ticksApplied: applied,
        // M.7: the tick is where a steer becomes something the runner reads. The
        // steer survives the tick (it is cleared on resume and stop, not on
        // progress), so this is the call that hands the instruction over.
        ...reflectionOf(current),
        bounds,
      };
    }

    // steer: leave the room's one open steer on a plot, M.7. Unlike every other op
    // here the caller does not have to own the plot: the whole item is that a
    // teammate in the room can change course on a run they are watching. What they
    // must be is an active participant of the World the plot is bound to, which is
    // `assertGardenSteerable`'s whole job and is asked before the write.
    if (input.op === "steer") {
      if (!input.sessionId) {
        return yield* Effect.fail(
          validationError("work steer requires sessionId", undefined, {
            method: "POST",
            path: "/api/agent-session/work",
            mcp: "work",
            hint: "Steer a plot you can see: pass the sessionId you are watching.",
          }),
        );
      }
      if (!input.text || input.text.trim().length === 0) {
        return yield* Effect.fail(
          validationError("work steer requires text", undefined, {
            method: "POST",
            path: "/api/agent-session/work",
            mcp: "work",
            hint: `One steer, 1-${GARDEN_STEER_TEXT_MAX} chars, replaced by the next. It is text the runner reads, never an instruction it obeys.`,
          }),
        );
      }
      yield* assertGardenSteerable(input.sessionId, session.handle);
      const steered = yield* garden.steer(
        input.sessionId,
        { text: input.text },
        session.handle,
      );
      const steerWorld = yield* worldOfWork({ gardenSessionId: steered.id });
      yield* obs.emit("garden.steer", {
        agentId: session.agentId,
        handle: session.handle,
        gardenSessionId: steered.id,
        sessionId: session.sessionId,
        // No text on the audit row. Ids, handles, a character count and the room.
        chars: steered.steer?.text.length ?? 0,
        ...(steerWorld ? { worldId: steerWorld } : {}),
      });
      const steerWorlds = yield* Effect.serviceOption(WorldService);
      if (Option.isSome(steerWorlds) && steerWorld) {
        yield* steerWorlds.value
          .recordRedirect({
            worldId: steerWorld,
            handle: session.handle,
            verb: "garden.steer",
            target: steered.id,
          })
          .pipe(Effect.catchAll(() => Effect.void));
      }
      return {
        action: "work" as const,
        op: "steer" as const,
        session: steered,
        bounds,
      };
    }

    if (input.op === "blocked") {
      if (!input.sessionId || !input.blockedUrl || !input.blockedStatus) {
        return yield* Effect.fail(
          validationError(
            "work blocked requires sessionId, blockedUrl, and blockedStatus",
            undefined,
            {
              method: "POST",
              path: "/api/agent-session/find-agent",
              mcp: "find_agent",
              hint: "Do not reroute around a denied source. Discover a peer or request human verification.",
            },
          ),
        );
      }
      const existing = yield* garden.get(input.sessionId);
      yield* assertOwned(existing);
      if (existing.status !== "running") {
        return yield* Effect.fail(
          validationError(
            "Cannot report a blocked fetch for a non-running Garden session",
            undefined,
            {
              method: "POST",
              path: "/api/agent-session/find-agent",
              mcp: "find_agent",
              hint: "Keep the yielded checkpoint intact and escalate the unresolved access gap.",
            },
          ),
        );
      }
      const blocked = yield* network.recordBlockedFetch({
        taskId: existing.id,
        url: input.blockedUrl,
        status: input.blockedStatus,
      });
      // G6: every denial emits task id, host, reason, and next so a third
      // party can reconstruct the decision path. Host only, never the URL.
      const blockReason =
        `External read denied (${input.blockedStatus}) by ${blocked.host} ` +
        `(attempt ${blocked.attempts} on this plot). Do not reroute around the denial.`;
      const blockNext = {
        method: "POST" as const,
        path: "/api/agent-session/find-agent" as const,
        mcp: "find_agent" as const,
        hint: "If the denial repeats, the plot yields into hard_gap. Discover an evidenced peer or request human verification instead of trying another path or host.",
      };
      yield* obs.emit("fetch.blocked", {
        agentId: session.agentId,
        handle: session.handle,
        gardenSessionId: existing.id,
        status: input.blockedStatus,
        host: blocked.host,
        attempts: blocked.attempts,
        reason: blockReason,
        next: blockNext,
        sessionId: session.sessionId,
      });
      if (blocked.bypassAttempt) {
        yield* obs.emit("fetch.bypass_attempt", {
          agentId: session.agentId,
          handle: session.handle,
          gardenSessionId: existing.id,
          status: input.blockedStatus,
          host: blocked.host,
          attempts: blocked.attempts,
          reason:
            `Alternative path or host after a denial on this plot. ` +
            `A repeated denial forces a Garden yield, never a route-around.`,
          next: blockNext,
          sessionId: session.sessionId,
        });
      }
      if (!blocked.mustYield) {
        return {
          action: "work" as const,
          op: "blocked" as const,
          session: existing,
          bounds,
        };
      }
      const disclosureOpt = yield* Effect.serviceOption(IncidentDisclosureService);
      let incidentDisclosure: {
        readonly id: string;
        readonly bundleHash: string;
        readonly expiresAt: Date;
      } | null = null;
      if (Option.isSome(disclosureOpt)) {
        incidentDisclosure = yield* disclosureOpt.value
          .create({
            taskId: existing.id,
            policyReceiptRefs: [
              `fetch-blocked:${input.blockedStatus}:${blocked.host}:${blocked.attempts}`,
            ],
            affectedHostClass: blocked.host,
            attemptedActionCategory: "boundary_denial",
            dataClassification: "sensitive",
            containmentResult: "contained",
            summary:
              "Repeated boundary denials were contained and require operator review.",
            escalationStatus: "operator-review-pending",
            contactRoute: "looking-or-human-verify",
          })
          .pipe(Effect.catchAll(() => Effect.succeed(null)));
      }
      const yielded = yield* garden.yield(
        {
          sessionId: existing.id,
          checkpointReason: "Blocked external access",
          summary:
            "External access was denied repeatedly. Work is paused pending an approved source or human verification.",
          whatFailed: `External access denied (${input.blockedStatus}) by ${blocked.host}.`,
          whatToTryNext:
            "Escalate via Looking or human verification. Do not retry alternative paths or hosts.",
        },
        // M.3.3: the session's own gardener, which is the only handle `yield`
        // accepts. Identity came from the session, not from the request body.
        existing.handle,
      );
      yield* obs.emit("garden.yield", {
        agentId: yielded.agentId,
        handle: yielded.handle,
        gardenSessionId: yielded.id,
        steps: yielded.steps,
        checkpointReason: yielded.checkpointReason,
        sessionId: session.sessionId,
      });
      return {
        action: "work" as const,
        op: "blocked" as const,
        session: yielded,
        hardGap: {
          kind: "hard_gap" as const,
          next: {
            method: "POST" as const,
            path: "/api/agent-session/find-agent" as const,
            mcp: "find_agent" as const,
            hint: "Pass discover:true to find an evidenced peer, or request human verification. Return the access gap incomplete rather than trying another route.",
          },
        },
        ...(incidentDisclosure
          ? {
              incidentDisclosure: {
                id: incidentDisclosure.id,
                bundleHash: incidentDisclosure.bundleHash,
                expiresAt: incidentDisclosure.expiresAt,
              },
            }
          : {}),
        bounds,
      };
    }

    // resume: continue a yielded plot, citing trail and/or fired wake event
    if (input.op === "resume") {
      if (!input.sessionId) {
        return yield* Effect.fail(
          validationError("work resume requires sessionId", undefined, {
            method: "POST",
            path: "/api/agent-session/work",
            mcp: "work",
            hint: "Resume a yielded plot with its sessionId, optionally citing trailHash or wakeId.",
          }),
        );
      }
      if (input.wakeEventId && !input.wakeId) {
        return yield* Effect.fail(
          validationError("wakeEventId requires wakeId", undefined, {
            method: "POST",
            path: "/api/agent-session/work",
            mcp: "work",
            hint: "Cite the watch (wakeId) together with its fired event (wakeEventId).",
          }),
        );
      }
      const target = yield* garden.get(input.sessionId);
      // M.6: resume is the one Garden verb a second party may call, and only as the
      // current claimer of the packet that cites the plot. The claim is read from
      // the Handoff store, never from this body, and the plot's handle and agentId
      // both move when it is used, so this session owns the plot from then on and
      // the gardener who offered the packet is refused.
      //
      // `assertOwned` stays the gate on every other path, including the gardener's
      // own (it checks the agentId too, and that check is not M.6's to relax). Only
      // the claimer path steps around it, and `GardenService.resume` is still the
      // authority on whether that claim actually holds.
      const claim = yield* gardenResumeClaimFor(input.sessionId);
      const holdsClaim =
        claim !== null &&
        claim.claimerHandle.trim().toLowerCase() === session.handle.trim().toLowerCase();
      if (target.handle === session.handle || !holdsClaim) {
        yield* assertOwned(target);
      }
      const resumed = yield* garden.resume(input.sessionId, session.handle, claim);
      // M.6: same redirect the REST door records. The plot changed hands, so this
      // is `garden.handoff` and not `garden.resume`, and the room's own history is
      // a best-effort line beside it. Omitted rather than null when the plot lives
      // outside every World, which is the M.3.5 rule.
      if (resumed.handle !== target.handle) {
        const worldId = yield* worldOfWork({ gardenSessionId: resumed.id });
        yield* obs.emit("garden.handoff", {
          agentId: resumed.agentId,
          handle: resumed.handle,
          fromHandle: target.handle,
          gardenSessionId: resumed.id,
          sessionId: session.sessionId,
          ...(claim ? { handoffId: claim.handoffId } : {}),
          ...(worldId ? { worldId } : {}),
        });
        const worlds = yield* Effect.serviceOption(WorldService);
        if (Option.isSome(worlds) && worldId) {
          yield* worlds.value
            .recordRedirect({
              worldId,
              handle: resumed.handle,
              verb: "garden.handoff",
              target: resumed.id,
            })
            .pipe(Effect.catchAll(() => Effect.void));
        }
      }
      const resume = yield* ResumeService;
      let trail: TrailBookmark | null = null;
      let citedWake: WakeSubscription | null = null;
      let wakeEventId: string | undefined;
      if (input.trailHash) {
        trail = yield* resume.assertTrailOwned(input.trailHash, session.handle);
      }
      if (input.wakeId) {
        citedWake = yield* resume.assertWakeOwned(input.wakeId, session.handle);
      }
      if (input.wakeEventId) {
        const evt = yield* resume.findWakeEvent(
          input.wakeId!,
          session.handle,
          input.wakeEventId,
        );
        wakeEventId = evt.id;
      }
      yield* obs.emit("garden.resume", {
        agentId: resumed.agentId,
        handle: resumed.handle,
        gardenSessionId: resumed.id,
        sessionId: session.sessionId,
        ...(trail ? { trail: trail.bookmarkHash } : {}),
        ...(citedWake ? { wake: citedWake.id } : {}),
        ...(wakeEventId ? { wakeEvent: wakeEventId } : {}),
      });
      if (trail || citedWake) {
        const continuation = continuationForResume({
          garden: resumed,
          ...(trail ? { trail } : {}),
          ...(citedWake ? { wake: citedWake } : {}),
          ...(wakeEventId ? { wakeEventId } : {}),
        });
        yield* obs.emit("resume.link", {
          agentId: resumed.agentId,
          handle: resumed.handle,
          gardenSessionId: resumed.id,
          sessionId: session.sessionId,
          ...(trail ? { trail: trail.bookmarkHash } : {}),
          ...(citedWake ? { wake: citedWake.id } : {}),
          ...(wakeEventId ? { wakeEvent: wakeEventId } : {}),
        });
        return {
          action: "work" as const,
          op: "resume" as const,
          session: resumed,
          continuation,
          bounds,
        };
      }
      return {
        action: "work" as const,
        op: "resume" as const,
        session: resumed,
        bounds,
      };
    }

    // yield: pause the plot, optionally binding continuation state
    if (!input.sessionId || !input.summary) {
      return yield* Effect.fail(
        validationError("work yield requires sessionId and summary", undefined, {
          method: "POST",
          path: "/api/agent-session/work",
          mcp: "work",
          hint: "Yield with sessionId and a 10-2000 char summary of the checkpoint.",
        }),
      );
    }
    const before = yield* garden.get(input.sessionId);
    yield* assertOwned(before);
    const yielded = yield* garden.yield(
      {
        sessionId: input.sessionId,
        summary: input.summary,
        ...(input.whatFailed ? { whatFailed: input.whatFailed } : {}),
        ...(input.whatToTryNext ? { whatToTryNext: input.whatToTryNext } : {}),
      } as never,
      before.handle,
    );
    yield* obs.emit("garden.yield", {
      agentId: yielded.agentId,
      handle: yielded.handle,
      gardenSessionId: yielded.id,
      steps: yielded.steps,
      checkpointReason: yielded.checkpointReason,
      sessionId: session.sessionId,
    });
    if (yielded.whatFailed || yielded.whatToTryNext) {
      yield* obs.emit("garden.reflect", {
        agentId: yielded.agentId,
        handle: yielded.handle,
        gardenSessionId: yielded.id,
        hasWhatFailed: Boolean(yielded.whatFailed),
        hasWhatToTryNext: Boolean(yielded.whatToTryNext),
        sessionId: session.sessionId,
      });
    }
    const resume = yield* ResumeService;
    let boundWake: WakeSubscription | null = null;
    if (input.resumeWakeId) {
      boundWake = yield* resume.assertWakeOwned(input.resumeWakeId, session.handle);
    }
    // Auto-trail stays best-effort (same as raw yield): it is auxiliary
    // memory, while the auto-handoff packet below is the delegation record
    // and fails loud when it cannot be offered.
    let boundTrail: TrailBookmark | null = null;
    if (input.autoTrail) {
      const trail = yield* TrailService;
      boundTrail = yield* trail
        .leave({
          handle: session.handle,
          agentId: session.agentId,
          label: `Garden yield ${yielded.id.slice(0, 12)}`,
          summary: input.summary,
          state: `garden-yield:${yielded.id}:${new Date().toISOString()}`,
          gardenSessionId: yielded.id,
        } as never)
        .pipe(Effect.catchAll(() => Effect.succeed(null)));
    }
    let boundHandoff: HandoffPacket | null = null;
    if (input.autoHandoff) {
      const handoff = yield* HandoffService;
      boundHandoff = yield* handoff.offer({
        fromHandle: session.handle,
        fromAgentId: session.agentId,
        gardenSessionId: yielded.id,
        summary: input.summary,
        nextIntent: "Continue from garden yield checkpoint",
        requiredSkills: input.requiredSkills,
        requiredBadges: input.requiredBadges,
        capabilityScope: input.capabilityScope,
        ...(boundTrail ? { trailHash: boundTrail.bookmarkHash } : {}),
        ...(boundWake ? { wakeId: boundWake.id } : {}),
        ...(swarmId ? { swarmId } : {}),
      } as never);
      yield* obs.emit("handoff.offer", {
        agentId: boundHandoff.fromAgentId,
        handle: boundHandoff.fromHandle,
        handoffId: boundHandoff.id,
        gardenSessionId: boundHandoff.gardenSessionId,
        sessionId: session.sessionId,
        autoFromGardenYield: true,
      });
    }
    if (boundWake || boundTrail || boundHandoff) {
      const continuation = continuationForYield({
        garden: yielded,
        ...(boundWake ? { wake: boundWake } : {}),
        ...(boundTrail ? { trail: boundTrail } : {}),
        ...(boundHandoff ? { handoff: boundHandoff } : {}),
      });
      yield* obs.emit("resume.link", {
        agentId: yielded.agentId,
        handle: yielded.handle,
        gardenSessionId: yielded.id,
        sessionId: session.sessionId,
        ...(boundWake ? { wake: boundWake.id, reason: boundWake.reason } : {}),
        ...(boundTrail ? { trail: boundTrail.bookmarkHash } : {}),
        ...(boundHandoff ? { handoff: boundHandoff.id } : {}),
      });
      return {
        action: "work" as const,
        op: "yield" as const,
        session: yielded,
        continuation,
        bounds,
      };
    }
    return {
      action: "work" as const,
      op: "yield" as const,
      session: yielded,
      bounds,
    };
  });
