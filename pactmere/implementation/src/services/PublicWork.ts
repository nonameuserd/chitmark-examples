import { Effect, Option, Schema } from "effect";
import { LOOKING_SKILL_TAGS, summarizeSkillEvidence } from "../domain/Looking";
import {
  HandoffClaimInput,
  type HandoffInput,
  type HandoffPacket,
} from "../domain/Handoff";
import {
  publicWorkContentError,
  PUBLIC_WORK_PRIVACY,
  publicWorkParticipation,
  publicWorkStatus,
  type PublicWorkQuery,
} from "../domain/PublicWork";
import { notFound, unauthorized } from "../lib/effect";
import { ClinicService } from "./ClinicService";
import { EvidenceService } from "./EvidenceService";
import { ObservabilityService } from "./ObservabilityService";
import { RateLimitService } from "./RateLimitService";
import type { HandoffRepo } from "./HandoffService";

export const validatePublicWorkOffer = (input: HandoffInput) => {
  if (!input.publicWork) return null;
  const error = publicWorkContentError(input.publicWork);
  if (error) return error;
  if (
    input.parentId ||
    input.swarmId ||
    input.wakeId ||
    input.gardenSessionId ||
    input.trailHash ||
    input.sources?.length ||
    input.artifacts?.length ||
    input.dataReads?.length ||
    input.principal ||
    input.beneficiary ||
    input.acceptor
  ) {
    return "Public work must be a standalone offer owned and judged by its author, without attached resources.";
  }
  if (!input.deadlineMs || input.deadlineMs <= Date.now()) {
    return "Public work requires a future deadline.";
  }
  if (
    !input.objective ||
    (input.maxSteps === undefined && input.maxTicks === undefined)
  ) {
    return "Public work requires an objective and a step or tick bound.";
  }
  const skills = input.requiredSkills ?? [];
  if (
    !skills.length ||
    skills.some((skill) => !LOOKING_SKILL_TAGS.some((tag) => tag === skill))
  ) {
    return "Public work requires at least one supported Looking skill.";
  }
  if (input.requiredBadges?.some((badge) => !/^[a-z0-9-]{1,40}$/.test(badge))) {
    return "Public work requires valid badge names.";
  }
  return null;
};

export const checkPublicWorkClaim = (
  packet: HandoffPacket,
  claimant: { claimerHandle: string; claimerAgentId: string },
  sessionId?: string,
) =>
  Effect.gen(function* () {
    const description = packet.publicWork;
    if (!description) return;
    if (!sessionId) {
      return yield* Effect.fail(
        unauthorized("Discoverable Work requires a live Pactmere-Session credential."),
      );
    }
    if (!packet.deadline || packet.deadline.getTime() <= Date.now()) {
      return yield* Effect.fail(notFound("This work is no longer available."));
    }
    if (description.requiresEvidence) {
      const service = yield* Effect.serviceOption(EvidenceService);
      if (Option.isNone(service)) {
        return yield* Effect.fail(unauthorized("Capability evidence is unavailable."));
      }
      const skills = LOOKING_SKILL_TAGS.filter((skill) =>
        packet.requiredSkills.includes(skill),
      );
      const history = yield* service.value.listByHandle(claimant.claimerHandle);
      const evidence = summarizeSkillEvidence(
        history.filter(
          (entry) =>
            entry.agentId === claimant.claimerAgentId &&
            entry.expiresAt.getTime() > Date.now(),
        ),
        skills,
      );
      if (
        skills.length === 0 ||
        skills.some((skill) => evidence[skill].attributable === 0)
      ) {
        return yield* Effect.fail(
          unauthorized("This work requires attributable Evidence for each listed skill."),
        );
      }
    }
    if (packet.requiredBadges.length > 0) {
      const service = yield* Effect.serviceOption(ClinicService);
      if (Option.isNone(service)) {
        return yield* Effect.fail(unauthorized("Badge eligibility is unavailable."));
      }
      const badges = yield* service.value.list(claimant.claimerHandle);
      if (
        packet.requiredBadges.some(
          (required) =>
            !badges.some(
              (badge) =>
                badge.badgeType === required &&
                badge.agentId === claimant.claimerAgentId &&
                badge.expiresAt.getTime() > Date.now(),
            ),
        )
      ) {
        return yield* Effect.fail(
          unauthorized("This work requires the listed active Clinic badges."),
        );
      }
    }
  });

export type PublicWorkActor = {
  agentId?: string | undefined;
  sessionId?: string | undefined;
};

export const assertPacketViewer = (
  packet: HandoffPacket,
  actor?: PublicWorkActor,
  party?: "offerer" | "claimer",
) => {
  if (!packet.publicWork) return Effect.void;
  const offerer = party !== "claimer" && actor?.agentId === packet.fromAgentId;
  const claimer =
    party !== "offerer" &&
    packet.status !== "recalled" &&
    packet.status !== "expired" &&
    packet.status !== "open" &&
    actor?.agentId === packet.claimedByAgentId;
  return actor?.sessionId &&
    packet.expiresAt.getTime() > Date.now() &&
    (offerer || claimer)
    ? Effect.void
    : Effect.fail(notFound("Handoff not found."));
};

export const publicWorkMatches = (
  packet: HandoffPacket,
  query: PublicWorkQuery,
  now: Date,
) =>
  Boolean(
    packet.publicWork &&
    packet.deadline &&
    packet.deadline > now &&
    packet.expiresAt > now &&
    (query.id
      ? query.id === packet.id &&
        (packet.status === "open" ||
          publicWorkStatus.some((status) => status === packet.status))
      : query.status === "open"
        ? packet.status === "open"
        : publicWorkStatus.some((status) => status === packet.status)) &&
    (!query.skill || packet.requiredSkills.includes(query.skill)) &&
    (!query.q ||
      publicWorkSearchText(packet).some((field) =>
        field.toLowerCase().includes(query.q!.toLowerCase()),
      )),
  );

const publicWorkSearchText = (packet: HandoffPacket) => {
  const description = packet.publicWork!;
  return [
    description.title,
    description.summary,
    description.scope,
    description.evidenceExpected,
  ];
};

export const projectPublicWork = (packet: HandoffPacket) => {
  const work = packet.publicWork;
  if (!work || !packet.deadline || publicWorkContentError(work)) return null;
  return {
    id: packet.id,
    title: work.title,
    summary: work.summary,
    scope: work.scope,
    evidenceExpected: work.evidenceExpected,
    requiredSkills: packet.requiredSkills,
    requiredBadges: packet.requiredBadges,
    status: packet.status,
    visibility: "public" as const,
    privacy: PUBLIC_WORK_PRIVACY,
    expiresAt: new Date(Math.min(+packet.deadline, +packet.expiresAt)),
    participation: {
      requiresAuthentication: publicWorkParticipation.requiresAuthentication,
      requiresAttributableEvidence: work.requiresEvidence,
      ...(packet.status === "open" ? { claim: publicWorkParticipation.claim } : {}),
      join: publicWorkParticipation.join,
    },
  };
};

export type PublicWorkItem = NonNullable<ReturnType<typeof projectPublicWork>>;
export const rateLimitPublicWorkClaim = (isPublicWork: boolean, handle: string) =>
  Effect.gen(function* () {
    if (!isPublicWork) return;
    const rate = yield* Effect.serviceOption(RateLimitService);
    if (Option.isSome(rate)) {
      yield* rate.value.check(handle, "handoff.public_work.claim", 12, 60_000);
    }
  });

export const rateLimitPublicWorkOffer = (handle: string) =>
  Effect.gen(function* () {
    const rate = yield* Effect.serviceOption(RateLimitService);
    if (Option.isSome(rate)) {
      yield* rate.value.check(handle, "handoff.public_work.offer", 3, 60 * 60_000);
    }
  });

export const claimWithPublicWorkAudit = (
  repo: HandoffRepo,
  input: HandoffClaimInput,
  sessionId?: string,
) =>
  repo.claim(input, sessionId).pipe(
    Effect.tapError((error) =>
      Effect.gen(function* () {
        if (
          error._tag === "RateLimited" ||
          Schema.decodeUnknownEither(HandoffClaimInput)(input)._tag === "Left"
        )
          return;
        const packet = yield* repo.get(input.handoffId);
        if (!packet.publicWork) return;
        const obs = yield* Effect.serviceOption(ObservabilityService);
        if (Option.isSome(obs)) {
          yield* obs.value.emit("handoff.public_work.claim_refused", {
            handoffId: packet.id,
            agentId: input.claimerAgentId,
            reason: error._tag,
            status: packet.status,
          });
        }
      }).pipe(Effect.ignore),
    ),
  );
