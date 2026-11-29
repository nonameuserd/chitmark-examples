import { assertPacketViewer, type PublicWorkActor } from "./PublicWork";
import { Effect, Layer, Context, Schema, Option } from "effect";
import {
  HandoffRefineInput,
  auditHandoffPacket,
  MAX_REFINE_PASSES,
  REFINE_RATE_KEY,
  REFINE_RATE_LIMIT,
  REFINE_RATE_WINDOW_MS,
  type HandoffRefineReport,
  type RefineParentLike,
} from "../domain/HandoffRefine";
import type { HandoffPacket } from "../domain/Handoff";
import { HandoffService } from "./HandoffService";
import type { LookingService } from "./LookingService";
import { ClinicService } from "./ClinicService";
import { ResumeService } from "./ResumeService";
import { ObservabilityService } from "./ObservabilityService";
import { RateLimitService } from "./RateLimitService";
import type { AppError } from "../lib/effect";
import { validationError } from "../lib/effect";

export type HandoffRefineResult = {
  readonly packet: HandoffPacket;
  readonly underspecified: boolean;
  readonly report: HandoffRefineReport;
};

export interface HandoffRefineRepo {
  readonly refine: (
    input: HandoffRefineInput,
    actor?: PublicWorkActor,
  ) => Effect.Effect<HandoffRefineResult, AppError, HandoffService | LookingService>;
}

export class HandoffRefineService extends Context.Tag("HandoffRefineService")<
  HandoffRefineService,
  HandoffRefineRepo
>() {}

/**
 * Read-only audit over the composed services. No new tables: the loop is
 * bounded by the pass cap (at most 2, deterministic report) plus the
 * shared per-handle rate limit, which is optional so unit tests without
 * the layer still run.
 */
const makeRefine = (): HandoffRefineRepo => ({
  refine: (input, actor) =>
    Effect.gen(function* () {
      const decoded = yield* Schema.decodeUnknown(HandoffRefineInput)(input).pipe(
        Effect.mapError((e) => validationError("Invalid handoff refine", e as never)),
      );
      const pass = decoded.pass ?? 1;
      if (pass > MAX_REFINE_PASSES) {
        return yield* Effect.fail(
          validationError(
            `Refine accepts at most ${MAX_REFINE_PASSES} passes per packet: recall and re-offer instead of looping`,
          ),
        );
      }
      const rateOpt = yield* Effect.serviceOption(RateLimitService);
      if (Option.isSome(rateOpt)) {
        yield* rateOpt.value.check(
          decoded.fromHandle,
          REFINE_RATE_KEY,
          REFINE_RATE_LIMIT,
          REFINE_RATE_WINDOW_MS,
        );
      }
      const handoff = yield* HandoffService;
      const packet = yield* handoff.get(decoded.handoffId);
      yield* assertPacketViewer(packet, actor, "offerer");
      if (packet.fromHandle !== decoded.fromHandle) {
        return yield* Effect.fail(
          validationError("Only the offerer can refine a handoff"),
        );
      }
      const clinicOpt = yield* Effect.serviceOption(ClinicService);
      let badgesHeld: Array<string> = [];
      if (Option.isSome(clinicOpt)) {
        const badges = yield* clinicOpt.value
          .list(decoded.fromHandle)
          .pipe(Effect.catchAll(() => Effect.succeed([] as const)));
        const now = Date.now();
        badgesHeld = badges
          .filter((b) => b.expiresAt.getTime() > now)
          .map((b) => b.badgeType);
      }
      let lookingOk: boolean | null = null;
      if (packet.lookingId) {
        const resumeOpt = yield* Effect.serviceOption(ResumeService);
        if (Option.isSome(resumeOpt)) {
          lookingOk = yield* resumeOpt.value
            .assertLookingOwned(packet.lookingId, decoded.fromHandle)
            .pipe(
              Effect.as(true),
              Effect.catchAll(() => Effect.succeed(false)),
            );
        }
      }
      let parent: RefineParentLike | null | "missing" = null;
      if (packet.parentId) {
        parent = yield* handoff.get(packet.parentId).pipe(
          Effect.map((p): RefineParentLike => ({
            objective: p.objective ?? null,
            maxSteps: p.maxSteps ?? null,
            maxTicks: p.maxTicks ?? null,
            failurePolicy: p.failurePolicy ?? null,
          })),
          Effect.catchAll(() => Effect.succeed("missing" as const)),
        );
      }
      const { findings, unresolved, suggested, underspecified } = auditHandoffPacket(
        packet,
        { badgesHeld, lookingOk, parent },
      );
      const obsOpt = yield* Effect.serviceOption(ObservabilityService);
      if (Option.isSome(obsOpt)) {
        const passed = findings.filter((f) => f.status === "pass").length;
        const failed = findings.filter((f) => f.status === "fail").length;
        yield* obsOpt.value.emit("handoff.refine_pass", {
          agentId: packet.fromAgentId,
          handle: packet.fromHandle,
          handoffId: packet.id,
          pass,
          checksPassed: passed,
          checksFailed: failed,
          unresolvedCount: unresolved.length,
          underspecified,
        });
      }
      return {
        packet,
        underspecified,
        report: {
          handoffId: packet.id,
          pass,
          maxPasses: MAX_REFINE_PASSES,
          underspecified,
          findings,
          unresolved,
          suggested,
        },
      };
    }),
});

export const HandoffRefineLive = Layer.succeed(HandoffRefineService, makeRefine());
