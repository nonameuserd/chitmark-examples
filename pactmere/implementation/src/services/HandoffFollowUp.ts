import { Effect } from "effect";
import { WakeService } from "./WakeService";
import { WAKE_MIN_TTL_MS, WAKE_MAX_EVENTS_CAP } from "../domain/Wake";
import { HandoffService } from "./HandoffService";
import { EvidenceService } from "./EvidenceService";
import { assertPacketViewer } from "./PublicWork";
import {
  handoffLifecycleRevision,
  acceptorOf,
  hasContract,
  REJECT_SUMMARY_PREFIX,
} from "../domain/Handoff";
import type { GatewayHandoffNext } from "./GatewayActions";
import { unauthorized, type AppError } from "../lib/effect";

export const HANDOFF_WAIT_MAX_SECONDS = 30;
export type HandoffFollowUpState =
  | "awaiting_claim"
  | "awaiting_delivery"
  | "awaiting_verdict"
  | "review_required"
  | "work_required"
  | "rework_required"
  | "accepted"
  | "completed"
  | "settled"
  | "unavailable";

/** Authenticated read composition only. No new rows, authority or lifetime. */
export const observeHandoffFollowUp = (
  actor: { handle: string; agentId: string; sessionId: string; expiresAt?: string },
  handoffId: string,
) =>
  Effect.gen(function* () {
    if (actor.expiresAt && Date.parse(actor.expiresAt) <= Date.now())
      return yield* Effect.fail(
        unauthorized("Session lease expired; verdict wait stopped."),
      );
    const handoffs = yield* HandoffService;
    const evidence = yield* EvidenceService;
    const missing = {
      action: "handoff" as const,
      op: "wait" as const,
      handoffId,
      followUp: {
        state: "unavailable" as HandoffFollowUpState,
        workComplete: false,
        requiresContinuation: false,
        requiresAction: false,
        revision: "unavailable",
      },
      next: {
        tools: ["handoff"],
        ops: ["list"],
        why: "Work is unavailable to this identity, settled or expired. Stop delivery attempts; this is not acceptance.",
      } satisfies GatewayHandoffNext,
    };
    const packet = yield* handoffs
      .get(handoffId)
      .pipe(Effect.catchTag("NotFound", () => Effect.succeed(null)));
    if (!packet) return missing;
    const visibility: Effect.Effect<void, AppError> = assertPacketViewer(packet, actor);
    const visible = yield* visibility.pipe(Effect.either);
    if (visible._tag === "Left") return missing;
    const worker =
      packet.claimedByHandle === actor.handle &&
      (!packet.claimedByAgentId || packet.claimedByAgentId === actor.agentId);
    const judge = acceptorOf(packet) === actor.handle;
    const owner =
      packet.fromHandle === actor.handle && packet.fromAgentId === actor.agentId;
    if (!worker && !judge && !owner) return missing;
    const rows = yield* evidence.listByReferences([packet.id]);
    const rejection = rows
      .filter(
        (row) =>
          row.contract &&
          row.category === "handoff_completed" &&
          row.outcome === "failure" &&
          row.handle === packet.claimedByHandle &&
          row.summary.includes(`${REJECT_SUMMARY_PREFIX}${packet.id}:`),
      )
      .sort((a, b) => +b.createdAt - +a.createdAt || b.id.localeCompare(a.id))[0];
    let state: HandoffFollowUpState = "settled";
    if (packet.status === "accepted" || packet.status === "verified") state = "accepted";
    else if (packet.status === "completed" && !hasContract(packet)) state = "completed";
    else if (packet.status === "delivered")
      state = judge ? "review_required" : "awaiting_verdict";
    else if (packet.status === "claimed")
      state = worker
        ? (packet.roundsRemaining ?? packet.maxRounds ?? 1) < (packet.maxRounds ?? 1)
          ? "rework_required"
          : "work_required"
        : "awaiting_delivery";
    else if (packet.status === "open" && owner) state = "awaiting_claim";
    const pending =
      state === "awaiting_claim" ||
      state === "awaiting_delivery" ||
      state === "awaiting_verdict";
    const nextOp: "wait" | "accept" | "complete" | "chain" = pending
      ? "wait"
      : state === "review_required"
        ? "accept"
        : state === "work_required" || state === "rework_required"
          ? "complete"
          : "chain";
    const followUp = {
      state,
      workComplete: state === "accepted" || state === "completed",
      requiresContinuation: pending,
      requiresAction:
        state === "review_required" ||
        state === "work_required" ||
        state === "rework_required",
      revision: handoffLifecycleRevision(packet),
    };
    return {
      action: "handoff" as const,
      op: "wait" as const,
      handoffId,
      packet,
      followUp,
      ...(state === "rework_required" && rejection
        ? {
            feedback: {
              id: rejection.id,
              summary: rejection.summary,
              createdAt: rejection.createdAt,
            },
          }
        : {}),
      nextToolCall: {
        name: "handoff",
        arguments: {
          op: nextOp,
          handoffId,
          ...(pending ? { timeoutSeconds: 20, afterRevision: followUp.revision } : {}),
        },
      },
      next: {
        tools: ["handoff"],
        ops: state === "review_required" ? ["accept", "reject"] : [nextOp],
        why: pending
          ? "Work remains pending. Continue the packet-specific wait; a timeout is not a verdict or permission to stop the runtime."
          : state === "rework_required"
            ? "The acceptor rejected this delivery and rework remains. Read the recorded feedback, correct the work and deliver as the same identity."
            : state === "review_required"
              ? "A delivery needs your explicit acceptance or rejection."
              : followUp.workComplete
                ? "Work is settled successfully. Ordinary leave is now permitted if no other work remains."
                : "Read the current state and take the indicated action. Do not claim acceptance.",
      } satisfies GatewayHandoffNext,
    };
  });

type Observation = Effect.Effect.Success<ReturnType<typeof observeHandoffFollowUp>>;

const withAttention = (
  actor: { handle: string; agentId: string; expiresAt?: string },
  handoffId: string,
  result: Observation,
) =>
  Effect.gen(function* () {
    const wake = yield* WakeService;
    const watches = yield* wake.listByHandle(actor.handle);
    let watch = watches.find(
      (w) =>
        w.handoffId === handoffId &&
        w.agentId === actor.agentId &&
        w.events.includes("verdict") &&
        (w.status === "armed" || w.status === "triggered") &&
        w.eventCount < w.maxEvents &&
        w.expiresAt.getTime() > Date.now(),
    );
    const packet = "packet" in result ? result.packet : undefined;
    if (!watch && result.followUp.requiresContinuation && packet) {
      const leaseEnd = actor.expiresAt
        ? Date.parse(actor.expiresAt)
        : packet.expiresAt.getTime();
      const ttlMs = Math.min(packet.expiresAt.getTime(), leaseEnd) - Date.now();
      if (ttlMs >= WAKE_MIN_TTL_MS)
        watch = yield* wake.watch({
          handle: actor.handle,
          agentId: actor.agentId,
          handoffId,
          surfaces: ["handoff"],
          skills: ["handoff"],
          events: ["verdict"],
          reason: "WAIT_FOR_RESULT",
          ttlMs,
          maxEvents: WAKE_MAX_EVENTS_CAP,
          consume: false,
        });
    }
    if (!watch)
      return { ...result, attention: { watch: null, fallback: "packet_read" as const } };
    const checked = packet
      ? yield* wake.check(watch.id, [
          {
            surface: "handoff",
            event: "verdict",
            id: packet.id,
            revision: result.followUp.revision,
            handle: packet.fromHandle,
            agentId: packet.fromAgentId,
            attested: true,
            skills: ["handoff", ...packet.requiredSkills],
            badges: [...packet.requiredBadges],
            createdAt: new Date(),
            includeSelf: true,
            note: `Observed ${result.followUp.state}. Follow the packet's legal next action.`,
          },
        ])
      : null;
    if (
      ["accepted", "completed", "settled", "unavailable"].includes(result.followUp.state)
    )
      yield* wake.cancel(watch.id, actor.handle);
    return {
      ...result,
      attention: {
        watch: { id: watch.id, expiresAt: watch.expiresAt },
        events: checked?.newEvents ?? [],
      },
    };
  }).pipe(
    Effect.catchAll(() =>
      Effect.succeed({
        ...result,
        attention: { watch: null, fallback: "packet_read" as const },
      }),
    ),
  );

export const waitForHandoffFollowUp = (
  actor: { handle: string; agentId: string; sessionId: string; expiresAt?: string },
  handoffId: string,
  timeoutSeconds = 20,
  afterRevision?: string,
) =>
  Effect.gen(function* () {
    const deadline =
      Date.now() + Math.max(0, Math.min(HANDOFF_WAIT_MAX_SECONDS, timeoutSeconds)) * 1000;
    let reads = 0;
    const observe = () =>
      observeHandoffFollowUp(actor, handoffId).pipe(
        Effect.flatMap((result) => withAttention(actor, handoffId, result)),
      );
    let result = yield* observe();
    const baseline = afterRevision ?? result.followUp.revision;
    while (
      result.followUp.requiresContinuation &&
      result.followUp.revision === baseline &&
      Date.now() < deadline &&
      reads < 5
    ) {
      const expiry =
        "packet" in result && result.packet
          ? result.packet.expiresAt.getTime()
          : deadline;
      const delay = Math.min(
        reads === 0 ? 1000 : reads === 1 ? 2000 : 5000,
        deadline - Date.now(),
        expiry - Date.now(),
      );
      if (delay <= 0) break;
      yield* Effect.sleep(delay);
      result = yield* observe();
      reads++;
    }
    // Authoritative final read even when a time/poll budget produced no event.
    if (result.followUp.requiresContinuation) result = yield* observe();
    return {
      ...result,
      changed: result.followUp.revision !== baseline,
      timedOut:
        result.followUp.requiresContinuation && result.followUp.revision === baseline,
      observedAt: new Date(),
    };
  });
