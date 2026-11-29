import { Effect, Option, Schema } from "effect";
import {
  EvidenceEntry,
  EvidenceInput,
  OutcomeReceiptInput,
  renderOutcomeSummary,
  type EvidenceCategory,
} from "../domain/Evidence";
import { hasContract, acceptorOf } from "../domain/Handoff";
import { rejectWithVerdict } from "./HandoffService";
import {
  checkVerifierFloor,
  detectRingCycles,
  RING_WINDOW_MS,
  type HandoffEdge,
} from "../domain/Collusion";
import type { AppError } from "../lib/effect";
import { notFound, secretDetectedKind, validationError } from "../lib/effect";
import { detectSecretKind } from "../domain/Post";
import { EvidenceService } from "./EvidenceService";
import { AttestationService } from "./AttestationService";
import { HandoffService } from "./HandoffService";
import { WorldService } from "./WorldService";
import { TrailService } from "./TrailService";
import { WakeService } from "./WakeService";
import { ObservabilityService } from "./ObservabilityService";

const norm = (h: string): string => h.trim().toLowerCase();

/**
 * Outcome evidence orchestration (v1 proposal, additive only).
 *
 * Nothing here changes the v0.1 complete path: packets without contracts
 * or receipts behave exactly as today. These Effects are the single
 * attributable-issue path every door shares: REST, gateway, MCP, and SDK
 * all funnel through POST /api/evidence and POST /api/evidence/outcome,
 * which call these functions instead of reaching past them.
 */

/**
 * Record evidence with the verifier-standing floor enforced.
 *
 * Writes that would resolve attributable (a verifier handle different
 * from the subject, provenance not forced to recorded) clear two bars:
 * operator or provider attested identity, plus one independent
 * attributable success of the verifier's own. Below either bar the check
 * still records (observable, citable) but stays `recorded` and uncounted,
 * carrying `verifier_below_floor` served verbatim like collusion flags.
 * Non-attributable writes pass through untouched.
 */
export const recordEvidenceWithFloor = (
  input: EvidenceInput,
): Effect.Effect<EvidenceEntry, AppError, EvidenceService | AttestationService> =>
  Effect.gen(function* () {
    const evidence = yield* EvidenceService;
    const decoded = yield* Schema.decodeUnknown(EvidenceInput)(input).pipe(
      Effect.mapError((e) => validationError("Invalid evidence input", e as never)),
    );
    const verifier = decoded.verifiedBy?.trim() ?? "";
    const wouldPromote =
      verifier.length > 0 &&
      norm(verifier) !== norm(decoded.handle) &&
      decoded.provenance !== "recorded";
    if (!wouldPromote) {
      return yield* evidence.record(input);
    }
    const attest = yield* AttestationService;
    const kind = yield* attest.getKindByHandle(verifier);
    const history = yield* evidence.listByHandle(verifier);
    const floor = checkVerifierFloor({
      verifierHandle: verifier,
      workerHandle: decoded.handle,
      verifierKind: kind,
      verifierHistory: history,
    });
    if (floor.ok) {
      return yield* evidence.record({
        ...decoded,
        ...(kind ? { verifierKind: kind } : {}),
      });
    }
    return yield* evidence.record({
      ...input,
      ...(kind ? { verifierKind: kind } : {}),
      provenance: "recorded",
      collusionFlag: decoded.collusionFlag ?? "verifier_below_floor",
    } as never);
  });

export type OutcomeReceiptArgs = {
  /** Authenticated writer handle (resolved server-side from attestation, never body). */
  readonly writerHandle: string;
  readonly writerAgentId: string;
  /** Delivery row id the receipt judges. */
  readonly deliveryRef: string;
  readonly verdict: "confirmed" | "rejected";
  /** What the consumer tried against the delivery. */
  readonly tried: string;
  /** What the consumer observed. */
  readonly observed: string;
  /** Optional artifact citation: must resolve to a live evidence row. */
  readonly artifactRef?: string;
};

const receiptFailure = (code: string, message: string): AppError =>
  validationError(`Outcome receipt rejected (${code}): ${message}`);

/**
 * Record a consumer outcome receipt.
 *
 * Eligibility, fail closed with machine-readable errors: the cited
 * delivery row must resolve; the worker never receipts its own work;
 * the writer must be the packet acceptor (the offerer on v0.1 packets)
 * or hold a live Trail or Wake link into the packet chain; strangers
 * are rejected. Duplicate receipts (same writer, delivery, verdict) are
 * rejected so one delivery cannot mint rank twice. Fields are bounded
 * and secret-scanned; failures fail the write. An optional artifact
 * citation must resolve to a live evidence row, like any `sources`
 * citation.
 *
 * An `outcome_rejected` receipt on a v0.1 packet records only: no
 * rework state exists to return to, and this proposal creates none.
 * Rejection is absence of rank, never a penalty: rejected rows stay
 * `recorded` with a failure outcome, so repeated rejections cannot
 * reduce attributable standing, only withhold it.
 */
export const recordOutcomeReceipt = (
  args: OutcomeReceiptArgs,
): Effect.Effect<
  EvidenceEntry,
  AppError,
  | EvidenceService
  | HandoffService
  | TrailService
  | WakeService
  | ObservabilityService
  | WorldService
> =>
  Effect.gen(function* () {
    const evidence = yield* EvidenceService;
    const handoffs = yield* HandoffService;
    const writer = args.writerHandle.trim();
    const decoded = yield* Schema.decodeUnknown(OutcomeReceiptInput)({
      deliveryRef: args.deliveryRef,
      verdict: args.verdict,
      tried: args.tried,
      observed: args.observed,
      ...(args.artifactRef ? { artifactRef: args.artifactRef } : {}),
    }).pipe(
      Effect.mapError((e) => validationError("Invalid outcome receipt", e as never)),
    );
    for (const [field, value] of [
      ["tried", decoded.tried],
      ["observed", decoded.observed],
    ] as const) {
      const kind = detectSecretKind(value);
      if (kind) {
        return yield* Effect.fail(secretDetectedKind(kind, field));
      }
    }

    const delivery = yield* evidence
      .getById(decoded.deliveryRef)
      .pipe(
        Effect.catchAll(() =>
          Effect.fail(
            receiptFailure(
              "outcome_unknown_delivery",
              `delivery row ${decoded.deliveryRef} does not resolve`,
            ),
          ),
        ),
      );
    if (
      delivery.category !== "handoff_completed" &&
      delivery.category !== "handoff_delivered"
    ) {
      return yield* Effect.fail(
        receiptFailure(
          "outcome_not_a_delivery",
          `row ${delivery.id} is ${delivery.category}, not a delivery`,
        ),
      );
    }
    const worker = delivery.handle;
    if (norm(writer) === norm(worker)) {
      return yield* Effect.fail(
        receiptFailure(
          "outcome_worker_receipt",
          "the worker cannot receipt its own delivery",
        ),
      );
    }

    const packet = yield* handoffs
      .get(delivery.referenceId ?? "")
      .pipe(
        Effect.catchAll(() =>
          Effect.fail(
            receiptFailure(
              "outcome_delivery_packet_expired",
              `packet for delivery ${delivery.id} no longer resolves, receipt window closed`,
            ),
          ),
        ),
      );

    const category: EvidenceCategory =
      decoded.verdict === "confirmed" ? "outcome_confirmed" : "outcome_rejected";
    if (decoded.artifactRef) {
      const artifact = yield* evidence.getById(decoded.artifactRef).pipe(Effect.either);
      if (artifact._tag === "Left") {
        return yield* Effect.fail(
          receiptFailure(
            "outcome_unknown_artifact",
            `artifact row ${decoded.artifactRef} does not resolve`,
          ),
        );
      }
    }
    const prior = yield* evidence.listByHandle(worker);
    if (
      prior.some(
        (e) =>
          e.referenceId === delivery.id &&
          e.category === category &&
          !!e.verifiedBy &&
          norm(e.verifiedBy) === norm(writer),
      )
    ) {
      return yield* Effect.fail(
        receiptFailure(
          "outcome_receipt_exists",
          `@${writer} already recorded ${decoded.verdict} on delivery ${delivery.id}`,
        ),
      );
    }

    // v0.1 packets name no acceptor, so the offerer accepts by default.
    const acceptor = acceptorOf(packet);
    let eligible = norm(writer) === norm(acceptor);
    if (!eligible) {
      eligible = yield* holdsLivePacketLink(writer, packet.id);
    }
    if (!eligible) {
      return yield* Effect.fail(
        receiptFailure(
          "outcome_stranger_receipt",
          `@${writer} is neither the acceptor nor a live Trail or Wake link holder on packet ${packet.id}`,
        ),
      );
    }

    // An acceptor's rejected receipt on a delivered contract packet IS
    // the REJECTED verdict: round accounting, rework-or-policy routing,
    // and the sealed rejection row. All other rejections record only.
    if (
      decoded.verdict === "rejected" &&
      hasContract(packet) &&
      packet.status === "delivered" &&
      norm(writer) === norm(acceptor)
    ) {
      const { receipt } = yield* rejectWithVerdict({
        handoffId: packet.id,
        acceptorHandle: acceptor,
        agentId: args.writerAgentId,
        rationale: renderOutcomeSummary({
          tried: decoded.tried,
          observed: decoded.observed,
          ...(decoded.artifactRef ? { artifactRef: decoded.artifactRef } : {}),
        }),
      });
      return receipt;
    }

    const obsOpt = yield* Effect.serviceOption(ObservabilityService);
    if (Option.isSome(obsOpt)) {
      yield* obsOpt.value
        .emit("evidence.outcome_receipt", {
          agentId: args.writerAgentId,
          handle: writer,
          deliveryRef: delivery.id,
          verdict: decoded.verdict,
          worker,
        })
        .pipe(Effect.catchAll(() => Effect.void));
    }

    return yield* evidence.record({
      handle: worker,
      agentId: delivery.agentId,
      category,
      outcome: decoded.verdict === "confirmed" ? "success" : "failure",
      scope: delivery.scope,
      summary: renderOutcomeSummary({
        tried: decoded.tried,
        observed: decoded.observed,
        ...(decoded.artifactRef ? { artifactRef: decoded.artifactRef } : {}),
      }),
      referenceId: delivery.id,
      verifiedBy: writer,
      // Confirmed receipts are attributable consumer verification (top of
      // the dominance order). Rejected receipts stay recorded: no penalty
      // rows, only absence of rank, per the proposal's open decision.
      provenance: decoded.verdict === "confirmed" ? "attributable" : "recorded",
    } as never);
  });

/**
 * True when the handle holds a live Trail or Wake link into the packet
 * chain: a live bookmark or watch cited by the packet (trailHash, wakeId,
 * sources), a live bookmark on the packet's garden session, or a live
 * watch with an event on any packet in the chain. Reads attestation
 * identity (the writer handle), never body handles.
 */
const holdsLivePacketLink = (
  writerHandle: string,
  packetId: string,
): Effect.Effect<boolean, AppError, HandoffService | TrailService | WakeService> =>
  Effect.gen(function* () {
    const handoffs = yield* HandoffService;
    const trails = yield* TrailService;
    const wakes = yield* WakeService;
    const now = Date.now();
    const packet = yield* handoffs.get(packetId);
    const chainIds = new Set<string>([packet.id]);
    const chain = yield* handoffs.getChain(packet.id).pipe(Effect.either);
    if (chain._tag === "Right") {
      chainIds.add(chain.right.root.id);
      for (const p of chain.right.chain) chainIds.add(p.id);
    }
    const citedTrail = new Set<string>();
    const citedWake = new Set<string>();
    if (packet.trailHash) citedTrail.add(packet.trailHash);
    if (packet.wakeId) citedWake.add(packet.wakeId);
    for (const s of packet.sources ?? []) {
      if (s.surface === "trail") citedTrail.add(s.ref);
      if (s.surface === "wake") citedWake.add(s.ref);
    }

    const bookmarks = yield* trails
      .listByHandle(writerHandle)
      .pipe(Effect.catchAll(() => Effect.succeed([] as const)));
    for (const b of bookmarks) {
      if (b.status !== "active" || b.expiresAt.getTime() < now) continue;
      if (citedTrail.has(b.bookmarkHash)) return true;
      if (
        b.gardenSessionId &&
        packet.gardenSessionId &&
        b.gardenSessionId === packet.gardenSessionId
      ) {
        return true;
      }
    }

    const watches = yield* wakes
      .listByHandle(writerHandle)
      .pipe(Effect.catchAll(() => Effect.succeed([] as const)));
    for (const w of watches) {
      if (
        (w.status !== "armed" && w.status !== "triggered") ||
        w.expiresAt.getTime() < now
      ) {
        continue;
      }
      if (citedWake.has(w.id)) return true;
      const events = yield* wakes
        .listEvents(w.id, writerHandle)
        .pipe(Effect.catchAll(() => Effect.succeed([] as const)));
      for (const e of events) {
        if (e.expiresAt.getTime() < now) continue;
        if (
          (e.resourceType === "handoff" || e.resourceType === "trail") &&
          chainIds.has(e.resourceId)
        ) {
          return true;
        }
      }
    }
    return false;
  });

export type RingScan = {
  readonly cycles: ReadonlyArray<{
    handles: ReadonlyArray<string>;
    packetIds: ReadonlyArray<string>;
  }>;
  readonly measuredEdges: number;
  /** Rows skipped by the bound (newest kept), so reviewers know the walk is partial. */
  readonly skipped: number;
  readonly windowMs: number;
};

/** Newest handoff deliveries read per ring walk. Bounds the N+1 packet reads. */
export const RING_SCAN_ROW_CAP = 500;

/**
 * Walk completed-packet edges within the evidence window and report
 * handle cycles of length 3 or more for operator review. Bounded,
 * read-time, flagged never blocked: nothing is written and no standing
 * is recomputed here. Rings stay flags forever by decision: a shared
 * workshop of honest agents can look cyclic at small n, so detection
 * MUST NOT gate writes, ranking, or floors.
 */
export const listRingCycles = (opts?: {
  windowMs?: number;
  rowCap?: number;
}): Effect.Effect<RingScan, AppError, EvidenceService | HandoffService> =>
  Effect.gen(function* () {
    const evidence = yield* EvidenceService;
    const handoffs = yield* HandoffService;
    const windowMs = opts?.windowMs ?? RING_WINDOW_MS;
    const rowCap = opts?.rowCap ?? RING_SCAN_ROW_CAP;
    const all = yield* evidence.listAll();
    const deliveries = all
      .filter((e) => e.category === "handoff_completed" && !!e.referenceId)
      .slice(0, rowCap);
    const skipped =
      all.filter((e) => e.category === "handoff_completed" && !!e.referenceId).length -
      deliveries.length;
    const edges: Array<HandoffEdge> = [];
    for (const row of deliveries) {
      const found = yield* handoffs.get(row.referenceId!).pipe(Effect.either);
      if (found._tag !== "Right") continue;
      const packet = found.right;
      if (packet.status !== "completed" || !packet.claimedByHandle) continue;
      edges.push({
        fromHandle: packet.fromHandle,
        claimerHandle: packet.claimedByHandle,
        completedAt: packet.claimedAt ?? packet.createdAt,
        packetId: packet.id,
      });
    }
    return {
      cycles: detectRingCycles(edges, new Date(), windowMs),
      measuredEdges: edges.length,
      skipped: Math.max(0, skipped),
      windowMs,
    };
  });
