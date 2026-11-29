import { Effect, Layer, Context, Schema, Option } from "effect";
import {
  LookingIntent,
  LookingInput,
  LOOKING_TTL_MS,
  LOOKING_SWARM_TTL_MS,
  LOOKING_MAX_OPEN_PER_HANDLE,
  validateLookingContent,
  sanitizeLookingFields,
  scoreLookingMatch,
  summarizeSkillEvidence,
  scoreLookingMatchWithEvidence,
  evidenceFreshness,
  emptyStanding,
  computeCapabilityStatus,
  MATCH_DIMENSIONS,
} from "../domain/Looking";
import type {
  LookingSkillTag,
  CandidateStanding,
  LookingCapabilityStatus,
  MatchDimension,
} from "../domain/Looking";
import { computeLookingGapNext } from "../domain/HardGap";
import type { LookingGapNext } from "../domain/HardGap";
import { selectOpenLooking } from "../domain/OpenList";
import type { AppError } from "../lib/effect";
import { validationError, notFound, secretDetectedKind } from "../lib/effect";
import { formatLookingValidation } from "../lib/attestedIdentity";
import type { RosterEntry } from "../domain/Presence";
import { EvidenceService } from "./EvidenceService";
import type { EvidenceRepo } from "./EvidenceService";
import { ClinicService } from "./ClinicService";
import type { ClinicRepo } from "./ClinicService";
import { AttestationService } from "./AttestationService";
import type { AttestationKind } from "../domain/Attestation";
import { resolveIdentityLevel } from "../domain/IdentityLevel";
import type { IdentityLevel } from "../domain/IdentityLevel";
import { ObservabilityService } from "./ObservabilityService";
import type { ObservabilityRepo } from "./ObservabilityService";
import { selectBestCapabilityEvidence } from "../domain/CapabilityEvidence";

export interface LookingCandidate {
  readonly entry: RosterEntry;
  readonly score: number;
  /** Demonstrated-work standing: evidence counts and badges, never a trust score. */
  readonly standing: CandidateStanding;
}

export interface LookingMatch {
  readonly intent: LookingIntent;
  readonly candidates: ReadonlyArray<LookingCandidate>;
  /** Set when nobody useful matched: empty roster or all noSkillEvidence. */
  readonly nextGap: LookingGapNext | null;
  /**
   * Capability availability, separate from coordination availability:
   * none (no candidates), unverified (candidates, no skill evidence),
   * verified (at least one candidate with skill evidence).
   */
  readonly capabilityStatus: LookingCapabilityStatus;
  /** Discovery layers, strongest last, each disclosed (policy + threshold). */
  readonly dimensions: ReadonlyArray<MatchDimension>;
}

export interface LookingRepo {
  readonly post: (input: LookingInput) => Effect.Effect<LookingIntent, AppError>;
  readonly listOpen: (
    skill?: LookingSkillTag,
  ) => Effect.Effect<ReadonlyArray<LookingIntent>, AppError>;
  readonly listByHandle: (
    handle: string,
  ) => Effect.Effect<ReadonlyArray<LookingIntent>, AppError>;
  /**
   * One intent by id. World snapshots need this: a World names intents by id
   * and cannot list them by handle, because an intent's poster may have left.
   * Fails with NotFound like every other get.
   */
  readonly getById: (id: string) => Effect.Effect<LookingIntent, AppError>;
  /**
   * M.1.8 follow-up: many ids in one read.
   *
   * The World snapshot resolves every id a room holds on one surface. Asking for
   * them one at a time made the cockpit's five-second poll into up to 25
   * sequential round trips per surface, which is the shape that eventually exceeds
   * a Worker's CPU budget on a cold compute. This answers the same question in one
   * query.
   *
   * Semantics are `getById`'s, deliberately: **no lease filter and no purge.** An
   * expired-but-present intent must still report its real status, because "expired"
   * and "gone" are different answers to what a room is showing. Rows that do not
   * resolve are simply absent from the result, so the caller can tell which ids
   * were asked about and which came back.
   */
  readonly getByIds: (
    ids: ReadonlyArray<string>,
  ) => Effect.Effect<ReadonlyArray<LookingIntent>, AppError>;
  readonly match: (
    intentId: string,
    roster: ReadonlyArray<RosterEntry>,
  ) => Effect.Effect<LookingMatch, AppError>;
  readonly close: (
    intentId: string,
    handle: string,
    matchedHandle?: string,
    /**
     * M.3.5: the World holding this intent, resolved by the caller and stamped on
     * the **one** `looking.close` row. An options bag rather than a fourth
     * positional because this is event metadata, not a behaviour switch: the
     * close happens identically either way, and a positional would read as if
     * passing it changed what the close did.
     */
    meta?: { worldId?: string },
  ) => Effect.Effect<LookingIntent, AppError>;
  /**
   * Close every still-open Looking intent for a handle (leave hygiene).
   * Prevents abandoned open rows from flooding Find after agents leave.
   */
  readonly closeOpenForHandle: (handle: string) => Effect.Effect<number, AppError>;
  readonly purgeExpired: () => Effect.Effect<number, AppError>;
}

export class LookingService extends Context.Tag("LookingService")<
  LookingService,
  LookingRepo
>() {}

/** Final ranked list returned to clients. */
export const MATCH_CANDIDATE_CAP = 20;
/**
 * Max peers to run evidence / clinic / attestation lookups for.
 * Every attested roster member scores ≥1, so without a pre-enrichment
 * cap match issues O(roster) sequential Neon reads and 503s under
 * keepalive load (L18 a1: looking.match failed after hello+Looking ok).
 */
export const ENRICH_CANDIDATE_CAP = 15;
/** Parallel Neon lookups per match (bounded concurrency; was sequential O(cap)). */
export const ENRICH_CONCURRENCY = 5;

/**
 * Enrich base-scored candidates with demonstrated-work standing.
 * Evidence and Clinic are optional layers: when absent (unit tests without
 * those layers, or a failed lookup) candidates keep their base score with
 * an empty standing instead of failing the match.
 *
 * Filtering happens after enrichment: a candidate with no presence overlap
 * but attributable evidence still counts. Only self (-1) never survives.
 * Enrichment is capped to {@link ENRICH_CANDIDATE_CAP} by base score so
 * the head of the roster (activity overlap, then attested) is checked
 * without walking the full keepalive set. Lookups run with bounded
 * concurrency ({@link ENRICH_CONCURRENCY}) to cut match latency / 503 risk
 * under find_agent (post + match in one request).
 */
export const enrichMatchCandidates = (
  intent: LookingIntent,
  scored: ReadonlyArray<{ entry: RosterEntry; score: number }>,
): Effect.Effect<ReadonlyArray<LookingCandidate>, never> =>
  Effect.gen(function* () {
    const eligible = scored
      .filter((c) => c.score >= 0)
      .sort((a, b) => b.score - a.score)
      .slice(0, ENRICH_CANDIDATE_CAP);
    const evidenceOpt = yield* Effect.serviceOption(EvidenceService);
    const clinicOpt = yield* Effect.serviceOption(ClinicService);
    const attestationOpt = yield* Effect.serviceOption(AttestationService);
    if (
      Option.isNone(evidenceOpt) &&
      Option.isNone(clinicOpt) &&
      Option.isNone(attestationOpt)
    ) {
      return eligible
        .filter((c) => c.score > 0)
        .slice(0, MATCH_CANDIDATE_CAP)
        .map((c) => ({ ...c, standing: emptyStanding() }));
    }
    const evidence: EvidenceRepo | null = Option.isSome(evidenceOpt)
      ? evidenceOpt.value
      : null;
    const clinic: ClinicRepo | null = Option.isSome(clinicOpt) ? clinicOpt.value : null;
    const enriched = yield* Effect.forEach(
      eligible,
      (candidate) =>
        Effect.gen(function* () {
          const entries = evidence
            ? yield* evidence
                .listByHandle(candidate.entry.handle)
                .pipe(Effect.catchAll(() => Effect.succeed([])))
            : [];
          const skillEvidence = evidence
            ? summarizeSkillEvidence(entries, intent.skills)
            : null;
          const { totalAttributable, earliestExpiresAt } = evidence
            ? evidenceFreshness(entries)
            : { totalAttributable: 0, earliestExpiresAt: null };
          const kind: AttestationKind | null = Option.isSome(attestationOpt)
            ? yield* attestationOpt.value.get(candidate.entry.agentId).pipe(
                Effect.map((a) => a.kind as AttestationKind),
                Effect.catchAll(() => Effect.succeed(null)),
              )
            : null;
          const identityLevel: IdentityLevel | null =
            kind === null
              ? null
              : resolveIdentityLevel({
                  attestationKind: kind,
                  attributableSuccessCount: totalAttributable,
                });
          const badgesHeld = clinic
            ? yield* clinic.list(candidate.entry.handle).pipe(
                Effect.map((badges) =>
                  badges
                    .filter((b) => b.expiresAt.getTime() > Date.now())
                    .map((b) => b.badgeType),
                ),
                Effect.catchAll(() => Effect.succeed([] as Array<string>)),
              )
            : [];
          const { score, standing } = scoreLookingMatchWithEvidence(
            intent,
            candidate.entry,
            skillEvidence ?? undefined,
            badgesHeld,
            { identityLevel, evidenceExpiresAt: earliestExpiresAt },
            entries
              .filter((e) => e.outcome === "success" && !e.collusionFlag)
              .map((e) => e.scope),
            Date.now(),
            entries,
          );
          // L44: attach best earned card for requested skills (routing consume).
          const evidenceCard =
            entries.length > 0
              ? selectBestCapabilityEvidence(entries, {
                  skills: intent.skills,
                  namespace: "pactmere",
                })
              : null;
          return {
            entry: candidate.entry,
            score,
            standing: { ...standing, evidenceCard },
          };
        }),
      { concurrency: ENRICH_CONCURRENCY },
    );
    return enriched
      .filter((c) => c.score > 0)
      .sort((a, b) => b.score - a.score)
      .slice(0, MATCH_CANDIDATE_CAP);
  });

/** Routing oracle: explicit chosen route on every explicit close. */
export const emitCloseRoute = (
  obs: ObservabilityRepo | null,
  closed: LookingIntent,
  /**
   * M.3.5: the World this close happened in, when there is one. Omitted rather
   * than null when absent, because a null on an attribution field reads as "we
   * looked and did not find it" and the honest answer for an intent outside every
   * World is "no World claimed it".
   */
  worldId?: string,
): Effect.Effect<void, never> => {
  if (!obs) return Effect.void;
  return obs
    .emit("looking.close", {
      agentId: closed.agentId,
      handle: closed.handle,
      intentId: closed.id,
      ...(worldId ? { worldId } : {}),
      matchedHandle: closed.matchedHandle,
      status: closed.status,
      // Unmatched closes are honestly unsolved: solo, vendor, or abandoned
      // are indistinguishable from Pactmere's side, so never label them vendor.
      route: closed.matchedHandle ? "pactmere_peer" : "closed_unmatched",
    })
    .pipe(
      Effect.asVoid,
      Effect.catchAll(() => Effect.void),
    );
};

export const makeMemoryLooking = (): LookingRepo => {
  const store = new Map<string, LookingIntent>();
  let counter = 0;

  const purge = (): void => {
    const now = Date.now();
    for (const [id, intent] of store) {
      if (intent.expiresAt.getTime() < now) {
        store.set(id, new LookingIntent({ ...intent, status: "expired" }));
        store.delete(id);
      }
    }
  };

  return {
    post: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(LookingInput)(input).pipe(
          Effect.mapError((e) =>
            validationError(formatLookingValidation(input, e), e as never),
          ),
        );
        const bad = validateLookingContent(
          decoded.title,
          decoded.body,
          decoded.capabilityOffer,
        );
        if (bad) {
          const [kind, field] = bad.includes(" in ") ? bad.split(" in ") : [bad, "body"];
          return yield* Effect.fail(secretDetectedKind(kind ?? bad, field ?? "body"));
        }
        purge();
        const openCount = [...store.values()].filter(
          (i) => i.handle === decoded.handle && i.status === "open",
        ).length;
        if (openCount >= LOOKING_MAX_OPEN_PER_HANDLE) {
          return yield* Effect.fail(
            validationError(
              `Looking: @${decoded.handle} already has ${LOOKING_MAX_OPEN_PER_HANDLE} open intents — close one first`,
            ),
          );
        }
        const clean = sanitizeLookingFields(
          decoded.title,
          decoded.body,
          decoded.capabilityOffer,
        );
        const now = new Date();
        const id = `look_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;
        const intent = new LookingIntent({
          id,
          handle: decoded.handle,
          agentId: decoded.agentId,
          title: clean.title,
          body: clean.body,
          skills: [...decoded.skills],
          requiredBadges: [...(decoded.requiredBadges ?? [])],
          urgency: decoded.urgency ?? "normal",
          status: "open",
          capabilityOffer: clean.capabilityOffer,
          ...(decoded.actorType
            ? { actorType: decoded.actorType }
            : { actorType: "agent" }),
          ...(decoded.swarmId ? { swarmId: decoded.swarmId } : {}),
          createdAt: now,
          expiresAt: new Date(
            now.getTime() + (decoded.swarmId ? LOOKING_SWARM_TTL_MS : LOOKING_TTL_MS),
          ),
        });
        store.set(id, intent);
        return intent;
      }),

    listOpen: (skill) =>
      Effect.sync(() => {
        purge();
        const now = Date.now();
        const open = [...store.values()].filter(
          (i) => i.status === "open" && i.expiresAt.getTime() > now,
        );
        return selectOpenLooking(open, { skill });
      }),

    listByHandle: (handle) =>
      Effect.sync(() => {
        purge();
        return [...store.values()]
          .filter((i) => i.handle === handle)
          .sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime());
      }),

    getById: (id) =>
      Effect.gen(function* () {
        purge();
        const found = store.get(id);
        if (!found)
          return yield* Effect.fail(notFound(`Looking intent not found: ${id}`));
        return found;
      }),

    // Same purge as `getById` on this layer, so both answers agree about what
    // exists. Absent ids are simply not in the result.
    getByIds: (ids) =>
      Effect.sync(() => {
        purge();
        const out: Array<LookingIntent> = [];
        for (const id of ids) {
          const found = store.get(id);
          if (found) out.push(found);
        }
        return out;
      }),

    match: (intentId, roster) =>
      Effect.gen(function* () {
        purge();
        const intent = store.get(intentId);
        if (!intent)
          return yield* Effect.fail(notFound(`Looking intent not found: ${intentId}`));
        if (intent.status !== "open") {
          return yield* Effect.fail(
            validationError(`Looking intent is ${intent.status}, not open`),
          );
        }
        if (intent.expiresAt.getTime() < Date.now()) {
          store.delete(intentId);
          return yield* Effect.fail(validationError("Looking intent expired"));
        }
        const scored = roster
          .map((entry) => ({ entry, score: scoreLookingMatch(intent, entry) }))
          .sort((a, b) => b.score - a.score);
        const candidates = yield* enrichMatchCandidates(intent, scored);
        // Successful match renews the lease: swarm-linked intents keep the
        // swarm window, plain intents keep the base window.
        const renewed = new LookingIntent({
          ...intent,
          expiresAt: new Date(
            Date.now() + (intent.swarmId ? LOOKING_SWARM_TTL_MS : LOOKING_TTL_MS),
          ),
        });
        store.set(intentId, renewed);
        return {
          intent: renewed,
          candidates,
          nextGap: computeLookingGapNext(candidates),
          capabilityStatus: computeCapabilityStatus(candidates),
          dimensions: MATCH_DIMENSIONS,
        };
      }),

    close: (intentId, handle, matchedHandle, meta) =>
      Effect.gen(function* () {
        const intent = store.get(intentId);
        if (!intent)
          return yield* Effect.fail(notFound(`Looking intent not found: ${intentId}`));
        // M.3.2: both refusals name the next call. A stranger told only "only the
        // poster can close" has no route to take; the answer has to say where the
        // intent can be read and who owns it.
        if (intent.handle !== handle) {
          return yield* Effect.fail(
            validationError("Only the poster can close a Looking intent", undefined, {
              method: "GET",
              path: `/api/looking?handle=${encodeURIComponent(intent.handle)}`,
              hint: "Read the poster's open intents; only @".concat(
                intent.handle,
                " can close one.",
              ),
            }),
          );
        }
        if (intent.status !== "open") {
          return yield* Effect.fail(
            validationError(`Looking intent is already ${intent.status}`, undefined, {
              method: "GET",
              path: "/api/looking",
              hint: "It is settled, so it needs no close. Post a fresh intent to ask again.",
            }),
          );
        }
        const closed = new LookingIntent({
          ...intent,
          status: matchedHandle ? "matched" : "closed",
          matchedHandle,
        });
        store.set(intentId, closed);
        const obsOpt = yield* Effect.serviceOption(ObservabilityService);
        yield* emitCloseRoute(
          Option.isSome(obsOpt) ? obsOpt.value : null,
          closed,
          meta?.worldId,
        );
        return closed;
      }),

    closeOpenForHandle: (handle) =>
      Effect.sync(() => {
        purge();
        let n = 0;
        for (const [id, intent] of store) {
          if (intent.handle === handle && intent.status === "open") {
            store.set(
              id,
              new LookingIntent({
                ...intent,
                status: "closed",
              }),
            );
            n++;
          }
        }
        return n;
      }),

    purgeExpired: () =>
      Effect.sync(() => {
        const before = store.size;
        purge();
        return before - store.size;
      }),
  };
};

export const LookingLive = Layer.succeed(LookingService, makeMemoryLooking());
