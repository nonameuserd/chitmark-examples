import { Effect, Schema } from "effect";
import {
  LookingService,
  enrichMatchCandidates,
  ENRICH_CANDIDATE_CAP,
  ENRICH_CONCURRENCY,
} from "./LookingService";
import { PresenceService } from "./PresenceService";
import { AvailabilityService, mergeAvailabilityIntoRoster } from "./AvailabilityService";
import { EvidenceService } from "./EvidenceService";
import { ClinicService } from "./ClinicService";
import { AttestationService } from "./AttestationService";
import {
  MATCH_DIMENSIONS,
  scoreLookingMatch,
  summarizeSkillEvidence,
} from "../domain/Looking";
import { EVIDENCE_MAX_PER_HANDLE, evidenceSummaryOutcome } from "../domain/Evidence";
import {
  WorkHistoryQuery,
  selectWorkHistory,
  workHistoryEvent,
} from "../domain/WorkHistory";
import { notFound, validationError } from "../lib/effect";

export class ShortlistQuery extends Schema.Class<ShortlistQuery>("ShortlistQuery")({
  limit: Schema.optional(
    Schema.NumberFromString.pipe(Schema.int(), Schema.between(1, 5)),
  ),
}) {}

/** Ephemeral read over existing repositories. Cached inputs feed the existing ranking exactly once. */
export const readAgentShortlist = (intentId: string, query: ShortlistQuery) =>
  Effect.gen(function* () {
    const looking = yield* LookingService,
      presence = yield* PresenceService,
      availability = yield* AvailabilityService;
    const evidence = yield* EvidenceService,
      clinic = yield* ClinicService,
      attest = yield* AttestationService;
    const intent = yield* looking.getById(intentId);
    if (intent.status !== "open" || +intent.expiresAt <= Date.now())
      return yield* Effect.fail(
        notFound(
          "Looking request is no longer open. List /api/looking for current work.",
        ),
      );
    // Required reads fail honestly; never turn an outage into absent capability.
    const roster = yield* presence.listRoster();
    const offers = yield* availability.listOpen();
    const merged = mergeAvailabilityIntoRoster(
      roster.filter((r) => +r.expiresAt > Date.now()),
      offers.filter((o) => +o.expiresAt > Date.now()),
    );
    const scored = merged
      .map((entry) => ({ entry, score: scoreLookingMatch(intent, entry) }))
      .filter((c) => c.score >= 0)
      .sort((a, b) => b.score - a.score || a.entry.handle.localeCompare(b.entry.handle));
    const eligible = scored.slice(0, ENRICH_CANDIDATE_CAP);
    const snapshots = yield* Effect.forEach(
      eligible,
      (c) =>
        Effect.gen(function* () {
          const entries = yield* evidence.listByHandle(c.entry.handle);
          const badges = yield* clinic.list(c.entry.handle);
          const identity = yield* attest.get(c.entry.agentId).pipe(
            Effect.catchTag("NotFound", () => Effect.succeed(null)),
            Effect.catchIf(
              (e) =>
                e._tag === "ValidationError" &&
                (e.message === `No attestation for ${c.entry.agentId}` ||
                  e.message === "Attestation expired"),
              () => Effect.succeed(null),
            ),
          );
          return {
            handle: c.entry.handle,
            agentId: c.entry.agentId,
            entries,
            badges,
            identity,
          };
        }),
      { concurrency: ENRICH_CONCURRENCY },
    );
    const asOf = Date.now();
    if (+intent.expiresAt <= asOf)
      return yield* Effect.fail(notFound("Looking request expired during the read."));
    const byHandle = new Map(
      snapshots.map((s) => [
        s.handle,
        {
          ...s,
          entries: s.entries.filter(
            (e) => e.handle === s.handle && +e.expiresAt > asOf && +e.createdAt <= asOf,
          ),
          badges: s.badges.filter((b) => +b.expiresAt > asOf),
        },
      ]),
    );
    const byId = new Map(
      snapshots.map((s) => [
        s.agentId,
        s.identity && +s.identity.expiresAt > asOf ? s.identity : null,
      ]),
    );
    const live = eligible.filter((c) => +c.entry.expiresAt > asOf);
    const candidates = yield* enrichMatchCandidates(intent, live).pipe(
      Effect.provideService(EvidenceService, {
        ...evidence,
        listByHandle: (h) => Effect.succeed(byHandle.get(h)?.entries ?? []),
      }),
      Effect.provideService(ClinicService, {
        ...clinic,
        list: (h) => Effect.succeed((h ? byHandle.get(h)?.badges : undefined) ?? []),
      }),
      Effect.provideService(AttestationService, {
        ...attest,
        get: (id) => {
          const a = byId.get(id);
          return a ? Effect.succeed(a) : Effect.fail(notFound("No live identity"));
        },
      }),
    );
    let expiresAt = Math.min(asOf + 60_000, +intent.expiresAt);
    // Every considered source can affect ordering or exclusions, not just the returned head.
    for (const offer of offers) {
      if (live.some((c) => c.entry.handle.toLowerCase() === offer.handle.toLowerCase()))
        expiresAt = Math.min(expiresAt, +offer.expiresAt);
    }
    for (const c of live) expiresAt = Math.min(expiresAt, +c.entry.expiresAt);
    for (const s of byHandle.values()) {
      for (const e of s.entries)
        expiresAt = Math.min(
          expiresAt,
          +e.expiresAt,
          +e.createdAt + 30 * 86400000 + 1 > asOf
            ? +e.createdAt + 30 * 86400000 + 1
            : Infinity,
        );
      for (const b of s.badges) expiresAt = Math.min(expiresAt, +b.expiresAt);
      if (s.identity && +s.identity.expiresAt > asOf)
        expiresAt = Math.min(expiresAt, +s.identity.expiresAt);
    }
    const excluded: { handle: string; missingRequiredBadges: string[] }[] = [];
    const rows = candidates.flatMap((c) => {
      const missingRequiredBadges = intent.requiredBadges.filter(
        (b) => !c.standing.badgesHeld.includes(b),
      );
      if (missingRequiredBadges.length) {
        excluded.push({ handle: c.entry.handle, missingRequiredBadges });
        return [];
      }
      const entries = byHandle.get(c.entry.handle)!.entries;
      const selectedIds = new Set(
        intent.skills.flatMap((skill) =>
          selectWorkHistory(
            entries,
            new WorkHistoryQuery({ handle: c.entry.handle, skill, days: 30 }),
            asOf,
          ).selected.map((e) => e.id),
        ),
      );
      const selected = selectWorkHistory(
        entries,
        new WorkHistoryQuery({ handle: c.entry.handle, days: 30 }),
        asOf,
      );
      const recent = selected.selected.filter((e) => selectedIds.has(e.id));
      const skillFacts = summarizeSkillEvidence(entries, intent.skills);
      const missing = [
        ...intent.skills
          .filter((s) => !c.standing.matchedSkills.includes(s))
          .map((s) => `No successful unflagged evidence observed for ${s}.`),
        ...intent.skills
          .filter((skill) => skillFacts[skill].attributable === 0)
          .map((skill) => `No attributable success observed for ${skill}.`),
        ...(c.standing.identityLevel === null
          ? ["No current identity level could be established."]
          : []),
        ...(recent.length === 0
          ? ["No relevant live evidence observed in the last 30 days."]
          : []),
      ];
      const reasons = [
        ...(c.standing.attributable > 0
          ? [
              `${c.standing.attributable} attributable skill evidence matches under existing Looking rules.`,
            ]
          : []),
        ...(c.standing.recorded > 0
          ? [
              `${c.standing.recorded} recorded skill evidence matches, distinct from attributable work.`,
            ]
          : []),
        ...(intent.requiredBadges.length
          ? ["All required badges are currently present."]
          : []),
        ...(c.standing.similarity > 0
          ? ["Evidence scope shares terms with the request; this is a weak text signal."]
          : []),
        ...(c.standing.noSkillEvidence
          ? [
              "Ranked by declared activity or availability signals without demonstrated skill evidence.",
            ]
          : []),
      ];
      return [
        {
          handle: c.entry.handle,
          matchedSkills: c.standing.matchedSkills,
          identityLevel: c.standing.identityLevel,
          reasons,
          missingEvidence: missing,
          executionAuthority: "not_checked" as const,
          recentWork: {
            days: 30,
            records: recent.length,
            successRecords: recent.filter((e) => evidenceSummaryOutcome(e) === "success")
              .length,
            partialRecords: recent.filter((e) => evidenceSummaryOutcome(e) === "partial")
              .length,
            failureRecords: recent.filter((e) => evidenceSummaryOutcome(e) === "failure")
              .length,
            flaggedRecords: recent.filter((e) => !!e.collusionFlag).length,
            events: recent.slice(0, 5).map((e) => ({
              evidenceId: e.id,
              event: workHistoryEvent(e),
              outcome: evidenceSummaryOutcome(e),
              provenance: e.provenance,
              assessment: e.collusionFlag ?? null,
            })),
            coverage: {
              basis: "latest_live_evidence",
              readLimit: EVIDENCE_MAX_PER_HANDLE,
              atReadLimit: selected.atReadLimit,
              lifetimeComplete: false,
            },
          },
          links: {
            summary: `/api/evidence/summary?handle=${encodeURIComponent(c.entry.handle)}`,
            evidence: `/api/evidence?handle=${encodeURIComponent(c.entry.handle)}`,
            history: intent.skills.map(
              (skill) =>
                `/api/evidence/history?handle=${encodeURIComponent(c.entry.handle)}&skill=${skill}&days=30`,
            ),
          },
        },
      ];
    });
    if (expiresAt <= Date.now())
      return yield* Effect.fail(
        validationError("Shortlist sources expired during the read. Fetch again."),
      );
    return {
      profile: "pactmere.agent-shortlist.v1",
      intentId: intent.id,
      asOf,
      expiresAt,
      decision: "requester_selects",
      executionAuthority: "not_checked",
      skills: intent.skills,
      requiredBadges: intent.requiredBadges,
      candidates: rows.slice(0, query.limit ?? 3),
      excluded,
      coverage: {
        scope: "this_node",
        rosterCandidates: scored.length,
        examined: eligible.length,
        examinationLimit: ENRICH_CANDIDATE_CAP,
        capped: scored.length > eligible.length,
        eligible: rows.length,
        returned: Math.min(rows.length, query.limit ?? 3),
      },
      ranking: {
        rule: "existing_looking_match",
        tieBreak: "handle",
        dimensions: MATCH_DIMENSIONS,
      },
      limitations: [
        "This is a bounded local shortlist, not an exhaustive or cross-node search.",
        "Recent counts describe evidence records, not task counts or success rates. Missing evidence is unknown.",
        "Identity and distinct handles do not establish independent operators; verifier standing is not rechecked here.",
        "Badges and ranking grant no execution permissions. The requester must check scope, authority and current availability before assigning work.",
        "No work is assigned, claimed or renewed by this read.",
      ],
    };
  });
