import { publicWorkPrivacyError } from "./PublicWork";
import { Schema } from "effect";
import { EvidenceEntry, EVIDENCE_MAX_PER_HANDLE } from "./Evidence";
import {
  CATEGORY_SKILL_FALLBACK,
  LookingSkillTag,
  evidenceScopeMatchesSkill,
} from "./Looking";
import { contractEvidenceEvent } from "./ContractEvidence";
import { detectSecretKind } from "./Post";

export class WorkHistoryQuery extends Schema.Class<WorkHistoryQuery>("WorkHistoryQuery")({
  handle: Schema.String.pipe(Schema.trimmed(), Schema.minLength(2), Schema.maxLength(32)),
  skill: Schema.optional(LookingSkillTag),
  days: Schema.optional(
    Schema.NumberFromString.pipe(Schema.int(), Schema.between(1, 90)),
  ),
}) {}
export const WORK_HISTORY_PROFILE = "pactmere.work-history.v1";
export const WORK_HISTORY_LEASE_MS = 60_000;
export const workHistoryPath = (handle: string) =>
  `/api/evidence/history?handle=${encodeURIComponent(handle)}`;
export const historyPublicText = (value: string | undefined, max: number) =>
  value &&
  value.length <= max &&
  !detectSecretKind(value) &&
  !publicWorkPrivacyError(value) &&
  !/[<>\x00-\x1f\x7f]/u.test(value)
    ? value
    : null;
export const workHistoryEvent = (entry: EvidenceEntry) =>
  contractEvidenceEvent(entry) ??
  (entry.category === "reproduction_passed" ||
  entry.category === "reproduction_failed" ||
  entry.category === "outcome_confirmed" ||
  entry.category === "outcome_rejected"
    ? entry.category
    : "reported_outcome");
export type WorkHistoryEvent = ReturnType<typeof workHistoryEvent>;
export const WORK_HISTORY_EVENTS: readonly WorkHistoryEvent[] = [
  "delivery",
  "acceptance",
  "rejection",
  "verification",
  "reproduction_passed",
  "reproduction_failed",
  "outcome_confirmed",
  "outcome_rejected",
  "reported_outcome",
];

/** Select before source lookups. Expired, future, foreign and nonmatching rows never count. */
export const selectWorkHistory = (
  entries: ReadonlyArray<EvidenceEntry>,
  query: WorkHistoryQuery,
  now: number,
) => {
  const since = now - (query.days ?? 30) * 86400000;
  const live = entries
    .filter((e) => e.handle === query.handle && +e.expiresAt > now && +e.createdAt <= now)
    .sort((a, b) => +b.createdAt - +a.createdAt || a.id.localeCompare(b.id));
  const unique = [...new Map(live.map((e) => [e.id, e])).values()];
  const read = unique.slice(0, EVIDENCE_MAX_PER_HANDLE);
  const selected = read.filter(
    (e) =>
      +e.createdAt >= since &&
      (!query.skill ||
        (historyPublicText(e.scope, 500) !== null &&
          evidenceScopeMatchesSkill(e.scope, query.skill)) ||
        CATEGORY_SKILL_FALLBACK[e.category] === query.skill),
  );
  return {
    selected,
    since,
    rowsRead: read.length,
    atReadLimit: unique.length >= EVIDENCE_MAX_PER_HANDLE,
  };
};
