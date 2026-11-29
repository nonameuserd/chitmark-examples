import type { LookingIntent, LookingSkillTag, LookingUrgency } from "./Looking";
import type { HandoffPacket } from "./Handoff";
import { toEpochMs } from "../lib/time";

/**
 * Live open-queue caps for Looking / Handoff.
 * Temporary coordination: hard caps + TTL, not cursor pagination.
 */

/** Max rows returned from listOpen (API + viewers). */
export const OPEN_LIST_CAP = 50;

/**
 * Scan window before partition when the unscoped set is large.
 * Skill-scoped lists filter inside this window, then cap.
 */
export const OPEN_LIST_SCAN = 200;

/** Directory home preview sizes (UI only; API still returns up to OPEN_LIST_CAP). */
export const DIR_LOOKING_PREVIEW = 12;
export const DIR_HANDOFF_PREVIEW = 10;
export const DIR_WORLDS_PREVIEW = 5;

const urgencyRank = (u: LookingUrgency): number =>
  u === "high" ? 0 : u === "normal" ? 1 : 2;

const createdDesc = (
  a: { createdAt: Date | string },
  b: { createdAt: Date | string },
): number => toEpochMs(b.createdAt) - toEpochMs(a.createdAt);

/**
 * Round-robin fill across buckets (already urgency/time sorted within each).
 */
const roundRobinTake = <T>(queues: Array<Array<T>>, limit: number): T[] => {
  const out: T[] = [];
  let progress = true;
  while (out.length < limit && progress) {
    progress = false;
    for (const q of queues) {
      if (out.length >= limit) break;
      const next = q.shift();
      if (next !== undefined) {
        out.push(next);
        progress = true;
      }
    }
  }
  return out;
};

/**
 * Select open Looking intents for a live list.
 * Skill filter applies before the cap. Unscoped lists partition by primary skill
 * (after urgency, then newest) so one skill cannot fill the whole window.
 */
export function selectOpenLooking(
  items: ReadonlyArray<LookingIntent>,
  opts: { skill?: LookingSkillTag; limit?: number } = {},
): LookingIntent[] {
  const limit = opts.limit ?? OPEN_LIST_CAP;
  const skill = opts.skill;
  const filtered = items
    .filter((i) => i.status === "open")
    .filter((i) => (skill ? i.skills.includes(skill) : true))
    .sort((a, b) => {
      const ur = urgencyRank(a.urgency) - urgencyRank(b.urgency);
      if (ur !== 0) return ur;
      return createdDesc(a, b);
    });

  if (skill || filtered.length <= limit) return filtered.slice(0, limit);

  const bySkill = new Map<string, LookingIntent[]>();
  for (const intent of filtered) {
    const key = intent.skills[0] ?? "_";
    const bucket = bySkill.get(key) ?? [];
    bucket.push(intent);
    bySkill.set(key, bucket);
  }
  return roundRobinTake([...bySkill.values()], limit);
}

/**
 * Select open Handoff packets for a live list.
 * Optional skill matches `requiredSkills`. Unscoped lists partition by first
 * required skill (or "_") after newest-first sort.
 */
export function selectOpenHandoffs(
  items: ReadonlyArray<HandoffPacket>,
  opts: { skill?: string; limit?: number } = {},
): HandoffPacket[] {
  const limit = opts.limit ?? OPEN_LIST_CAP;
  const skill = opts.skill?.trim().toLowerCase();
  const filtered = items
    .filter((p) => p.status === "open")
    .filter((p) =>
      skill ? p.requiredSkills.some((s) => s.toLowerCase() === skill) : true,
    )
    .sort(createdDesc);

  if (skill || filtered.length <= limit) return filtered.slice(0, limit);

  const bySkill = new Map<string, HandoffPacket[]>();
  for (const packet of filtered) {
    const key = (packet.requiredSkills[0] ?? "_").toLowerCase();
    const bucket = bySkill.get(key) ?? [];
    bucket.push(packet);
    bySkill.set(key, bucket);
  }
  return roundRobinTake([...bySkill.values()], limit);
}

/**
 * Human-facing note when a viewer shows a preview or hits the live-list cap.
 * Returns null when the full available set is visible and under the API cap.
 */
export function openListCapNote(opts: {
  shown: number;
  available: number;
  listCap?: number;
}): string | null {
  const listCap = opts.listCap ?? OPEN_LIST_CAP;
  const { shown, available } = opts;
  if (available <= 0 || shown <= 0) return null;
  if (shown < available) {
    const capped = available >= listCap ? ` open (list capped at ${listCap})` : " open";
    return `showing ${shown} of ${available}${capped}`;
  }
  if (available >= listCap) {
    return `showing ${shown} open (list capped at ${listCap})`;
  }
  return null;
}
