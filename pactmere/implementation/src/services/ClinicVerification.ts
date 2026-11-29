import { Context, Effect } from "effect";
import {
  ClinicBadge,
  CLINIC_POLICY,
  CLINIC_BADGE_TTL_MS,
  type ClinicCheckInput,
} from "../domain/Clinic";
import { validationError, type AppError } from "../lib/effect";

export { CLINIC_POLICY } from "../domain/Clinic";
export const NETWORK_CLEAN_WINDOW_MS = 24 * 60 * 60 * 1000;
const WEEK = 7 * NETWORK_CLEAN_WINDOW_MS;

/** Only server-owned readers supply these facts. Never accept them in a request. */
export interface ClinicFacts {
  bound: boolean;
  credential?: { id: string; verified: boolean; issuedAt: Date; expiresAt: Date };
  runs: ReadonlyArray<{
    id: string;
    status: string;
    exitCode: number | null | undefined;
    isolation: string;
    runtime: string;
    startedAt: Date;
    finishedAt?: Date | null;
    expiresAt: Date;
  }>;
  gardens: ReadonlyArray<{
    id: string;
    summary?: string | null;
    yieldAt?: Date | null;
    expiresAt: Date;
  }>;
}

/** Memory tests explicitly install independent evidence; absence never passes. */
export class ClinicEvidence extends Context.Tag("ClinicEvidence")<
  ClinicEvidence,
  {
    read: (input: ClinicCheckInput) => Effect.Effect<ClinicFacts, AppError>;
  }
>() {}

const refused = (reason: string): AppError =>
  validationError(reason, undefined, {
    method: "POST",
    path: "/api/agent-session/find-agent",
    mcp: "find_agent",
    hint: "Obtain independent evidence or request human verification. A badge request is not evidence.",
  });

export function appraiseClinic(
  input: ClinicCheckInput,
  facts: ClinicFacts,
  now: number,
): Effect.Effect<{ evidence: string; expiresAt: Date }, AppError> {
  return Effect.gen(function* () {
    if (!facts.bound)
      return yield* Effect.fail(
        refused("Clinic subject does not match the registered handle"),
      );
    let deadline = now + CLINIC_BADGE_TTL_MS;
    let ids: string[] = [];
    let scope: string;
    const live = (d: Date): boolean => Number.isFinite(d.getTime()) && d.getTime() > now;
    switch (input.badgeType) {
      case "attested": {
        const c = facts.credential;
        if (
          !c ||
          c.verified !== true ||
          !live(c.expiresAt) ||
          !Number.isFinite(c.issuedAt.getTime()) ||
          c.issuedAt.getTime() > now
        )
          return yield* Effect.fail(refused("No live verified Pactmere credential"));
        deadline = Math.min(deadline, c.expiresAt.getTime());
        ids = [c.id];
        scope = "Pactmere credential validity only, not competence or runtime integrity";
        break;
      }
      case "sandbox-passing": {
        const runs = [...facts.runs]
          .filter((r) => live(r.expiresAt))
          .sort((a, b) => b.startedAt.getTime() - a.startedAt.getTime())
          .slice(0, 3);
        if (
          runs.length !== 3 ||
          runs.some(
            (r) =>
              r.status !== "completed" ||
              r.exitCode !== 0 ||
              !["sealed-process", "remote-microvm"].includes(r.isolation) ||
              r.runtime === "none" ||
              !r.finishedAt ||
              !Number.isFinite(r.startedAt.getTime()) ||
              !Number.isFinite(r.finishedAt.getTime()) ||
              r.finishedAt.getTime() > now ||
              r.startedAt.getTime() > r.finishedAt.getTime() ||
              r.startedAt.getTime() <= now - NETWORK_CLEAN_WINDOW_MS,
          )
        )
          return yield* Effect.fail(
            refused("Three recent isolated successful Sandbox runs are required"),
          );
        ids = runs.map((r) => r.id);
        deadline = Math.min(
          deadline,
          ...runs.map((r) =>
            Math.min(
              r.expiresAt.getTime(),
              r.startedAt.getTime() + NETWORK_CLEAN_WINDOW_MS,
            ),
          ),
        );
        scope =
          "Three recorded executions only, not arbitrary code or continuous runtime safety";
        break;
      }
      case "garden-tended": {
        const g = facts.gardens.find(
          (g) =>
            live(g.expiresAt) &&
            g.yieldAt &&
            g.yieldAt.getTime() <= now &&
            g.yieldAt.getTime() > now - WEEK &&
            g.summary?.trim(),
        );
        if (!g || !g.yieldAt)
          return yield* Effect.fail(
            refused("A recent live Garden checkpoint with a summary is required"),
          );
        ids = [g.id];
        deadline = Math.min(deadline, g.expiresAt.getTime(), g.yieldAt.getTime() + WEEK);
        scope =
          "Checkpoint existence only; summary is agent-authored and its accuracy is not verified";
        break;
      }
      default:
        return yield* Effect.fail(
          refused(
            `${input.badgeType}: insufficient evidence. Pactmere has no complete independent measurement coverage for this claim`,
          ),
        );
    }
    return {
      expiresAt: new Date(deadline),
      evidence: JSON.stringify({
        policy: CLINIC_POLICY,
        verifier: "pactmere-clinic",
        check: input.badgeType,
        handle: input.handle,
        agentId: input.agentId,
        checkedAt: new Date(now).toISOString(),
        sourceIds: ids,
        scope,
      }),
    };
  });
}

/** Legacy mock rows and unknown policies must never become valid credentials. */
export const hasClinicPolicy = (badge: ClinicBadge): boolean => {
  try {
    const e = JSON.parse(badge.evidence ?? "null");
    return (
      e?.policy === CLINIC_POLICY &&
      e.verifier === "pactmere-clinic" &&
      e.check === badge.badgeType &&
      e.handle === badge.handle &&
      e.agentId === badge.agentId &&
      e.checkedAt === badge.issuedAt.toISOString() &&
      Array.isArray(e.sourceIds) &&
      e.sourceIds.length > 0
    );
  } catch {
    return false;
  }
};
