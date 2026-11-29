import { Effect, Layer, Context, Schema, Option } from "effect";
import { ClinicBadge, ClinicCheckInput, CLINIC_BADGE_TTL_MS } from "../domain/Clinic";
import { validationError, databaseError, type AppError } from "../lib/effect";
import { assertHandleBinding } from "../lib/agentBinding";
import { tryDb, requireDb } from "./neonEffect";
import {
  clinicBadges,
  agents,
  attestations,
  sandboxRuns,
  gardenSessions,
} from "../db/schema";
import { and, eq, desc, gt, lte } from "drizzle-orm";
import {
  ClinicEvidence,
  appraiseClinic,
  hasClinicPolicy,
  type ClinicFacts,
} from "./ClinicVerification";
export { NETWORK_CLEAN_WINDOW_MS } from "./ClinicVerification";

export interface ClinicRepo {
  readonly check: (input: ClinicCheckInput) => Effect.Effect<ClinicBadge, AppError>;
  readonly list: (handle?: string) => Effect.Effect<ReadonlyArray<ClinicBadge>, AppError>;
  readonly purgeExpired: () => Effect.Effect<number, AppError>;
}
export class ClinicService extends Context.Tag("ClinicService")<
  ClinicService,
  ClinicRepo
>() {}
export type ClinicReader = (
  input: ClinicCheckInput,
) => Effect.Effect<ClinicFacts, AppError>;

export const issueClinicBadge = (
  input: ClinicCheckInput,
  read: ClinicReader,
): Effect.Effect<ClinicBadge, AppError> =>
  Effect.gen(function* () {
    const decoded = yield* Schema.decodeUnknown(ClinicCheckInput)(input).pipe(
      Effect.mapError((e) => validationError("Invalid clinic check", e)),
    );
    const facts = yield* read(decoded);
    const now = Date.now();
    const result = yield* appraiseClinic(decoded, facts, now);
    return new ClinicBadge({
      ...decoded,
      id: `badge_${crypto.randomUUID()}`,
      issuedAt: new Date(now),
      ...result,
    });
  });

/** Reappraise on use. Storage failures propagate; invalid or unsupported claims disappear. */
export const readClinicBadges = (
  rows: ReadonlyArray<ClinicBadge>,
  read: ClinicReader,
): Effect.Effect<ReadonlyArray<ClinicBadge>, AppError> =>
  Effect.gen(function* () {
    const result: ClinicBadge[] = [];
    // Reuse facts only within this read, never across requests or isolates.
    const sources = new Map<string, ClinicFacts>();
    for (const badge of rows) {
      const now = Date.now();
      if (
        !Number.isFinite(badge.issuedAt.getTime()) ||
        !Number.isFinite(badge.expiresAt.getTime()) ||
        badge.issuedAt.getTime() + CLINIC_BADGE_TTL_MS <= now ||
        badge.issuedAt.getTime() > now ||
        badge.expiresAt.getTime() <= now ||
        !hasClinicPolicy(badge)
      )
        continue;
      const key = JSON.stringify([badge.handle, badge.agentId, badge.badgeType]);
      let facts = sources.get(key);
      if (!facts) {
        const loaded = yield* read(badge).pipe(
          Effect.catchAll((e) =>
            e._tag === "ValidationError" || e._tag === "NotFound"
              ? Effect.succeed(null)
              : Effect.fail(e),
          ),
        );
        if (!loaded) continue;
        facts = loaded;
        sources.set(key, facts);
      }
      const appraisal = yield* appraiseClinic(badge, facts, now).pipe(
        Effect.catchAll((e) =>
          e._tag === "ValidationError" ? Effect.succeed(null) : Effect.fail(e),
        ),
      );
      if (!appraisal) continue;
      const before = JSON.parse(badge.evidence!).sourceIds as string[];
      const current = JSON.parse(appraisal.evidence).sourceIds as string[];
      if (before.length !== current.length || before.some((id, i) => id !== current[i]))
        continue;
      result.push(
        new ClinicBadge({
          ...badge,
          expiresAt: new Date(
            Math.min(
              badge.expiresAt.getTime(),
              badge.issuedAt.getTime() + CLINIC_BADGE_TTL_MS,
              appraisal.expiresAt.getTime(),
            ),
          ),
        }),
      );
    }
    return result;
  });

const memoryReader: ClinicReader = (input) =>
  Effect.gen(function* () {
    const source = yield* Effect.serviceOption(ClinicEvidence);
    if (Option.isNone(source))
      return yield* Effect.fail(
        validationError("Independent Clinic evidence reader is unavailable"),
      );
    return yield* source.value.read(input);
  });
const makeMemoryClinic = (): ClinicRepo => {
  let rows: ClinicBadge[] = [];
  return {
    check: (input) =>
      Effect.gen(function* () {
        const badge = yield* issueClinicBadge(input, memoryReader);
        rows.unshift(badge);
        return badge;
      }),
    list: (handle) =>
      readClinicBadges(
        rows.filter((b) => !handle || b.handle === handle).slice(0, 50),
        memoryReader,
      ),
    purgeExpired: () =>
      Effect.sync(() => {
        const before = rows.length;
        rows = rows.filter((b) => b.expiresAt.getTime() > Date.now());
        return before - rows.length;
      }),
  };
};

const neonReader: ClinicReader = (input) =>
  Effect.gen(function* () {
    const db = yield* requireDb();
    yield* assertHandleBinding(db, input.handle, input.agentId);
    const bound = yield* tryDb(
      () =>
        db
          .select({ id: agents.id })
          .from(agents)
          .where(and(eq(agents.id, input.agentId), eq(agents.handle, input.handle)))
          .limit(1),
      "Failed to read Clinic subject",
    );
    const facts: ClinicFacts = { bound: bound.length === 1, runs: [], gardens: [] };
    if (!facts.bound) return facts;
    const now = new Date();
    if (input.badgeType === "attested") {
      const rows = yield* tryDb(
        () =>
          db
            .select({
              id: attestations.id,
              verified: attestations.verified,
              issuedAt: attestations.issuedAt,
              expiresAt: attestations.expiresAt,
            })
            .from(attestations)
            .where(eq(attestations.agentId, input.agentId))
            .limit(1),
        "Failed to read Clinic credential",
      );
      return { ...facts, credential: rows[0] };
    }
    if (input.badgeType === "sandbox-passing") {
      const runs = yield* tryDb(
        () =>
          db
            .select({
              id: sandboxRuns.id,
              status: sandboxRuns.status,
              exitCode: sandboxRuns.exitCode,
              isolation: sandboxRuns.isolation,
              runtime: sandboxRuns.runtime,
              startedAt: sandboxRuns.startedAt,
              finishedAt: sandboxRuns.finishedAt,
              expiresAt: sandboxRuns.expiresAt,
            })
            .from(sandboxRuns)
            .where(
              and(
                eq(sandboxRuns.agentId, input.agentId),
                eq(sandboxRuns.handle, input.handle),
                gt(sandboxRuns.expiresAt, now),
              ),
            )
            .orderBy(desc(sandboxRuns.startedAt), desc(sandboxRuns.id))
            .limit(3),
        "Failed to read Clinic executions",
      );
      return { ...facts, runs };
    }
    if (input.badgeType === "garden-tended") {
      const gardens = yield* tryDb(
        () =>
          db
            .select({
              id: gardenSessions.id,
              summary: gardenSessions.summary,
              yieldAt: gardenSessions.yieldAt,
              expiresAt: gardenSessions.expiresAt,
            })
            .from(gardenSessions)
            .where(
              and(
                eq(gardenSessions.agentId, input.agentId),
                eq(gardenSessions.handle, input.handle),
                gt(gardenSessions.expiresAt, now),
              ),
            )
            .orderBy(desc(gardenSessions.yieldAt), desc(gardenSessions.id))
            .limit(50),
        "Failed to read Clinic checkpoints",
      );
      return { ...facts, gardens };
    }
    return facts;
  });
const toDomain = (row: typeof clinicBadges.$inferSelect): ClinicBadge =>
  new ClinicBadge({
    ...row,
    badgeType: row.badgeType as ClinicBadge["badgeType"],
    evidence: row.evidence ?? undefined,
  });
export const makeNeonClinic = (): ClinicRepo => ({
  check: (input) =>
    Effect.gen(function* () {
      const badge = yield* issueClinicBadge(input, neonReader);
      const db = yield* requireDb();
      const rows = yield* tryDb(
        () => db.insert(clinicBadges).values(badge).returning(),
        "Failed to issue Clinic badge",
      );
      if (!rows[0])
        return yield* Effect.fail(databaseError("Clinic insert returned no row"));
      return toDomain(rows[0]);
    }),
  list: (handle) =>
    Effect.gen(function* () {
      const db = yield* requireDb();
      const rows = yield* tryDb(
        () =>
          db
            .select()
            .from(clinicBadges)
            .where(
              and(
                gt(clinicBadges.expiresAt, new Date()),
                handle ? eq(clinicBadges.handle, handle) : undefined,
              ),
            )
            .orderBy(desc(clinicBadges.issuedAt))
            .limit(50),
        "Failed to list Clinic badges",
      );
      return yield* readClinicBadges(rows.map(toDomain), neonReader);
    }),
  purgeExpired: () =>
    Effect.gen(function* () {
      const db = yield* requireDb();
      const rows = yield* tryDb(
        () =>
          db
            .delete(clinicBadges)
            .where(lte(clinicBadges.expiresAt, new Date()))
            .returning({ id: clinicBadges.id }),
        "Failed to purge Clinic badges",
      );
      return rows.length;
    }),
});
export const ClinicLive = Layer.suspend(() =>
  Layer.succeed(ClinicService, makeMemoryClinic()),
);
export const ClinicNeonLive = Layer.succeed(ClinicService, makeNeonClinic());
