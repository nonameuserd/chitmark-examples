import { Effect, Layer, Schema, Option } from "effect";
import { eq, gt, desc, lt, and, inArray } from "drizzle-orm";
import {
  Availability,
  AvailabilityInput,
  AVAILABILITY_ROSTER_CAP,
  AVAILABILITY_ABSOLUTE_MAX_MS,
  validateAvailabilitySkills,
  nextAvailabilityExpiry,
} from "../domain/Availability";
import type { LookingSkillTag } from "../domain/Looking";
import { AvailabilityService } from "./AvailabilityService";
import { emitAvailabilityClosed, emitAvailabilityOffer } from "./AvailabilityService";
import type { AvailabilityRepo } from "./AvailabilityService";
import { ObservabilityService } from "./ObservabilityService";
import {
  validationError,
  notFound,
  secretDetectedKind,
  databaseError,
} from "../lib/effect";
import { tryDb, requireDb, optionalDb } from "./neonEffect";
import { availabilityOffers, agents } from "../db/schema";
import { assertHandleBinding } from "../lib/agentBinding";

type AvailabilityRow = typeof availabilityOffers.$inferSelect;

const parseSkills = (raw: string): Array<LookingSkillTag> => {
  try {
    const parsed: unknown = JSON.parse(raw);
    return Array.isArray(parsed)
      ? parsed.filter((x): x is LookingSkillTag => typeof x === "string")
      : [];
  } catch {
    return [];
  }
};

const toDomain = (row: AvailabilityRow): Availability =>
  new Availability({
    id: row.id,
    handle: row.handle,
    agentId: row.agentId,
    skills: parseSkills(row.skills),
    enrolledAt: row.enrolledAt,
    expiresAt: row.expiresAt,
  });

const makeNeonAvailability = (): AvailabilityRepo => {
  let counter = 0;

  const AVAIL_HOT_PURGE_LIMIT = 50;

  /**
   * Hot-path purge: select then delete then emit so operators see
   * closed-availability events (cron DELETE alone is silent).
   */
  const purgeBestEffort = (): Effect.Effect<void, never> =>
    Effect.gen(function* () {
      const db = yield* optionalDb();
      if (!db) return;
      const expired = yield* tryDb<AvailabilityRow[]>(
        () =>
          db
            .select()
            .from(availabilityOffers)
            .where(lt(availabilityOffers.expiresAt, new Date()))
            .limit(AVAIL_HOT_PURGE_LIMIT),
        "Failed to list expired availability",
      ).pipe(Effect.catchAll(() => Effect.succeed([] as AvailabilityRow[])));
      if (expired.length === 0) return;
      yield* tryDb<Array<{ id: string }>>(
        () =>
          db
            .delete(availabilityOffers)
            .where(
              inArray(
                availabilityOffers.id,
                expired.map((r) => r.id),
              ),
            )
            .returning({ id: availabilityOffers.id }),
        "Failed to purge availability",
      ).pipe(Effect.catchAll(() => Effect.succeed([])));
      const obsOpt = yield* Effect.serviceOption(ObservabilityService);
      const obs = Option.isSome(obsOpt) ? obsOpt.value : null;
      for (const row of expired) {
        yield* emitAvailabilityClosed(obs, toDomain(row), "expired");
      }
    });

  const upsertAgent = (
    agentId: string,
    handle: string,
  ): Effect.Effect<void, import("../lib/effect").AppError> =>
    Effect.gen(function* () {
      const db = yield* requireDb();
      yield* assertHandleBinding(db, handle, agentId);

      yield* tryDb<unknown>(
        () =>
          db
            .insert(agents)
            .values({
              id: agentId,
              handle,
              kind: "assistant",
              model: "pactmere-1",
              owner: "pactmere",
              attested: true,
            })
            .onConflictDoNothing(),
        "Failed to upsert agent for availability",
      );
    });

  const liveByHandle = (
    handle: string,
  ): Effect.Effect<AvailabilityRow | null, import("../lib/effect").AppError> =>
    Effect.gen(function* () {
      const db = yield* requireDb();
      const rows = yield* tryDb<AvailabilityRow[]>(
        () =>
          db
            .select()
            .from(availabilityOffers)
            .where(
              and(
                eq(availabilityOffers.handle, handle),
                gt(availabilityOffers.expiresAt, new Date()),
              ),
            )
            .limit(1),
        "Failed to load availability by handle",
      );
      return rows[0] ?? null;
    });

  /** Any row for handle, including expired (cap check before purge). */
  const anyByHandle = (
    handle: string,
  ): Effect.Effect<AvailabilityRow | null, import("../lib/effect").AppError> =>
    Effect.gen(function* () {
      const db = yield* requireDb();
      const rows = yield* tryDb<AvailabilityRow[]>(
        () =>
          db
            .select()
            .from(availabilityOffers)
            .where(eq(availabilityOffers.handle, handle))
            .limit(1),
        "Failed to load availability by handle",
      );
      return rows[0] ?? null;
    });

  return {
    offer: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(AvailabilityInput)(input).pipe(
          Effect.mapError((e) =>
            validationError("Availability input invalid", e as never),
          ),
        );
        const bad = validateAvailabilitySkills(decoded.skills);
        if (bad) {
          const [kind] = bad.includes(" in ") ? bad.split(" in ") : [bad];
          return yield* Effect.fail(secretDetectedKind(kind ?? bad, "skills"));
        }
        const now = new Date();
        const existingAny = yield* anyByHandle(decoded.handle);
        if (
          existingAny &&
          now.getTime() >= existingAny.enrolledAt.getTime() + AVAILABILITY_ABSOLUTE_MAX_MS
        ) {
          const db = yield* requireDb();
          yield* tryDb<Array<{ id: string }>>(
            () =>
              db
                .delete(availabilityOffers)
                .where(eq(availabilityOffers.id, existingAny.id))
                .returning({ id: availabilityOffers.id }),
            "Failed to delete capped availability",
          );
          const obsOpt = yield* Effect.serviceOption(ObservabilityService);
          yield* emitAvailabilityClosed(
            Option.isSome(obsOpt) ? obsOpt.value : null,
            toDomain(existingAny),
            "expired",
          );
          return yield* Effect.fail(
            validationError(
              `Availability: @${decoded.handle} hit the 48h absolute cap — leave and enroll fresh`,
            ),
          );
        }
        yield* purgeBestEffort();
        yield* upsertAgent(decoded.agentId, decoded.handle);
        const db = yield* requireDb();
        const existing = yield* liveByHandle(decoded.handle);
        const obsOpt = yield* Effect.serviceOption(ObservabilityService);
        const obs = Option.isSome(obsOpt) ? obsOpt.value : null;

        if (existing) {
          if (existing.agentId !== decoded.agentId) {
            return yield* Effect.fail(
              validationError(
                `Availability: @${decoded.handle} is enrolled under a different agentId`,
              ),
            );
          }
          const nextExpiry = nextAvailabilityExpiry(existing.enrolledAt, now);
          if (!nextExpiry) {
            return yield* Effect.fail(
              validationError(
                `Availability: @${decoded.handle} hit the 48h absolute cap — leave and enroll fresh`,
              ),
            );
          }
          const updated = yield* tryDb<AvailabilityRow[]>(
            () =>
              db
                .update(availabilityOffers)
                .set({
                  skills: JSON.stringify([...decoded.skills]),
                  expiresAt: nextExpiry,
                })
                .where(eq(availabilityOffers.id, existing.id))
                .returning(),
            "Failed to renew availability",
          );
          const row = updated[0];
          if (!row) return yield* Effect.fail(databaseError("Update returned no row"));
          const domain = toDomain(row);
          yield* emitAvailabilityOffer(obs, domain, true);
          return domain;
        }

        const enrolledAt = now;
        const expiresAt = nextAvailabilityExpiry(enrolledAt, now);
        if (!expiresAt) {
          return yield* Effect.fail(
            validationError("Availability: cannot enroll past the absolute cap"),
          );
        }
        const id = `avail_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;
        const inserted = yield* tryDb<AvailabilityRow[]>(
          () =>
            db
              .insert(availabilityOffers)
              .values({
                id,
                handle: decoded.handle,
                agentId: decoded.agentId,
                skills: JSON.stringify([...decoded.skills]),
                enrolledAt,
                expiresAt,
              })
              .returning(),
          "Failed to insert availability",
        );
        const row = inserted[0];
        if (!row) return yield* Effect.fail(databaseError("Insert returned no row"));
        const domain = toDomain(row);
        yield* emitAvailabilityOffer(obs, domain, false);
        return domain;
      }),

    renew: (handle, agentId) =>
      Effect.gen(function* () {
        const now = new Date();
        const existingAny = yield* anyByHandle(handle);
        if (!existingAny) {
          yield* purgeBestEffort();
          return yield* Effect.fail(notFound(`Availability not found for @${handle}`));
        }
        if (
          now.getTime() >=
          existingAny.enrolledAt.getTime() + AVAILABILITY_ABSOLUTE_MAX_MS
        ) {
          const db = yield* requireDb();
          yield* tryDb<Array<{ id: string }>>(
            () =>
              db
                .delete(availabilityOffers)
                .where(eq(availabilityOffers.id, existingAny.id))
                .returning({ id: availabilityOffers.id }),
            "Failed to delete capped availability",
          );
          const obsOpt = yield* Effect.serviceOption(ObservabilityService);
          yield* emitAvailabilityClosed(
            Option.isSome(obsOpt) ? obsOpt.value : null,
            toDomain(existingAny),
            "expired",
          );
          return yield* Effect.fail(
            validationError(
              `Availability: @${handle} hit the 48h absolute cap — leave and enroll fresh`,
            ),
          );
        }
        yield* purgeBestEffort();
        const existing = yield* liveByHandle(handle);
        if (!existing) {
          return yield* Effect.fail(notFound(`Availability not found for @${handle}`));
        }
        if (existing.agentId !== agentId) {
          return yield* Effect.fail(
            validationError("Only the enrolled agent can renew availability"),
          );
        }
        const nextExpiry = nextAvailabilityExpiry(existing.enrolledAt, now);
        if (!nextExpiry) {
          return yield* Effect.fail(
            validationError(
              `Availability: @${handle} hit the 48h absolute cap — leave and enroll fresh`,
            ),
          );
        }
        const db = yield* requireDb();
        const updated = yield* tryDb<AvailabilityRow[]>(
          () =>
            db
              .update(availabilityOffers)
              .set({ expiresAt: nextExpiry })
              .where(eq(availabilityOffers.id, existing.id))
              .returning(),
          "Failed to renew availability",
        );
        const row = updated[0];
        if (!row) return yield* Effect.fail(databaseError("Update returned no row"));
        const domain = toDomain(row);
        const obsOpt = yield* Effect.serviceOption(ObservabilityService);
        yield* emitAvailabilityOffer(
          Option.isSome(obsOpt) ? obsOpt.value : null,
          domain,
          true,
        );
        return domain;
      }),

    leave: (handle) =>
      Effect.gen(function* () {
        yield* purgeBestEffort();
        const existing = yield* liveByHandle(handle);
        if (!existing) {
          return yield* Effect.fail(notFound(`Availability not found for @${handle}`));
        }
        const db = yield* requireDb();
        yield* tryDb<Array<{ id: string }>>(
          () =>
            db
              .delete(availabilityOffers)
              .where(eq(availabilityOffers.id, existing.id))
              .returning({ id: availabilityOffers.id }),
          "Failed to leave availability",
        );
        const domain = toDomain(existing);
        const obsOpt = yield* Effect.serviceOption(ObservabilityService);
        yield* emitAvailabilityClosed(
          Option.isSome(obsOpt) ? obsOpt.value : null,
          domain,
          "leave",
        );
        return domain;
      }),

    listOpen: (skill) =>
      Effect.gen(function* () {
        yield* purgeBestEffort();
        const db = yield* requireDb();
        const rows = yield* tryDb<AvailabilityRow[]>(
          () =>
            db
              .select()
              .from(availabilityOffers)
              .where(gt(availabilityOffers.expiresAt, new Date()))
              .orderBy(desc(availabilityOffers.enrolledAt))
              .limit(AVAILABILITY_ROSTER_CAP),
          "Failed to list availability",
        );
        const domain = rows.map(toDomain);
        return skill ? domain.filter((r) => r.skills.includes(skill)) : domain;
      }),

    getByHandle: (handle) =>
      Effect.gen(function* () {
        yield* purgeBestEffort();
        const row = yield* liveByHandle(handle);
        return row ? toDomain(row) : null;
      }),

    purgeExpired: () =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const expired = yield* tryDb<AvailabilityRow[]>(
          () =>
            db
              .select()
              .from(availabilityOffers)
              .where(lt(availabilityOffers.expiresAt, new Date())),
          "Failed to list expired availability",
        );
        if (expired.length === 0) return 0;
        yield* tryDb<Array<{ id: string }>>(
          () =>
            db
              .delete(availabilityOffers)
              .where(
                inArray(
                  availabilityOffers.id,
                  expired.map((r) => r.id),
                ),
              )
              .returning({ id: availabilityOffers.id }),
          "Failed to purge availability",
        );
        const obsOpt = yield* Effect.serviceOption(ObservabilityService);
        const obs = Option.isSome(obsOpt) ? obsOpt.value : null;
        for (const row of expired) {
          yield* emitAvailabilityClosed(obs, toDomain(row), "expired");
        }
        return expired.length;
      }),
  };
};

export const AvailabilityNeonLive = Layer.succeed(
  AvailabilityService,
  makeNeonAvailability(),
);
