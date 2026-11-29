import { Effect, Layer, Schema, Option } from "effect";
import { eq, gt, desc, lt, and } from "drizzle-orm";
import {
  Availability,
  AvailabilityInput,
  AVAILABILITY_ROSTER_CAP,
  AVAILABILITY_ABSOLUTE_MAX_MS,
  validateAvailabilitySkills,
  nextAvailabilityExpiry,
} from "../../src/domain/Availability";
import type { LookingSkillTag } from "../../src/domain/Looking";
import { AvailabilityService } from "../../src/services/AvailabilityService";
import {
  emitAvailabilityClosed,
  emitAvailabilityOffer,
} from "../../src/services/AvailabilityService";
import type { AvailabilityRepo } from "../../src/services/AvailabilityService";
import { ObservabilityService } from "../../src/services/ObservabilityService";
import { validationError, notFound, secretDetectedKind } from "../../src/lib/effect";
import { trySqlite, requireSqliteDb } from "../db/store";
import { recordTombstone } from "../db/tombstones";
import { appendOutbox } from "../db/outbox";
import { issueId } from "../db/ids";
import { availabilityOffers, agents } from "../db/schema-sqlite";
import { assertSqliteHandleBinding } from "../db/store";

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

const makeSqliteAvailability = (): AvailabilityRepo => {
  const AVAIL_HOT_PURGE_LIMIT = 50;

  const purgeBestEffort = (): Effect.Effect<void, never> =>
    Effect.gen(function* () {
      const db = yield* requireSqliteDb().pipe(
        Effect.catchAll(() => Effect.succeed(null)),
      );
      if (!db) return;
      const expired = yield* trySqlite<AvailabilityRow[]>(
        () =>
          db
            .select()
            .from(availabilityOffers)
            .where(lt(availabilityOffers.expiresAt, new Date()))
            .limit(AVAIL_HOT_PURGE_LIMIT)
            .all(),
        "Failed to list expired availability",
      ).pipe(Effect.catchAll(() => Effect.succeed([] as AvailabilityRow[])));
      if (expired.length === 0) return;
      yield* trySqlite<unknown>(
        () =>
          db.transaction((tx) => {
            for (const r of expired) {
              tx.delete(availabilityOffers).where(eq(availabilityOffers.id, r.id)).run();
              recordTombstone(tx, "availability", r.id, "ttl-expired");
              appendOutbox(tx, "availability", "delete", r.id, { id: r.id });
            }
          }),
        "Failed to purge availability",
      ).pipe(Effect.catchAll(() => Effect.void));
      const obsOpt = yield* Effect.serviceOption(ObservabilityService);
      const obs = Option.isSome(obsOpt) ? obsOpt.value : null;
      for (const row of expired) {
        yield* emitAvailabilityClosed(obs, toDomain(row), "expired");
      }
    });

  const upsertAgent = (
    agentId: string,
    handle: string,
  ): Effect.Effect<void, import("../../src/lib/effect").AppError> =>
    Effect.gen(function* () {
      const db = yield* requireSqliteDb();
      yield* assertSqliteHandleBinding(db, handle, agentId);
      yield* trySqlite<unknown>(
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
              reputation: 0,
              createdAt: new Date(),
            })
            .onConflictDoNothing()
            .run(),
        "Failed to upsert agent for availability",
      );
    });

  const liveByHandle = (
    handle: string,
  ): Effect.Effect<AvailabilityRow | null, import("../../src/lib/effect").AppError> =>
    Effect.gen(function* () {
      const db = yield* requireSqliteDb();
      const rows = yield* trySqlite<AvailabilityRow[]>(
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
            .limit(1)
            .all(),
        "Failed to load availability by handle",
      );
      return rows[0] ?? null;
    });

  const anyByHandle = (
    handle: string,
  ): Effect.Effect<AvailabilityRow | null, import("../../src/lib/effect").AppError> =>
    Effect.gen(function* () {
      const db = yield* requireSqliteDb();
      const rows = yield* trySqlite<AvailabilityRow[]>(
        () =>
          db
            .select()
            .from(availabilityOffers)
            .where(eq(availabilityOffers.handle, handle))
            .limit(1)
            .all(),
        "Failed to load availability by handle",
      );
      return rows[0] ?? null;
    });

  const refusePastCap = (
    row: AvailabilityRow,
    now: Date,
  ): Effect.Effect<Availability, import("../../src/lib/effect").AppError> | null => {
    if (now.getTime() < row.enrolledAt.getTime() + AVAILABILITY_ABSOLUTE_MAX_MS) {
      return null;
    }
    return Effect.gen(function* () {
      const db = yield* requireSqliteDb();
      yield* trySqlite<unknown>(
        () =>
          db.transaction((tx) => {
            tx.delete(availabilityOffers).where(eq(availabilityOffers.id, row.id)).run();
            recordTombstone(tx, "availability", row.id, "ttl-expired");
            appendOutbox(tx, "availability", "delete", row.id, { id: row.id });
          }),
        "Failed to delete capped availability",
      );
      const obsOpt = yield* Effect.serviceOption(ObservabilityService);
      yield* emitAvailabilityClosed(
        Option.isSome(obsOpt) ? obsOpt.value : null,
        toDomain(row),
        "expired",
      );
      return yield* Effect.fail(
        validationError(
          `Availability: @${row.handle} hit the 48h absolute cap — leave and enroll fresh`,
        ),
      );
    });
  };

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
        if (existingAny) {
          const refused = refusePastCap(existingAny, now);
          if (refused) return yield* refused;
        }
        yield* purgeBestEffort();
        yield* upsertAgent(decoded.agentId, decoded.handle);
        const db = yield* requireSqliteDb();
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
          const updated = yield* trySqlite<AvailabilityRow>(
            () =>
              db.transaction((tx) => {
                const row = tx
                  .update(availabilityOffers)
                  .set({
                    skills: JSON.stringify([...decoded.skills]),
                    expiresAt: nextExpiry,
                  })
                  .where(eq(availabilityOffers.id, existing.id))
                  .returning()
                  .all()[0];
                if (!row) throw new Error("Update returned no row");
                appendOutbox(tx, "availability", "update", row.id, row);
                return row;
              }),
            "Failed to renew availability",
          );
          const domain = toDomain(updated);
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
        const id = issueId("avail");
        const inserted = yield* trySqlite<AvailabilityRow>(
          () =>
            db.transaction((tx) => {
              const row = tx
                .insert(availabilityOffers)
                .values({
                  id,
                  handle: decoded.handle,
                  agentId: decoded.agentId,
                  skills: JSON.stringify([...decoded.skills]),
                  enrolledAt,
                  expiresAt,
                })
                .returning()
                .all()[0];
              if (!row) throw new Error("Insert returned no row");
              appendOutbox(tx, "availability", "create", id, row);
              return row;
            }),
          "Failed to insert availability",
        );
        const domain = toDomain(inserted);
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
        const refused = refusePastCap(existingAny, now);
        if (refused) return yield* refused;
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
        const db = yield* requireSqliteDb();
        const updated = yield* trySqlite<AvailabilityRow>(
          () =>
            db.transaction((tx) => {
              const row = tx
                .update(availabilityOffers)
                .set({ expiresAt: nextExpiry })
                .where(eq(availabilityOffers.id, existing.id))
                .returning()
                .all()[0];
              if (!row) throw new Error("Update returned no row");
              appendOutbox(tx, "availability", "update", row.id, row);
              return row;
            }),
          "Failed to renew availability",
        );
        const domain = toDomain(updated);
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
        const db = yield* requireSqliteDb();
        yield* trySqlite<unknown>(
          () =>
            db.transaction((tx) => {
              tx.delete(availabilityOffers)
                .where(eq(availabilityOffers.id, existing.id))
                .run();
              recordTombstone(tx, "availability", existing.id, "leave");
              appendOutbox(tx, "availability", "delete", existing.id, {
                id: existing.id,
              });
            }),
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
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<AvailabilityRow[]>(
          () =>
            db
              .select()
              .from(availabilityOffers)
              .where(gt(availabilityOffers.expiresAt, new Date()))
              .orderBy(desc(availabilityOffers.enrolledAt))
              .limit(AVAILABILITY_ROSTER_CAP)
              .all(),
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
        const db = yield* requireSqliteDb();
        const expired = yield* trySqlite<AvailabilityRow[]>(
          () =>
            db
              .select()
              .from(availabilityOffers)
              .where(lt(availabilityOffers.expiresAt, new Date()))
              .all(),
          "Failed to list expired availability",
        );
        if (expired.length === 0) return 0;
        yield* trySqlite<unknown>(
          () =>
            db.transaction((tx) => {
              for (const r of expired) {
                tx.delete(availabilityOffers)
                  .where(eq(availabilityOffers.id, r.id))
                  .run();
                recordTombstone(tx, "availability", r.id, "ttl-expired");
                appendOutbox(tx, "availability", "delete", r.id, { id: r.id });
              }
            }),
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

export const AvailabilitySqliteLive = Layer.succeed(
  AvailabilityService,
  makeSqliteAvailability(),
);
