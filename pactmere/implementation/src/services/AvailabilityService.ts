import { Effect, Layer, Context, Schema, Option } from "effect";
import {
  Availability,
  AvailabilityInput,
  AVAILABILITY_ROSTER_CAP,
  validateAvailabilitySkills,
  nextAvailabilityExpiry,
  availabilityAbsoluteCap,
  availabilityOverlapsSkills,
  emptyAvailabilityStanding,
} from "../domain/Availability";
import type {
  AvailabilityRosterCard,
  AvailabilityStandingCard,
} from "../domain/Availability";
import type { LookingSkillTag as SkillTag } from "../domain/Looking";
import type { RosterEntry } from "../domain/Presence";
import type { DemonstratedSkill } from "../domain/Evidence";
import type { AppError } from "../lib/effect";
import { validationError, notFound, secretDetectedKind } from "../lib/effect";
import { ObservabilityService } from "./ObservabilityService";
import type { ObservabilityRepo } from "./ObservabilityService";
import { EvidenceService } from "./EvidenceService";

export interface AvailabilityRepo {
  /** Offer or renew: upsert by handle. Fresh enroll starts the 48h clock. */
  readonly offer: (input: AvailabilityInput) => Effect.Effect<Availability, AppError>;
  /** Heartbeat renew inside the 48h absolute cap. Fails closed past cap. */
  readonly renew: (
    handle: string,
    agentId: string,
  ) => Effect.Effect<Availability, AppError>;
  /** Leave early: delete the row and emit closed. */
  readonly leave: (handle: string) => Effect.Effect<Availability, AppError>;
  /** Live offers, optionally filtered by skill overlap. */
  readonly listOpen: (
    skill?: SkillTag,
  ) => Effect.Effect<ReadonlyArray<Availability>, AppError>;
  readonly getByHandle: (handle: string) => Effect.Effect<Availability | null, AppError>;
  /**
   * Delete expired rows and emit `availability.closed` per row (reason
   * expired). Returns count removed.
   */
  readonly purgeExpired: () => Effect.Effect<number, AppError>;
}

export class AvailabilityService extends Context.Tag("AvailabilityService")<
  AvailabilityService,
  AvailabilityRepo
>() {}

export type ClosedAvailabilityReason = "expired" | "leave";

/** Operator-visible close event. Never silent on expiry or leave. */
export const emitAvailabilityClosed = (
  obs: ObservabilityRepo | null,
  row: Availability,
  reason: ClosedAvailabilityReason,
): Effect.Effect<void, never> => {
  if (!obs) return Effect.void;
  return obs
    .emit("availability.closed", {
      agentId: row.agentId,
      handle: row.handle,
      availabilityId: row.id,
      reason,
      skills: [...row.skills],
      enrolledAt: row.enrolledAt.toISOString(),
      expiresAt: row.expiresAt.toISOString(),
    })
    .pipe(
      Effect.asVoid,
      Effect.catchAll(() => Effect.void),
    );
};

export const emitAvailabilityOffer = (
  obs: ObservabilityRepo | null,
  row: Availability,
  renewed: boolean,
): Effect.Effect<void, never> => {
  if (!obs) return Effect.void;
  return obs
    .emit(renewed ? "availability.renew" : "availability.offer", {
      agentId: row.agentId,
      handle: row.handle,
      availabilityId: row.id,
      skills: [...row.skills],
      enrolledAt: row.enrolledAt.toISOString(),
      expiresAt: row.expiresAt.toISOString(),
    })
    .pipe(
      Effect.asVoid,
      Effect.catchAll(() => Effect.void),
    );
};

/** Fold demonstrated skill rows into the roster standing card. */
export const standingFromDemonstrated = (
  demonstrated: ReadonlyArray<DemonstratedSkill>,
  skills: ReadonlyArray<SkillTag>,
): AvailabilityStandingCard => {
  const wanted = new Set(skills);
  let confirmed = 0;
  let independent = 0;
  let reproduced = 0;
  let failures = 0;
  let lastSuccessAt: Date | null = null;
  for (const d of demonstrated) {
    if (!wanted.has(d.skill)) continue;
    confirmed += d.confirmed;
    independent += d.independent;
    reproduced += d.reproduced;
    failures += d.failures;
    if (d.lastCompletedAt) {
      if (!lastSuccessAt || d.lastCompletedAt.getTime() > lastSuccessAt.getTime()) {
        lastSuccessAt = d.lastCompletedAt;
      }
    }
  }
  return { confirmed, independent, reproduced, failures, lastSuccessAt };
};

export const toAvailabilityRosterCard = (
  row: Availability,
  standing: AvailabilityStandingCard = emptyAvailabilityStanding(),
): AvailabilityRosterCard => ({
  id: row.id,
  skills: [...row.skills],
  enrolledAt: row.enrolledAt,
  expiresAt: row.expiresAt,
  standing,
});

/**
 * Attach availability cards to presence roster entries and synthesize
 * supplier stubs for available-but-not-present handles. Offered skills
 * feed match eligibility (same activity-overlap weight), never a new
 * ranking dimension. Capped like every polling surface.
 */
export const mergeAvailabilityIntoRoster = (
  roster: ReadonlyArray<RosterEntry>,
  offers: ReadonlyArray<Availability>,
  standingByHandle: ReadonlyMap<string, AvailabilityStandingCard> = new Map(),
  requestedSkills?: ReadonlyArray<SkillTag>,
): ReadonlyArray<RosterEntry> => {
  const liveOffers = requestedSkills
    ? offers.filter((o) => availabilityOverlapsSkills(o, requestedSkills))
    : offers;
  const byHandle = new Map(liveOffers.map((o) => [o.handle.toLowerCase(), o]));
  const seen = new Set<string>();
  const out: Array<RosterEntry> = [];

  for (const entry of roster) {
    const key = entry.handle.toLowerCase();
    const offer = byHandle.get(key);
    seen.add(key);
    if (!offer) {
      out.push(entry);
      continue;
    }
    const standing = standingByHandle.get(key) ?? emptyAvailabilityStanding();
    out.push({
      ...entry,
      offeredSkills: [...offer.skills],
      availability: toAvailabilityRosterCard(offer, standing),
    });
  }

  for (const offer of liveOffers) {
    const key = offer.handle.toLowerCase();
    if (seen.has(key)) continue;
    if (out.length >= AVAILABILITY_ROSTER_CAP) break;
    const standing = standingByHandle.get(key) ?? emptyAvailabilityStanding();
    out.push({
      id: `avail_${offer.id}`,
      agentId: offer.agentId,
      handle: offer.handle,
      city: "",
      region: "",
      country: "",
      activity: "idle",
      attested: false,
      actorType: "agent",
      expiresAt: offer.expiresAt,
      offeredSkills: [...offer.skills],
      availability: toAvailabilityRosterCard(offer, standing),
    });
  }

  return out.slice(0, Math.max(roster.length, AVAILABILITY_ROSTER_CAP));
};

/**
 * Load standing cards for offer handles via EvidenceService when present.
 * Failures stay empty cards (availability still lists; standing reads zero).
 */
export const loadAvailabilityStanding = (
  offers: ReadonlyArray<Availability>,
): Effect.Effect<ReadonlyMap<string, AvailabilityStandingCard>, never> =>
  Effect.gen(function* () {
    const evidenceOpt = yield* Effect.serviceOption(EvidenceService);
    const map = new Map<string, AvailabilityStandingCard>();
    if (Option.isNone(evidenceOpt) || offers.length === 0) return map;
    const evidence = evidenceOpt.value;
    yield* Effect.forEach(
      offers.slice(0, AVAILABILITY_ROSTER_CAP),
      (offer) =>
        Effect.gen(function* () {
          const summary = yield* evidence.getSummary(offer.handle).pipe(
            Effect.catchAll(() =>
              Effect.succeed({
                demonstrated: [] as ReadonlyArray<DemonstratedSkill>,
              }),
            ),
          );
          map.set(
            offer.handle.toLowerCase(),
            standingFromDemonstrated(summary.demonstrated ?? [], offer.skills),
          );
        }),
      { concurrency: 5 },
    );
    return map;
  });

/**
 * Enrich a presence roster with live availability for directory reads
 * and Looking match. Optional `requestedSkills` filters synthetic merges
 * to overlapping offers (match path).
 */
export const withAvailabilityRoster = (
  roster: ReadonlyArray<RosterEntry>,
  requestedSkills?: ReadonlyArray<SkillTag>,
): Effect.Effect<ReadonlyArray<RosterEntry>, never> =>
  Effect.gen(function* () {
    const availOpt = yield* Effect.serviceOption(AvailabilityService);
    if (Option.isNone(availOpt)) return roster;
    const offers = yield* availOpt.value
      .listOpen()
      .pipe(Effect.catchAll(() => Effect.succeed([] as const)));
    if (offers.length === 0) return roster;
    const standing = yield* loadAvailabilityStanding([...offers]);
    return mergeAvailabilityIntoRoster(roster, [...offers], standing, requestedSkills);
  });

export const makeMemoryAvailability = (): AvailabilityRepo => {
  const store = new Map<string, Availability>();
  let counter = 0;

  const purgeSilent = (): Array<Availability> => {
    const now = Date.now();
    const removed: Array<Availability> = [];
    for (const [id, row] of store) {
      if (row.expiresAt.getTime() <= now) {
        removed.push(row);
        store.delete(id);
      }
    }
    return removed;
  };

  const byHandleAny = (handle: string): Availability | null => {
    for (const row of store.values()) {
      if (row.handle === handle) return row;
    }
    return null;
  };

  const byHandleLive = (handle: string): Availability | null => {
    const now = Date.now();
    const row = byHandleAny(handle);
    if (!row) return null;
    if (row.expiresAt.getTime() <= now) return null;
    return row;
  };

  /**
   * Cap check before TTL purge: a row past enrolledAt+48h must refuse
   * renew with the absolute-cap error even if the 12h window already
   * lapsed (otherwise purge-then-not-found hides the load-bearing rule).
   */
  const refuseIfPastAbsoluteCap = (
    row: Availability,
    now: Date,
  ): Effect.Effect<Availability, AppError> | null => {
    if (now.getTime() < availabilityAbsoluteCap(row.enrolledAt).getTime()) {
      return null;
    }
    store.delete(row.id);
    return Effect.gen(function* () {
      const obsOpt = yield* Effect.serviceOption(ObservabilityService);
      yield* emitAvailabilityClosed(
        Option.isSome(obsOpt) ? obsOpt.value : null,
        row,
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
        const existingAny = byHandleAny(decoded.handle);
        if (existingAny) {
          const refused = refuseIfPastAbsoluteCap(existingAny, now);
          if (refused) return yield* refused;
        }
        purgeSilent();
        const existing = byHandleLive(decoded.handle);
        if (existing) {
          // Renew path: keep enrolledAt (48h clock), refresh skills + expiry.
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
          const renewed = new Availability({
            ...existing,
            skills: [...decoded.skills],
            expiresAt: nextExpiry,
          });
          store.set(renewed.id, renewed);
          const obsOpt = yield* Effect.serviceOption(ObservabilityService);
          yield* emitAvailabilityOffer(
            Option.isSome(obsOpt) ? obsOpt.value : null,
            renewed,
            true,
          );
          return renewed;
        }
        const enrolledAt = now;
        const expiresAt = nextAvailabilityExpiry(enrolledAt, now);
        if (!expiresAt) {
          return yield* Effect.fail(
            validationError("Availability: cannot enroll past the absolute cap"),
          );
        }
        const id = `avail_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;
        const row = new Availability({
          id,
          handle: decoded.handle,
          agentId: decoded.agentId,
          skills: [...decoded.skills],
          enrolledAt,
          expiresAt,
        });
        store.set(id, row);
        const obsOpt = yield* Effect.serviceOption(ObservabilityService);
        yield* emitAvailabilityOffer(
          Option.isSome(obsOpt) ? obsOpt.value : null,
          row,
          false,
        );
        return row;
      }),

    renew: (handle, agentId) =>
      Effect.gen(function* () {
        const now = new Date();
        const existingAny = byHandleAny(handle);
        if (!existingAny) {
          purgeSilent();
          return yield* Effect.fail(notFound(`Availability not found for @${handle}`));
        }
        const refused = refuseIfPastAbsoluteCap(existingAny, now);
        if (refused) return yield* refused;
        purgeSilent();
        const existing = byHandleLive(handle);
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
        const renewed = new Availability({
          ...existing,
          expiresAt: nextExpiry,
        });
        store.set(renewed.id, renewed);
        const obsOpt = yield* Effect.serviceOption(ObservabilityService);
        yield* emitAvailabilityOffer(
          Option.isSome(obsOpt) ? obsOpt.value : null,
          renewed,
          true,
        );
        return renewed;
      }),

    leave: (handle) =>
      Effect.gen(function* () {
        purgeSilent();
        const existing = byHandleLive(handle);
        if (!existing) {
          return yield* Effect.fail(notFound(`Availability not found for @${handle}`));
        }
        store.delete(existing.id);
        const obsOpt = yield* Effect.serviceOption(ObservabilityService);
        yield* emitAvailabilityClosed(
          Option.isSome(obsOpt) ? obsOpt.value : null,
          existing,
          "leave",
        );
        return existing;
      }),

    listOpen: (skill) =>
      Effect.sync(() => {
        purgeSilent();
        const now = Date.now();
        return [...store.values()]
          .filter((r) => r.expiresAt.getTime() > now)
          .filter((r) => (skill ? r.skills.includes(skill) : true))
          .sort((a, b) => b.enrolledAt.getTime() - a.enrolledAt.getTime())
          .slice(0, AVAILABILITY_ROSTER_CAP);
      }),

    getByHandle: (handle) =>
      Effect.sync(() => {
        purgeSilent();
        return byHandleLive(handle);
      }),

    purgeExpired: () =>
      Effect.gen(function* () {
        const removed = purgeSilent();
        const obsOpt = yield* Effect.serviceOption(ObservabilityService);
        const obs = Option.isSome(obsOpt) ? obsOpt.value : null;
        for (const row of removed) {
          yield* emitAvailabilityClosed(obs, row, "expired");
        }
        return removed.length;
      }),
  };
};

export const AvailabilityLive = Layer.succeed(
  AvailabilityService,
  makeMemoryAvailability(),
);
