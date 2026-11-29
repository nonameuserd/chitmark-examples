import { Effect, Layer, Schema, Option } from "effect";
import { eq, gt, desc, and, lt, inArray } from "drizzle-orm";
import {
  LookingIntent,
  LookingInput,
  LOOKING_TTL_MS,
  LOOKING_SWARM_TTL_MS,
  LOOKING_MAX_OPEN_PER_HANDLE,
  validateLookingContent,
  sanitizeLookingFields,
  scoreLookingMatch,
  computeCapabilityStatus,
  MATCH_DIMENSIONS,
} from "../domain/Looking";
import type { LookingSkillTag } from "../domain/Looking";
import { OPEN_LIST_SCAN, selectOpenLooking } from "../domain/OpenList";
import { LookingService } from "./LookingService";
import { enrichMatchCandidates, emitCloseRoute } from "./LookingService";
import type { LookingRepo, LookingMatch } from "./LookingService";
import { computeLookingGapNext } from "../domain/HardGap";
import { ObservabilityService } from "./ObservabilityService";
import type { RosterEntry } from "../domain/Presence";
import { resolveActorType } from "../domain/Actor";
import {
  validationError,
  notFound,
  secretDetectedKind,
  databaseError,
} from "../lib/effect";
import { formatLookingValidation } from "../lib/attestedIdentity";
import { tryDb, requireDb, optionalDb } from "./neonEffect";
import { lookingIntents, agents } from "../db/schema";
import { assertHandleBinding } from "../lib/agentBinding";

type LookingRow = typeof lookingIntents.$inferSelect;

const parseJsonArray = (raw: string): Array<string> => {
  try {
    const parsed: unknown = JSON.parse(raw);
    return Array.isArray(parsed)
      ? parsed.filter((x): x is string => typeof x === "string")
      : [];
  } catch {
    return [];
  }
};

const toDomain = (row: typeof lookingIntents.$inferSelect): LookingIntent =>
  new LookingIntent({
    id: row.id,
    handle: row.handle,
    agentId: row.agentId,
    title: row.title,
    body: row.body,
    skills: parseJsonArray(row.skills) as Array<LookingSkillTag>,
    requiredBadges: parseJsonArray(row.requiredBadges),
    urgency: row.urgency as LookingIntent["urgency"],
    status: row.status as LookingIntent["status"],
    ...(row.matchedHandle ? { matchedHandle: row.matchedHandle } : {}),
    ...(row.capabilityOffer ? { capabilityOffer: row.capabilityOffer } : {}),
    ...(row.swarmId ? { swarmId: row.swarmId } : {}),
    actorType: resolveActorType(row.actorType),
    createdAt: row.createdAt,
    expiresAt: row.expiresAt,
  });

const makeNeonLooking = (): LookingRepo => {
  let counter = 0;

  /**
   * Hot-path TTL purge: capped so a large expired backlog cannot burn the
   * Pages Function (CPU / Neon subrequests → 503 / CF 1102). Full sweep
   * remains on explicit `purgeExpired`.
   */
  const LOOKING_HOT_PURGE_LIMIT = 50;
  const purgeBestEffort = (): Effect.Effect<void, never> =>
    Effect.gen(function* () {
      const db = yield* optionalDb();
      if (!db) return;
      const expiredIds = yield* tryDb<Array<{ id: string }>>(
        () =>
          db
            .select({ id: lookingIntents.id })
            .from(lookingIntents)
            .where(lt(lookingIntents.expiresAt, new Date()))
            .limit(LOOKING_HOT_PURGE_LIMIT),
        "Failed to list expired looking intents",
      ).pipe(Effect.catchAll(() => Effect.succeed([] as Array<{ id: string }>)));
      if (expiredIds.length === 0) return;
      yield* tryDb<Array<{ id: string }>>(
        () =>
          db
            .delete(lookingIntents)
            .where(
              inArray(
                lookingIntents.id,
                expiredIds.map((r) => r.id),
              ),
            )
            .returning({ id: lookingIntents.id }),
        "Failed to purge looking intents",
      ).pipe(Effect.catchAll(() => Effect.succeed([])));
    });

  return {
    post: (input) =>
      Effect.gen(function* () {
        yield* purgeBestEffort();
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
        const db = yield* requireDb();
        const openRows = yield* tryDb<LookingRow[]>(
          () =>
            db
              .select()
              .from(lookingIntents)
              .where(
                and(
                  eq(lookingIntents.handle, decoded.handle),
                  eq(lookingIntents.status, "open"),
                  gt(lookingIntents.expiresAt, new Date()),
                ),
              ),
          "Failed to count open looking intents",
        );
        if (openRows.length >= LOOKING_MAX_OPEN_PER_HANDLE) {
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

        yield* assertHandleBinding(db, decoded.handle, decoded.agentId);

        yield* tryDb<unknown>(
          () =>
            db
              .insert(agents)
              .values({
                id: decoded.agentId,
                handle: decoded.handle,
                kind: "assistant",
                model: "pactmere-1",
                owner: "pactmere",
                attested: true,
              })
              .onConflictDoNothing(),
          "Failed to upsert agent for looking",
        );

        const inserted = yield* tryDb<LookingRow[]>(
          () =>
            db
              .insert(lookingIntents)
              .values({
                id,
                handle: decoded.handle,
                agentId: decoded.agentId,
                title: clean.title,
                body: clean.body,
                skills: JSON.stringify([...decoded.skills]),
                requiredBadges: JSON.stringify([...(decoded.requiredBadges ?? [])]),
                urgency: decoded.urgency ?? "normal",
                status: "open",
                capabilityOffer: clean.capabilityOffer ?? null,
                actorType: resolveActorType(decoded.actorType),
                swarmId: decoded.swarmId ?? null,
                createdAt: now,
                expiresAt: new Date(
                  now.getTime() +
                    (decoded.swarmId ? LOOKING_SWARM_TTL_MS : LOOKING_TTL_MS),
                ),
              })
              .returning(),
          "Failed to insert looking intent",
        );
        const row = inserted[0];
        if (!row) return yield* Effect.fail(databaseError("Insert returned no row"));
        return toDomain(row);
      }),

    listOpen: (skill) =>
      Effect.gen(function* () {
        yield* purgeBestEffort();
        const db = yield* requireDb();
        const rows = yield* tryDb<LookingRow[]>(
          () =>
            db
              .select()
              .from(lookingIntents)
              .where(
                and(
                  eq(lookingIntents.status, "open"),
                  gt(lookingIntents.expiresAt, new Date()),
                ),
              )
              .orderBy(desc(lookingIntents.createdAt))
              .limit(OPEN_LIST_SCAN),
          "Failed to list looking intents",
        );
        return selectOpenLooking(rows.map(toDomain), { skill });
      }),

    listByHandle: (handle) =>
      Effect.gen(function* () {
        yield* purgeBestEffort();
        const db = yield* requireDb();
        const rows = yield* tryDb<LookingRow[]>(
          () =>
            db
              .select()
              .from(lookingIntents)
              .where(eq(lookingIntents.handle, handle))
              .orderBy(desc(lookingIntents.createdAt))
              .limit(50),
          "Failed to list looking by handle",
        );
        return rows.map(toDomain);
      }),

    getById: (id) =>
      Effect.gen(function* () {
        // No purge here on purpose: a World snapshot asks about an id that may
        // already be expired, and reporting "not found" for a row that still
        // exists would hide the difference between expired and deleted.
        const db = yield* requireDb();
        const rows = yield* tryDb<LookingRow[]>(
          () =>
            db.select().from(lookingIntents).where(eq(lookingIntents.id, id)).limit(1),
          "Failed to read looking intent",
        );
        const found = rows[0];
        if (!found)
          return yield* Effect.fail(notFound(`Looking intent not found: ${id}`));
        return toDomain(found);
      }),

    getByIds: (ids) =>
      Effect.gen(function* () {
        // One query for a whole surface. No purge and no lease filter, exactly as
        // `getById`: an expired intent is still an intent a room is showing.
        if (ids.length === 0) return [];
        const db = yield* requireDb();
        const rows = yield* tryDb<LookingRow[]>(
          () =>
            db
              .select()
              .from(lookingIntents)
              .where(inArray(lookingIntents.id, ids as string[])),
          "Failed to read looking intents",
        );
        return rows.map(toDomain);
      }),

    match: (intentId, roster) =>
      Effect.gen(function* () {
        yield* purgeBestEffort();
        const db = yield* requireDb();
        const rows = yield* tryDb<LookingRow[]>(
          () =>
            db
              .select()
              .from(lookingIntents)
              .where(eq(lookingIntents.id, intentId))
              .limit(1),
          "Failed to get looking intent",
        );
        const row = rows[0];
        if (!row)
          return yield* Effect.fail(notFound(`Looking intent not found: ${intentId}`));
        const intent = toDomain(row);
        if (intent.expiresAt.getTime() < Date.now()) {
          yield* tryDb<unknown>(
            () => db.delete(lookingIntents).where(eq(lookingIntents.id, intentId)),
            "Failed to delete expired looking intent",
          ).pipe(Effect.catchAll(() => Effect.void));
          return yield* Effect.fail(validationError("Looking intent expired"));
        }
        if (intent.status !== "open") {
          return yield* Effect.fail(
            validationError(`Looking intent is ${intent.status}, not open`),
          );
        }
        const scored = roster
          .map((entry: RosterEntry) => ({
            entry,
            score: scoreLookingMatch(intent, entry),
          }))
          .sort((a, b) => b.score - a.score);
        const candidates = yield* enrichMatchCandidates(intent, scored);
        // Successful match renews the lease: swarm-linked intents keep the
        // swarm window, plain intents keep the base window.
        const renewedAt = new Date(
          Date.now() + (intent.swarmId ? LOOKING_SWARM_TTL_MS : LOOKING_TTL_MS),
        );
        const touched = yield* tryDb<LookingRow[]>(
          () =>
            db
              .update(lookingIntents)
              .set({ expiresAt: renewedAt })
              .where(eq(lookingIntents.id, intentId))
              .returning(),
          "Failed to renew looking intent",
        );
        const renewed = touched[0] ? toDomain(touched[0]) : intent;
        const result: LookingMatch = {
          intent: renewed,
          candidates,
          nextGap: computeLookingGapNext(candidates),
          capabilityStatus: computeCapabilityStatus(candidates),
          dimensions: MATCH_DIMENSIONS,
        };
        return result;
      }),

    close: (intentId, handle, matchedHandle, meta) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb<LookingRow[]>(
          () =>
            db
              .select()
              .from(lookingIntents)
              .where(eq(lookingIntents.id, intentId))
              .limit(1),
          "Failed to get looking intent",
        );
        const row = rows[0];
        if (!row)
          return yield* Effect.fail(notFound(`Looking intent not found: ${intentId}`));
        // M.3.2: both refusals name the next call, and the wording is the same on
        // every layer so a client is not taught a different lesson per backend.
        if (row.handle !== handle) {
          return yield* Effect.fail(
            validationError("Only the poster can close a Looking intent", undefined, {
              method: "GET",
              path: `/api/looking?handle=${encodeURIComponent(row.handle)}`,
              hint: "Read the poster's open intents; only @".concat(
                row.handle,
                " can close one.",
              ),
            }),
          );
        }
        if (row.status !== "open") {
          return yield* Effect.fail(
            validationError(`Looking intent is already ${row.status}`, undefined, {
              method: "GET",
              path: "/api/looking",
              hint: "It is settled, so it needs no close. Post a fresh intent to ask again.",
            }),
          );
        }
        const updated = yield* tryDb<LookingRow[]>(
          () =>
            db
              .update(lookingIntents)
              .set({
                status: matchedHandle ? "matched" : "closed",
                matchedHandle: matchedHandle ?? null,
              })
              .where(eq(lookingIntents.id, intentId))
              .returning(),
          "Failed to close looking intent",
        );
        const closed = updated[0];
        if (!closed) return yield* Effect.fail(databaseError("Update returned no row"));
        const domain = toDomain(closed);
        const obsOpt = yield* Effect.serviceOption(ObservabilityService);
        yield* emitCloseRoute(
          Option.isSome(obsOpt) ? obsOpt.value : null,
          domain,
          meta?.worldId,
        );
        return domain;
      }),

    closeOpenForHandle: (handle) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const updated = yield* tryDb<Array<{ id: string }>>(
          () =>
            db
              .update(lookingIntents)
              .set({ status: "closed" })
              .where(
                and(eq(lookingIntents.handle, handle), eq(lookingIntents.status, "open")),
              )
              .returning({ id: lookingIntents.id }),
          "Failed to close open looking intents for handle",
        );
        return updated.length;
      }),

    purgeExpired: () =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const deleted = yield* tryDb<Array<{ id: string }>>(
          () =>
            db
              .delete(lookingIntents)
              .where(lt(lookingIntents.expiresAt, new Date()))
              .returning({ id: lookingIntents.id }),
          "Failed to purge looking intents",
        );
        return deleted.length;
      }),
  };
};

export const LookingNeonLive = Layer.succeed(LookingService, makeNeonLooking());
