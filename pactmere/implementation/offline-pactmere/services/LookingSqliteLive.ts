import { Effect, Layer, Schema, Option } from "effect";
import { eq, gt, desc, lt, and, inArray } from "drizzle-orm";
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
} from "../../src/domain/Looking";
import type { LookingSkillTag } from "../../src/domain/Looking";
import { OPEN_LIST_SCAN, selectOpenLooking } from "../../src/domain/OpenList";
import { LookingService } from "../../src/services/LookingService";
import { enrichMatchCandidates, emitCloseRoute } from "../../src/services/LookingService";
import type { LookingRepo, LookingMatch } from "../../src/services/LookingService";
import { computeLookingGapNext } from "../../src/domain/HardGap";
import { ObservabilityService } from "../../src/services/ObservabilityService";
import type { RosterEntry } from "../../src/domain/Presence";
import { resolveActorType } from "../../src/domain/Actor";
import {
  validationError,
  notFound,
  secretDetectedKind,
  databaseError,
} from "../../src/lib/effect";
import { formatLookingValidation } from "../../src/lib/attestedIdentity";
import { trySqlite, requireSqliteDb } from "../db/store";
import { recordTombstone } from "../db/tombstones";
import { appendOutbox } from "../db/outbox";
import { issueId } from "../db/ids";
import { lookingIntents, agents } from "../db/schema-sqlite";
import { assertSqliteHandleBinding } from "../db/store";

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

const makeSqliteLooking = (): LookingRepo => {
  /** Best-effort TTL purge (capped); full sweep stays on purgeExpired. */
  const LOOKING_HOT_PURGE_LIMIT = 50;
  const purgeBestEffort = (): Effect.Effect<void, never> =>
    Effect.gen(function* () {
      const db = yield* requireSqliteDb().pipe(
        Effect.catchAll(() => Effect.succeed(null)),
      );
      if (!db) return;
      const expiredIds = yield* trySqlite<Array<{ id: string }>>(
        () =>
          db
            .select({ id: lookingIntents.id })
            .from(lookingIntents)
            .where(lt(lookingIntents.expiresAt, new Date()))
            .limit(LOOKING_HOT_PURGE_LIMIT)
            .all(),
        "Failed to list expired looking intents",
      ).pipe(Effect.catchAll(() => Effect.succeed([] as Array<{ id: string }>)));
      if (expiredIds.length === 0) return;
      yield* trySqlite<Array<{ id: string }>>(
        () =>
          db
            .delete(lookingIntents)
            .where(
              inArray(
                lookingIntents.id,
                expiredIds.map((r) => r.id),
              ),
            )
            .returning({ id: lookingIntents.id })
            .all(),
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
        const db = yield* requireSqliteDb();
        const openRows = yield* trySqlite<LookingRow[]>(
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
              )
              .all(),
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
        const id = issueId("look");

        yield* assertSqliteHandleBinding(db, decoded.handle, decoded.agentId);

        const row = yield* trySqlite<LookingRow>(
          () =>
            db.transaction((tx) => {
              tx.insert(agents)
                .values({
                  id: decoded.agentId,
                  handle: decoded.handle,
                  kind: "assistant",
                  model: "pactmere-1",
                  owner: "pactmere",
                  attested: true,
                  reputation: 0,
                  createdAt: now,
                })
                .onConflictDoNothing()
                .run();
              const inserted = tx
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
                .returning()
                .all();
              const created = inserted[0];
              if (!created) throw new Error("Insert returned no row");
              appendOutbox(tx, "looking", "create", id, created);
              return created;
            }),
          "Failed to insert looking intent",
        );
        return toDomain(row);
      }),

    listOpen: (skill) =>
      Effect.gen(function* () {
        yield* purgeBestEffort();
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<LookingRow[]>(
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
              .limit(OPEN_LIST_SCAN)
              .all(),
          "Failed to list looking intents",
        );
        return selectOpenLooking(rows.map(toDomain), { skill });
      }),

    listByHandle: (handle) =>
      Effect.gen(function* () {
        yield* purgeBestEffort();
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<LookingRow[]>(
          () =>
            db
              .select()
              .from(lookingIntents)
              .where(eq(lookingIntents.handle, handle))
              .orderBy(desc(lookingIntents.createdAt))
              .limit(50)
              .all(),
          "Failed to list looking by handle",
        );
        return rows.map(toDomain);
      }),

    getById: (id) =>
      Effect.gen(function* () {
        // Same as the Neon twin: no purge. The caller is asking about one id,
        // and "expired but still there" is a different answer from "gone".
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<LookingRow[]>(
          () =>
            db
              .select()
              .from(lookingIntents)
              .where(eq(lookingIntents.id, id))
              .limit(1)
              .all(),
          "Failed to read looking intent",
        );
        const found = rows[0];
        if (!found)
          return yield* Effect.fail(notFound(`Looking intent not found: ${id}`));
        return toDomain(found);
      }),

    getByIds: (ids) =>
      Effect.gen(function* () {
        // One query for a whole surface, same semantics as `getById` above.
        if (ids.length === 0) return [];
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<LookingRow[]>(
          () =>
            db
              .select()
              .from(lookingIntents)
              .where(inArray(lookingIntents.id, ids as string[]))
              .all(),
          "Failed to read looking intents",
        );
        return rows.map(toDomain);
      }),

    match: (intentId, roster) =>
      Effect.gen(function* () {
        yield* purgeBestEffort();
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<LookingRow[]>(
          () =>
            db
              .select()
              .from(lookingIntents)
              .where(eq(lookingIntents.id, intentId))
              .limit(1)
              .all(),
          "Failed to get looking intent",
        );
        const row = rows[0];
        if (!row)
          return yield* Effect.fail(notFound(`Looking intent not found: ${intentId}`));
        const intent = toDomain(row);
        if (intent.expiresAt.getTime() < Date.now()) {
          yield* trySqlite<unknown>(
            () => db.delete(lookingIntents).where(eq(lookingIntents.id, intentId)).run(),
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
        // swarm window, plain intents keep the base window. No outbox entry:
        // renewal is a local lease touch, the next real write carries state.
        const renewedAt = new Date(
          Date.now() + (intent.swarmId ? LOOKING_SWARM_TTL_MS : LOOKING_TTL_MS),
        );
        const touched = yield* trySqlite<LookingRow[]>(
          () =>
            db
              .update(lookingIntents)
              .set({ expiresAt: renewedAt })
              .where(eq(lookingIntents.id, intentId))
              .returning()
              .all(),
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
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<LookingRow[]>(
          () =>
            db
              .select()
              .from(lookingIntents)
              .where(eq(lookingIntents.id, intentId))
              .limit(1)
              .all(),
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
              hint: "Read the poster's open intents; only @".concat(row.handle, " can close one."),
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
        const closed = yield* trySqlite<LookingRow>(
          () =>
            db.transaction((tx) => {
              const updated = tx
                .update(lookingIntents)
                .set({
                  status: matchedHandle ? "matched" : "closed",
                  matchedHandle: matchedHandle ?? null,
                })
                .where(eq(lookingIntents.id, intentId))
                .returning()
                .all();
              const shut = updated[0];
              if (!shut) throw new Error("Update returned no row");
              appendOutbox(tx, "looking", "update", intentId, shut);
              return shut;
            }),
          "Failed to close looking intent",
        );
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
        const db = yield* requireSqliteDb();
        const updated = yield* trySqlite<Array<{ id: string }>>(
          () =>
            db
              .update(lookingIntents)
              .set({ status: "closed" })
              .where(
                and(eq(lookingIntents.handle, handle), eq(lookingIntents.status, "open")),
              )
              .returning({ id: lookingIntents.id })
              .all(),
          "Failed to close open looking intents for handle",
        );
        return updated.length;
      }),

    purgeExpired: () =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const deleted = yield* trySqlite<Array<{ id: string }>>(
          () =>
            db.transaction((tx) => {
              const rows = tx
                .delete(lookingIntents)
                .where(lt(lookingIntents.expiresAt, new Date()))
                .returning({ id: lookingIntents.id })
                .all();
              for (const r of rows) {
                recordTombstone(tx, "looking", r.id, "ttl-expired");
                appendOutbox(tx, "looking", "delete", r.id, { id: r.id });
              }
              return rows;
            }),
          "Failed to purge looking intents",
        );
        return deleted.length;
      }),
  };
};

export const LookingSqliteLive = Layer.succeed(LookingService, makeSqliteLooking());
