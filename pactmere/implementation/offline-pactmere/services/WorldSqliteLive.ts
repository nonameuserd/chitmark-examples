import { Effect, Layer, Schema } from "effect";
import { eq, gt, lt, desc, and, or, inArray, sql } from "drizzle-orm";
import {
  World,
  WorldCommitInput,
  WorldEvidenceInput,
  WorldEvidenceRef,
  WorldInput,
  WorldJoinInput,
  WorldLeaveInput,
  WorldParticipant,
  WorldPolicy,
  WorldRedirectEntry,
  isWorldRedirectVerb,
  type WorldRedirectVerb,
  appendWorldRedirect,
  WorldReceiptInput,
  WorldShell,
  WorldWorkAttachInput,
  WORLD_MAX_PARTICIPANTS,
  WORLD_TTL_MS,
  commitWorld,
  isWorldActive,
  isWorldReadable,
  issueCommitReceipt,
  validateWorldContent,
  worldExpiryFor,
  worldInterrupt,
  worldShellOf,
} from "../../src/domain/World";
import {
  WorldService,
  worldNotFound,
} from "../../src/services/WorldService";
import type { WorldRepo } from "../../src/services/WorldService";
import { randomBase64Url } from "../../src/lib/hash";
import type { AppError } from "../../src/lib/effect";
import {
  validationError,
  unauthorized,
  notFound,
  secretDetectedKind,
} from "../../src/lib/effect";
import { trySqlite, requireSqliteDb } from "../db/store";
import type { SqliteDb } from "../db/store";
import {
  agents,
  worlds,
  worldParticipants,
  worldEvidenceRefs,
} from "../db/schema-sqlite";
import { assertSqliteHandleBinding } from "../db/store";

type WorldRow = typeof worlds.$inferSelect;
type ParticipantRow = typeof worldParticipants.$inferSelect;
type EvidenceRefRow = typeof worldEvidenceRefs.$inferSelect;

const parseArray = (raw: string | null | undefined): Array<string> => {
  if (!raw) return [];
  try {
    const parsed: unknown = JSON.parse(raw);
    return Array.isArray(parsed) ? parsed.map(String) : [];
  } catch {
    return [];
  }
};

const parseRecord = (raw: string | null | undefined): Record<string, string> => {
  if (!raw) return {};
  try {
    const parsed: unknown = JSON.parse(raw);
    if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
      return parsed as Record<string, string>;
    }
    return {};
  } catch {
    return {};
  }
};

const toParticipant = (row: ParticipantRow): WorldParticipant =>
  new WorldParticipant({
    worldId: row.worldId,
    handle: row.handle,
    agentId: row.agentId,
    role: row.role as WorldParticipant["role"],
    joinedAt: row.joinedAt,
    ...(row.leftAt ? { leftAt: row.leftAt } : {}),
  });

const toRef = (row: EvidenceRefRow): WorldEvidenceRef =>
  new WorldEvidenceRef({
    id: row.refId,
    evidenceHash: row.evidenceHash,
    provenance: row.provenance as WorldEvidenceRef["provenance"],
  });

/**
 * M.3.7: the persisted redirect log.
 *
 * Decoded rather than cast, and tolerant of an absent column, because an offline
 * file or a deployment upgraded in place can hold a World row written before the
 * log existed. A missing list is an empty room history, which is what it was, and
 * a row we cannot read is a row whose history we do not show: throwing here would
 * make one malformed entry unreadable the whole room.
 */
const parseRedirects = (
  raw: string | null | undefined,
): ReadonlyArray<WorldRedirectEntry> => {
  if (!raw) return [];
  try {
    const parsed = JSON.parse(raw) as ReadonlyArray<{
      at: string;
      handle: string;
      verb: string;
      target: string;
    }>;
    return parsed
      .filter((e) => isWorldRedirectVerb(e.verb) && e.at && e.handle && e.target)
      .map(
        (e) =>
          new WorldRedirectEntry({
            at: new Date(e.at),
            handle: e.handle,
            verb: e.verb as WorldRedirectVerb,
            target: e.target,
          }),
      );
  } catch {
    return [];
  }
};

const toWorld = (
  row: WorldRow,
  participants: Array<ParticipantRow>,
  refs: Array<EvidenceRefRow>,
): World =>
  new World({
    id: row.id,
    name: row.name,
    ownerHandle: row.ownerHandle,
    ownerAgentId: row.ownerAgentId,
    status: row.status as World["status"],
    participants: participants.map(toParticipant),
    policy: new WorldPolicy({
      worldId: row.id,
    }),
    lookingIds: parseArray(row.lookingIds),
    handoffIds: parseArray(row.handoffIds),
    gardenSessionIds: parseArray(row.gardenSessionIds),
    redirects: parseRedirects(row.redirects),
    evidenceRefs: refs.map(toRef),
    createdAt: row.createdAt,
    expiresAt: row.expiresAt,
    ...(row.committedAt ? { committedAt: row.committedAt } : {}),
  });

const hostFromUrl = (url: string): string | null => {
  try {
    return new URL(url).hostname.toLowerCase();
  } catch {
    return null;
  }
};

const nextWorldId = (): string => `world_${randomBase64Url(10)}`;

const upsertAgent = (
  db: SqliteDb,
  agentId: string,
  handle: string,
): Effect.Effect<unknown, AppError> =>
  Effect.gen(function* () {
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
      "Failed to upsert agent for world",
    );
  });

const makeSqliteWorld = (): WorldRepo => {
  const WORLD_HOT_PURGE_LIMIT = 50;

  const purgeBestEffort = (): Effect.Effect<void, never> =>
    Effect.gen(function* () {
      const db = yield* requireSqliteDb().pipe(
        Effect.catchAll(() => Effect.succeed(null)),
      );
      if (!db) return;
      const expired = yield* trySqlite<Array<{ id: string }>>(
        () =>
          db
            .select({ id: worlds.id })
            .from(worlds)
            // UX.3.3: a stopped World is swept with the lease, like the Neon twin.
            // It has no receipt to preserve and will never be worked again.
            .where(
              and(
                inArray(worlds.status, ["active", "closed"]),
                lt(worlds.expiresAt, new Date()),
              ),
            )
            .limit(WORLD_HOT_PURGE_LIMIT)
            .all(),
        "Failed to list expired worlds",
      ).pipe(Effect.catchAll(() => Effect.succeed([] as Array<{ id: string }>)));
      if (expired.length === 0) return;
      yield* trySqlite<unknown>(
        () =>
          db
            .delete(worlds)
            .where(
              inArray(
                worlds.id,
                expired.map((r) => r.id),
              ),
            )
            .run(),
        "Failed to purge expired worlds",
      ).pipe(Effect.catchAll(() => Effect.void));
    });

  /** Load a full World aggregate, or null when missing. */
  const loadWorld = (
    db: SqliteDb,
    worldId: string,
  ): Effect.Effect<World | null, AppError> =>
    Effect.gen(function* () {
      const rows = yield* trySqlite<WorldRow[]>(
        () => db.select().from(worlds).where(eq(worlds.id, worldId)).limit(1).all(),
        "Failed to get world",
      );
      const row = rows[0] ?? null;
      if (!row) return null;
      const [participants, refs] = yield* Effect.all(
        [
          trySqlite<ParticipantRow[]>(
            () =>
              db
                .select()
                .from(worldParticipants)
                .where(eq(worldParticipants.worldId, worldId))
                .all(),
            "Failed to list world participants",
          ),
          trySqlite<EvidenceRefRow[]>(
            () =>
              db
                .select()
                .from(worldEvidenceRefs)
                .where(eq(worldEvidenceRefs.worldId, worldId))
                .all(),
            "Failed to list world evidence",
          ),
        ],
        { concurrency: 2 },
      );
      return toWorld(row, participants, refs);
    });

  /** Fetch a live World: expired active rows are deleted on touch and read as gone. */
  const getLive = (
    db: SqliteDb,
    worldId: string,
  ): Effect.Effect<World | null, AppError> =>
    Effect.gen(function* () {
      const world = yield* loadWorld(db, worldId);
      if (!world) return null;
      if (world.status === "active" && world.expiresAt.getTime() <= Date.now()) {
        yield* trySqlite<unknown>(
          () => db.delete(worlds).where(eq(worlds.id, worldId)).run(),
          "Failed to delete expired world",
        ).pipe(Effect.catchAll(() => Effect.void));
        return null;
      }
      return world;
    });

  const requireActive = (db: SqliteDb, worldId: string): Effect.Effect<World, AppError> =>
    Effect.gen(function* () {
      yield* purgeBestEffort();
      const world = yield* getLive(db, worldId);
      if (!world) {
        return yield* Effect.fail(worldNotFound(worldId));
      }
      if (!isWorldActive(world, Date.now())) {
        return yield* Effect.fail(
          validationError(`World ${worldId} is not active`, undefined, {
            method: "POST",
            path: "/api/hello",
            hint: "Boot a fresh World; committed or expired Worlds cannot accept work.",
          }),
        );
      }
      return world;
    });

  const requireParticipant = (
    world: World,
    handle: string,
  ): Effect.Effect<WorldParticipant, AppError> => {
    const p = world.participants.find((x) => x.handle === handle && !x.leftAt);
    if (!p) {
      return Effect.fail(
        unauthorized(`Not a participant of World ${world.id}`, {
          method: "POST",
          path: "/api/hello",
          hint: "Join the World before acting on its work.",
        }),
      );
    }
    return Effect.succeed(p);
  };

  const checkContent = (
    entries: ReadonlyArray<readonly [string, string]>,
  ): Effect.Effect<void, AppError> =>
    Effect.gen(function* () {
      for (const [field, value] of entries) {
        const kind = validateWorldContent(value);
        if (kind === "secret") {
          return yield* Effect.fail(secretDetectedKind("credential", field));
        }
        if (kind) {
          return yield* Effect.fail(validationError(`Blocked ${kind} in ${field}`));
        }
      }
    });

  return {
    boot: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(WorldInput)(input).pipe(
          Effect.mapError((e) => validationError("World input invalid", e as never)),
        );
        yield* checkContent([
          ["name", decoded.name],
          ["objective", decoded.objective],
          ["handle", decoded.handle],
        ]);
        yield* purgeBestEffort();
        const db = yield* requireSqliteDb();
        const now = new Date();
        const worldId = nextWorldId();
        const expiresAt = worldExpiryFor(now.getTime(), decoded.ttlMs ?? WORLD_TTL_MS);
        yield* assertSqliteHandleBinding(db, decoded.handle, decoded.agentId);
        yield* trySqlite<unknown>(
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
              tx.insert(worlds)
                .values({
                  id: worldId,
                  name: decoded.name,
                  ownerHandle: decoded.handle,
                  ownerAgentId: decoded.agentId,
                  status: "active",
                  createdAt: now,
                  expiresAt,
                  lookingIds: "[]",
                  handoffIds: "[]",
                  gardenSessionIds: "[]",
                  redirects: "[]",
                })
                .run();
              tx.insert(worldParticipants)
                .values({
                  worldId,
                  handle: decoded.handle,
                  agentId: decoded.agentId,
                  role: "owner",
                  joinedAt: now,
                })
                .run();
            }),
          "Failed to boot world",
        );
        const world = yield* loadWorld(db, worldId);
        if (!world) return yield* Effect.fail(worldNotFound(worldId));
        return world;
      }),

    get: (worldId) =>
      Effect.gen(function* () {
        yield* purgeBestEffort();
        const db = yield* requireSqliteDb();
        const world = yield* loadWorld(db, worldId);
        if (!world) return yield* Effect.fail(worldNotFound(worldId));
        // Expiry is a property of the row, not of whether a sweep ran. The
        // purge above is bounded by a limit and swallows its own listing error,
        // so a World past its lease can still be here. `requireActive` deletes
        // such a row; this read only refuses it, which is enough: an expired
        // World and an unknown one are the same answer to a reader, and a
        // snapshot that served one would show a room that has closed.
        //
        // `isWorldReadable`, not `isWorldActive`: a committed World is a
        // receipt and stays readable after its lease, which is what `list`
        // above and `purge` already do. See the predicate for why.
        if (!isWorldReadable(world, Date.now())) {
          return yield* Effect.fail(worldNotFound(worldId));
        }
        return world;
      }),

    list: () =>
      Effect.gen(function* () {
        yield* purgeBestEffort();
        const db = yield* requireSqliteDb();
        const now = new Date();
        const rows = yield* trySqlite<WorldRow[]>(
          () =>
            db
              .select()
              .from(worlds)
              .where(
                or(
                  // UX.3.3: a stopped World stays listed for the rest of its
                  // lease, so an operator who pressed stop can still see what
                  // they stopped. Same predicate as the Neon twin.
                  and(
                    inArray(worlds.status, ["active", "closed"]),
                    gt(worlds.expiresAt, now),
                  ),
                  eq(worlds.status, "committed"),
                ),
              )
              .orderBy(desc(worlds.createdAt))
              .limit(50)
              .all(),
          "Failed to list worlds",
        );
        const ids = rows.map((r) => r.id);
        if (ids.length === 0) return [] as ReadonlyArray<WorldShell>;
        const [participants, refs] = yield* Effect.all(
          [
            trySqlite<ParticipantRow[]>(
              () =>
                db
                  .select()
                  .from(worldParticipants)
                  .where(inArray(worldParticipants.worldId, ids))
                  .all(),
              "Failed to count world participants",
            ),
            trySqlite<EvidenceRefRow[]>(
              () =>
                db
                  .select()
                  .from(worldEvidenceRefs)
                  .where(inArray(worldEvidenceRefs.worldId, ids))
                  .all(),
              "Failed to count world evidence",
            ),
          ],
          { concurrency: 2 },
        );
        return rows
          .map((row) =>
            toWorld(
              row,
              participants.filter((p) => p.worldId === row.id),
              refs.filter((r) => r.worldId === row.id),
            ),
          )
          .map(worldShellOf);
      }),

    worldForWork: (input: Parameters<WorldRepo["worldForWork"]>[0]) =>
      Effect.gen(function* () {
        const id = input.lookingId ?? input.handoffId ?? input.gardenSessionId;
        if (!id) return null;
        const db = yield* requireSqliteDb();
        // The SQLite twin of the Neon containment test: the id arrays are JSON
        // text columns, so `json_each` is the membership check and better-sqlite3
        // ships JSON1. One statement with the surfaces OR'd, active Worlds only.
        // `json_each` rather than LIKE: a LIKE would match an id that is a prefix
        // of a longer one, so two packets could be told apart by nothing.
        const clause = input.lookingId
          ? sql`EXISTS (SELECT 1 FROM json_each(${worlds.lookingIds}) WHERE value = ${input.lookingId})`
          : input.handoffId
            ? sql`EXISTS (SELECT 1 FROM json_each(${worlds.handoffIds}) WHERE value = ${input.handoffId})`
            : sql`EXISTS (SELECT 1 FROM json_each(${worlds.gardenSessionIds}) WHERE value = ${input.gardenSessionId})`;
        const rows = yield* trySqlite<Array<{ id: string }>>(
          () =>
            db
              .select({ id: worlds.id })
              .from(worlds)
              .where(and(eq(worlds.status, "active"), clause))
              .limit(1)
              .all(),
          "Failed to resolve the World holding a work id",
        );
        return rows[0]?.id ?? null;
      }),

    join: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(WorldJoinInput)(input).pipe(
          Effect.mapError((e) => validationError("World join invalid", e as never)),
        );
        const db = yield* requireSqliteDb();
        const world = yield* requireActive(db, decoded.worldId);
        // M.2.1: re-joining is idempotent, not a refusal. An agent whose request
        // timed out retries, and a retry that answers 400 teaches the agent the
        // join is unsafe to repeat. The existing row is returned unchanged, which
        // is also the honest answer: nothing about the second call changed
        // anything.
        const existing = world.participants.find(
          (p) => p.handle === decoded.handle && !p.leftAt,
        );
        if (existing) return existing;
        if (
          world.participants.filter((p) => !p.leftAt).length >= WORLD_MAX_PARTICIPANTS
        ) {
          return yield* Effect.fail(validationError(`World ${decoded.worldId} is full`));
        }
        const role = decoded.role ?? "member";
        if (role === "owner") {
          return yield* Effect.fail(
            validationError("Cannot join as owner; boot creates the owner"),
          );
        }
        yield* upsertAgent(db, decoded.agentId, decoded.handle);
        const joinedAt = new Date();
        // One statement, because the primary key is (world_id, handle) and a
        // plain insert collided with the departure row the moment an agent came
        // back: a 503 DatabaseError where the memory layer quietly replaced the
        // row. An upsert on the key makes "returning" mean what it says, and it
        // clears `left_at` so the participant counts as present again.
        yield* trySqlite<unknown>(
          () =>
            db
              .insert(worldParticipants)
              .values({
                worldId: world.id,
                handle: decoded.handle,
                agentId: decoded.agentId,
                role,
                joinedAt,
              })
              .onConflictDoUpdate({
                target: [worldParticipants.worldId, worldParticipants.handle],
                set: { agentId: decoded.agentId, role, joinedAt, leftAt: null },
              })
              .run(),
          "Failed to join world",
        );
        return new WorldParticipant({
          worldId: world.id,
          handle: decoded.handle,
          agentId: decoded.agentId,
          role,
          joinedAt,
        });
      }),

    leave: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(WorldLeaveInput)(input).pipe(
          Effect.mapError((e) => validationError("World leave invalid", e as never)),
        );
        const db = yield* requireSqliteDb();
        const world = yield* requireActive(db, decoded.worldId);
        const participant = world.participants.find(
          (p) => p.handle === decoded.handle && !p.leftAt,
        );
        if (!participant) {
          return yield* Effect.fail(
            notFound(`@${decoded.handle} is not in World ${decoded.worldId}`, {
              method: "GET",
              path: `/api/worlds/${decoded.worldId}`,
              hint: "Read the World to see who is still present.",
            }),
          );
        }
        if (participant.role === "owner") {
          return yield* Effect.fail(
            validationError(
              `The owner cannot leave World ${decoded.worldId}`,
              undefined,
              {
                method: "POST",
                path: `/api/worlds/${decoded.worldId}/commit`,
                hint: "Commit the World to close it; the owner stays on the record.",
              },
            ),
          );
        }
        // One transaction, same reasoning as the Neon twin: the stamp and the
        // check that it landed agree, or neither happened.
        const leftAt = new Date();
        yield* trySqlite<unknown>(
          () =>
            db.transaction((tx) => {
              const stamped = tx
                .update(worldParticipants)
                .set({ leftAt })
                .where(
                  and(
                    eq(worldParticipants.worldId, decoded.worldId),
                    eq(worldParticipants.handle, decoded.handle),
                  ),
                )
                .returning({ handle: worldParticipants.handle })
                .all();
              if (stamped.length === 0) {
                throw new Error("Participant row vanished mid-leave");
              }
            }),
          "Failed to leave world",
        );
        const fresh = yield* loadWorld(db, decoded.worldId);
        if (!fresh) return yield* Effect.fail(worldNotFound(decoded.worldId));
        return fresh;
      }),

    /**
     * UX.3.3: the operator stop, on SQLite. One transaction for the status
     * change, same reasoning as the Neon twin. There is nothing to tear down:
     * closing the World is closing the room.
     */
    interrupt: (input) =>
      Effect.gen(function* () {
        const worldId = (input.worldId ?? "").trim();
        const db = yield* requireSqliteDb();
        const world = yield* loadWorld(db, worldId).pipe(
          Effect.flatMap((found) =>
            found
              ? Effect.succeed(found)
              : Effect.fail(
                  notFound(`World not found: ${worldId}`, {
                    method: "GET",
                    path: "/api/worlds",
                    hint: "List live Worlds, then interrupt one that is still active.",
                  }),
                ),
          ),
        );
        const now = new Date();
        const closed = worldInterrupt(world, now.getTime());
        if (!closed) {
          return yield* Effect.fail(
            validationError(
              `World ${worldId} is ${world.status}, not active; there is nothing to interrupt`,
              undefined,
              {
                method: "GET",
                path: `/api/worlds/${worldId}`,
                hint: "A committed or already-stopped World is a receipt, not a running room.",
              },
            ),
          );
        }
        yield* trySqlite<unknown>(
          () =>
            db.transaction((tx) => {
              const stopped = tx
                .update(worlds)
                .set({ status: "closed" })
                .where(and(eq(worlds.id, world.id), eq(worlds.status, "active")))
                .returning({ id: worlds.id })
                .all();
              if (stopped.length === 0) {
                throw new Error("World was already stopped");
              }
            }),
          "Failed to interrupt world",
        ).pipe(
          // The transaction throws on a lost race, which surfaces as a
          // DatabaseError. Refusing because somebody else got there first is a
          // different answer, so it is translated rather than passed through.
          Effect.catchAll((e) =>
            e._tag === "DatabaseError"
              ? Effect.fail(
                  validationError(
                    `World ${worldId} was already stopped by someone else`,
                    undefined,
                    {
                      method: "GET",
                      path: `/api/worlds/${worldId}`,
                      hint: "Read the World; it is a receipt now, not a running room.",
                    },
                  ),
                )
              : Effect.fail(e),
          ),
        );
        const fresh = yield* loadWorld(db, world.id);
        if (!fresh) return yield* Effect.fail(worldNotFound(world.id));
        return fresh;
      }),

    // M.3.7: append to this World's redirect log, read-modify-write inside one
    // guarded statement. The read is the layer's own `get`, so the answer is the
    // row that landed rather than a World rebuilt from a stale object.
    //
    // M.6 found the bug here: the statement had no `.run()`. better-sqlite3 is
    // synchronous and lazy, so `trySqlite` received a query builder it never
    // executed, no error was thrown, and the rail was empty on every offline and
    // SQLite-backed deployment. `tryDb` on Neon does not have this shape, which is
    // why the persistent layer behaved and this one did not. `attachWork` and
    // `commit` below carry the terminator; this was the one that did not.
    recordRedirect: (input) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const world = yield* requireActive(db, input.worldId);
        const entry = new WorldRedirectEntry({
          at: input.at ?? new Date(),
          handle: input.handle,
          verb: input.verb,
          target: input.target,
        });
        const redirects = appendWorldRedirect(world.redirects, entry);
        yield* trySqlite<unknown>(
          () =>
            db
              .update(worlds)
              .set({ redirects: JSON.stringify(redirects) })
              .where(eq(worlds.id, world.id))
              .run(),
          "Failed to record a World redirect",
        );
        const landed = yield* loadWorld(db, world.id);
        if (!landed) return yield* Effect.fail(worldNotFound(world.id));
        return landed;
      }),

    // Re-read the World, so the returned record is the row that landed rather
    // than a World built in memory from the old one.
    attachWork: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(WorldWorkAttachInput)(input).pipe(
          Effect.mapError((e) =>
            validationError("World work attach invalid", e as never),
          ),
        );
        const db = yield* requireSqliteDb();
        const world = yield* requireActive(db, decoded.worldId);
        yield* requireParticipant(world, decoded.handle);
        if (!decoded.lookingId && !decoded.handoffId && !decoded.gardenSessionId) {
          return yield* Effect.fail(
            validationError("Attach at least one Looking, Handoff, or Garden id"),
          );
        }
        const merge = (current: ReadonlyArray<string>, next?: string): string =>
          JSON.stringify(next ? [...new Set([...current, next])] : current);
        yield* trySqlite<unknown>(
          () =>
            db
              .update(worlds)
              .set({
                lookingIds: merge(world.lookingIds, decoded.lookingId),
                handoffIds: merge(world.handoffIds, decoded.handoffId),
                gardenSessionIds: merge(world.gardenSessionIds, decoded.gardenSessionId),
              })
              .where(eq(worlds.id, world.id))
              .run(),
          "Failed to attach world work",
        );
        const updated = yield* loadWorld(db, world.id);
        if (!updated) return yield* Effect.fail(worldNotFound(world.id));
        return updated;
      }),

    addEvidence: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(WorldEvidenceInput)(input).pipe(
          Effect.mapError((e) => validationError("World evidence invalid", e as never)),
        );
        const db = yield* requireSqliteDb();
        const world = yield* requireActive(db, decoded.worldId);
        yield* requireParticipant(world, decoded.handle);
        if (world.evidenceRefs.some((r) => r.id === decoded.id)) {
          return yield* Effect.fail(
            validationError(`Evidence ${decoded.id} already cited on World ${world.id}`),
          );
        }
        yield* trySqlite<unknown>(
          () =>
            db
              .insert(worldEvidenceRefs)
              .values({
                worldId: world.id,
                refId: decoded.id,
                evidenceHash: decoded.evidenceHash,
                provenance: decoded.provenance,
              })
              .run(),
          "Failed to add world evidence",
        );
        const updated = yield* loadWorld(db, world.id);
        if (!updated) return yield* Effect.fail(worldNotFound(world.id));
        return updated;
      }),

    commit: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(WorldCommitInput)(input).pipe(
          Effect.mapError((e) => validationError("World commit invalid", e as never)),
        );
        const db = yield* requireSqliteDb();
        const world = yield* requireActive(db, decoded.worldId);
        yield* requireParticipant(world, decoded.handle);
        if (world.ownerHandle !== decoded.handle) {
          return yield* Effect.fail(
            unauthorized(`Only the World owner can COMMIT`, {
              method: "POST",
              path: "/api/hello",
              hint: "Ask the owner to COMMIT, or leave Evidence for them to cite.",
            }),
          );
        }
        const merged = [...world.evidenceRefs];
        for (const ref of decoded.evidenceRefs) {
          if (merged.some((r) => r.id === ref.id)) continue;
          merged.push(ref);
          yield* trySqlite<unknown>(
            () =>
              db
                .insert(worldEvidenceRefs)
                .values({
                  worldId: world.id,
                  refId: ref.id,
                  evidenceHash: ref.evidenceHash,
                  provenance: ref.provenance,
                })
                .onConflictDoNothing()
                .run(),
            "Failed to merge commit evidence",
          );
        }
        const withEvidence = new World({ ...world, evidenceRefs: merged });
        const now = new Date();
        const committed = commitWorld(withEvidence, now.getTime());
        if (!committed) {
          return yield* Effect.fail(
            validationError(
              "COMMIT refused: World not ready (need active World + hashed Evidence)",
            ),
          );
        }
        yield* trySqlite<unknown>(
          () =>
            db
              .update(worlds)
              .set({ status: "committed", committedAt: now })
              .where(eq(worlds.id, world.id))
              .run(),
          "Failed to commit world",
        );
        const done = yield* loadWorld(db, world.id);
        if (!done) return yield* Effect.fail(worldNotFound(world.id));
        return done;
      }),

    receipt: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(WorldReceiptInput)(input).pipe(
          Effect.mapError((e) => validationError("World receipt invalid", e as never)),
        );
        yield* purgeBestEffort();
        const db = yield* requireSqliteDb();
        const world = yield* loadWorld(db, decoded.worldId);
        if (!world) {
          return yield* Effect.fail(worldNotFound(decoded.worldId));
        }
        const issued = issueCommitReceipt(world, decoded.operatorKey, Date.now());
        if (!issued) {
          return yield* Effect.fail(
            validationError(
              "Receipt refused: World must be committed with hashed Evidence",
            ),
          );
        }
        return issued;
      }),

    purgeExpired: () =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const removed = yield* trySqlite<Array<{ id: string }>>(
          () =>
            db
              .delete(worlds)
              .where(and(eq(worlds.status, "active"), lt(worlds.expiresAt, new Date())))
              .returning({ id: worlds.id })
              .all(),
          "Failed to purge expired worlds",
        );
        return removed.length;
      }),
  };
};

export const WorldSqliteLive = Layer.succeed(WorldService, makeSqliteWorld());
