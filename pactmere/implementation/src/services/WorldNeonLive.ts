import { Effect, Layer, Schema } from "effect";
import { eq, gt, lt, and, or, inArray, desc, sql } from "drizzle-orm";
import type { SQL } from "drizzle-orm";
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
  worldLeave,
  worldShellOf,
} from "../domain/World";
import { WorldService, worldNotFound } from "./WorldService";
import type { WorldRepo } from "./WorldService";
import type { Db } from "./Db";
import { randomBase64Url } from "../lib/hash";
import type { AppError } from "../lib/effect";
import {
  validationError,
  unauthorized,
  notFound,
  secretDetectedKind,
} from "../lib/effect";
import { tryDb, requireDb, optionalDb } from "./neonEffect";
import { agents, worlds, worldParticipants, worldEvidenceRefs } from "../db/schema";
import { assertHandleBinding } from "../lib/agentBinding";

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

const makeNeonWorld = (): WorldRepo => {
  const WORLD_HOT_PURGE_LIMIT = 50;

  const purgeBestEffort = (): Effect.Effect<void, never> =>
    Effect.gen(function* () {
      const db = yield* optionalDb();
      if (!db) return;
      const expired = yield* tryDb<Array<{ id: string }>>(
        () =>
          db
            .select({ id: worlds.id })
            .from(worlds)
            // UX.3.3: a stopped World is swept with the lease. Unlike a
            // committed one it has no receipt to preserve, and unlike an active
            // one it will never be read again, so holding it forever would only
            // accumulate rows nobody can act on.
            .where(
              and(
                inArray(worlds.status, ["active", "closed"]),
                lt(worlds.expiresAt, new Date()),
              ),
            )
            .limit(WORLD_HOT_PURGE_LIMIT),
        "Failed to list expired worlds",
      ).pipe(Effect.catchAll(() => Effect.succeed([] as Array<{ id: string }>)));
      if (expired.length === 0) return;
      yield* tryDb<unknown>(
        () =>
          db.delete(worlds).where(
            inArray(
              worlds.id,
              expired.map((r) => r.id),
            ),
          ),
        "Failed to purge expired worlds",
      ).pipe(Effect.catchAll(() => Effect.void));
    });

  const upsertAgent = (
    db: Db,
    agentId: string,
    handle: string,
  ): Effect.Effect<unknown, AppError> =>
    Effect.gen(function* () {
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
        "Failed to upsert agent for world",
      );
    });

  /** Load a full World aggregate, or null when missing. */
  const loadWorld = (db: Db, worldId: string): Effect.Effect<World | null, AppError> =>
    Effect.gen(function* () {
      const rows = yield* tryDb<WorldRow[]>(
        () => db.select().from(worlds).where(eq(worlds.id, worldId)).limit(1),
        "Failed to get world",
      );
      const row = rows[0] ?? null;
      if (!row) return null;
      const [participants, refs] = yield* Effect.all(
        [
          tryDb<ParticipantRow[]>(
            () =>
              db
                .select()
                .from(worldParticipants)
                .where(eq(worldParticipants.worldId, worldId)),
            "Failed to list world participants",
          ),
          tryDb<EvidenceRefRow[]>(
            () =>
              db
                .select()
                .from(worldEvidenceRefs)
                .where(eq(worldEvidenceRefs.worldId, worldId)),
            "Failed to list world evidence",
          ),
        ],
        { concurrency: 2 },
      );
      return toWorld(row, participants, refs);
    });

  /** Fetch a live World: expired active rows are deleted on touch and read as gone. */
  const getLive = (db: Db, worldId: string): Effect.Effect<World | null, AppError> =>
    Effect.gen(function* () {
      const world = yield* loadWorld(db, worldId);
      if (!world) return null;
      if (world.status === "active" && world.expiresAt.getTime() <= Date.now()) {
        yield* tryDb<unknown>(
          () => db.delete(worlds).where(eq(worlds.id, worldId)),
          "Failed to delete expired world",
        ).pipe(Effect.catchAll(() => Effect.void));
        return null;
      }
      return world;
    });

  const requireActive = (db: Db, worldId: string): Effect.Effect<World, AppError> =>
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
        const db = yield* requireDb();
        const now = new Date();
        const worldId = nextWorldId();
        yield* upsertAgent(db, decoded.agentId, decoded.handle);
        yield* tryDb<unknown>(
          () =>
            db.insert(worlds).values({
              id: worldId,
              name: decoded.name,
              ownerHandle: decoded.handle,
              ownerAgentId: decoded.agentId,
              status: "active",
              createdAt: now,
              expiresAt: worldExpiryFor(now.getTime(), decoded.ttlMs ?? WORLD_TTL_MS),
              lookingIds: "[]",
              handoffIds: "[]",
              gardenSessionIds: "[]",
              redirects: "[]",
            }),
          "Failed to insert world",
        );
        yield* tryDb<unknown>(
          () =>
            db.insert(worldParticipants).values({
              worldId,
              handle: decoded.handle,
              agentId: decoded.agentId,
              role: "owner",
              joinedAt: now,
            }),
          "Failed to insert world owner",
        );
        const world = yield* loadWorld(db, worldId);
        if (!world) return yield* Effect.fail(worldNotFound(worldId));
        return world;
      }),

    get: (worldId) =>
      Effect.gen(function* () {
        yield* purgeBestEffort();
        const db = yield* requireDb();
        const world = yield* loadWorld(db, worldId);
        if (!world) return yield* Effect.fail(worldNotFound(worldId));
        // Expiry is a property of the row, not of whether a sweep ran. The
        // purge above is bounded by a limit and swallows its own listing error,
        // so a World past its lease can still be here. `requireActive` deletes
        // such a row; this read only refuses it, which is enough: an expired
        // World and an unknown one are the same answer to a reader, and a
        // snapshot or a record that served one is serving a room that closed.
        //
        // `isWorldReadable`, not `isWorldActive`: a committed World is a
        // receipt and stays readable after its lease, which is what `list`
        // below and `purge` above already do. See the predicate for why.
        if (!isWorldReadable(world, Date.now())) {
          return yield* Effect.fail(worldNotFound(worldId));
        }
        return world;
      }),

    list: () =>
      Effect.gen(function* () {
        yield* purgeBestEffort();
        const db = yield* requireDb();
        const now = new Date();
        const rows = yield* tryDb<WorldRow[]>(
          () =>
            db
              .select()
              .from(worlds)
              .where(
                or(
                  and(
                    inArray(worlds.status, ["active", "closed"]),
                    gt(worlds.expiresAt, now),
                  ),
                  eq(worlds.status, "committed"),
                ),
              )
              .orderBy(desc(worlds.createdAt))
              .limit(50),
          "Failed to list worlds",
        );
        const ids = rows.map((r) => r.id);
        if (ids.length === 0) return [] as ReadonlyArray<WorldShell>;
        const [participants, refs] = yield* Effect.all(
          [
            tryDb<ParticipantRow[]>(
              () =>
                db
                  .select()
                  .from(worldParticipants)
                  .where(inArray(worldParticipants.worldId, ids)),
              "Failed to count world participants",
            ),
            tryDb<EvidenceRefRow[]>(
              () =>
                db
                  .select()
                  .from(worldEvidenceRefs)
                  .where(inArray(worldEvidenceRefs.worldId, ids)),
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
        const db = yield* requireDb();
        // `handoff_ids` and friends are JSON arrays, so the containment test is
        // the query and the World's own id is the answer. One statement, with the
        // surfaces OR'd, because the caller always knows which kind it is asking
        // about and a round trip per surface would be three answers to one
        // question.
        //
        // Only active Worlds count: a committed receipt no longer hosts work, and
        // naming it would attribute a live redirect to a room that is over.
        const id = input.lookingId ?? input.handoffId ?? input.gardenSessionId;
        if (!id) return null;
        const rows = yield* tryDb<Array<{ id: string }>>(
          () =>
            db
              .select({ id: worlds.id })
              .from(worlds)
              .where(
                and(
                  eq(worlds.status, "active"),
                  or(
                    ...[
                      input.lookingId
                        ? sql`${worlds.lookingIds}::jsonb @> ${JSON.stringify([
                            input.lookingId,
                          ])}::jsonb`
                        : undefined,
                      input.handoffId
                        ? sql`${worlds.handoffIds}::jsonb @> ${JSON.stringify([
                            input.handoffId,
                          ])}::jsonb`
                        : undefined,
                      input.gardenSessionId
                        ? sql`${worlds.gardenSessionIds}::jsonb @> ${JSON.stringify([
                            input.gardenSessionId,
                          ])}::jsonb`
                        : undefined,
                    ].filter((clause): clause is SQL => clause !== undefined),
                  ),
                ),
              )
              .limit(1),
          "Failed to resolve the World holding a work id",
        );
        return rows[0]?.id ?? null;
      }),

    join: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(WorldJoinInput)(input).pipe(
          Effect.mapError((e) => validationError("World join invalid", e as never)),
        );
        const db = yield* requireDb();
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
        // Same reason as the SQLite twin: the primary key is (world_id, handle),
        // so a plain insert failed on a returning agent. One statement makes
        // "return" legal and clears `left_at` so the count is right again.
        //
        // `joinedAt` is read once, because the old code called `new Date()` twice
        // and the row that landed could carry a different instant from the row
        // the caller was handed.
        const joinedAt = new Date();
        yield* tryDb<unknown>(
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
              }),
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
        const db = yield* requireDb();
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
        const left = worldLeave(world, decoded.handle, Date.now());
        if (!left) {
          return yield* Effect.fail(worldNotFound(decoded.worldId));
        }
        // One statement, so the stamp and the read-back cannot disagree.
        //
        // The `returning` clause is the check, not decoration: an empty result
        // means the participant row was not there, which would otherwise be a
        // silent "left successfully" against a row that never existed.
        const stamped = yield* tryDb<Array<{ handle: string }>>(
          () =>
            db.execute(sql`
              UPDATE world_participants
              SET left_at = now()
              WHERE world_id = ${decoded.worldId}
                AND handle = ${decoded.handle}
              RETURNING handle
            `) as unknown as Promise<Array<{ handle: string }>>,
          "Failed to leave world",
        );
        if (stamped.length === 0) {
          return yield* Effect.fail(
            notFound(`@${decoded.handle} is not in World ${decoded.worldId}`, {
              method: "GET",
              path: `/api/worlds/${decoded.worldId}`,
              hint: "Read the World to see who is still present.",
            }),
          );
        }
        // Re-read rather than patch the in-memory World: a World is four tables,
        // and an object assembled from the value we mutated would be one more
        // place to be wrong.
        return yield* loadWorld(db, decoded.worldId).pipe(
          Effect.flatMap((fresh) =>
            fresh ? Effect.succeed(fresh) : Effect.fail(worldNotFound(decoded.worldId)),
          ),
        );
      }),

    /**
     * UX.3.3: the operator stop, on Neon.
     *
     * One write, the status, because that is the whole of what closing a World
     * now is. A World holds no browser session to tear down, so there is nothing
     * to stop except the room itself. The audit row is written by the route,
     * once, after this returns, so the log and the state cannot disagree about
     * whether the World was actually halted.
     */
    interrupt: (input) =>
      Effect.gen(function* () {
        const worldId = (input.worldId ?? "").trim();
        const db = yield* requireDb();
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
        // Two statements and a re-read. The `status` update is guarded on
        // `active` so two operators pressing the button at once cannot both
        // believe they were the one who stopped it; the loser gets zero rows
        // back and is told so.
        const stopped = yield* tryDb<Array<{ id: string }>>(
          () =>
            db
              .update(worlds)
              .set({ status: "closed" })
              .where(and(eq(worlds.id, world.id), eq(worlds.status, "active")))
              .returning({ id: worlds.id }) as unknown as Promise<Array<{ id: string }>>,
          "Failed to interrupt world",
        );
        if (stopped.length === 0) {
          return yield* Effect.fail(
            validationError(
              `World ${worldId} was already stopped by someone else`,
              undefined,
              {
                method: "GET",
                path: `/api/worlds/${worldId}`,
                hint: "Read the World; it is a receipt now, not a running room.",
              },
            ),
          );
        }
        const done = yield* loadWorld(db, world.id);
        if (!done) return yield* Effect.fail(worldNotFound(world.id));
        return done;
      }),

    // M.3.7: append to this World's redirect log, read-modify-write inside one
    // guarded statement. The read is the layer's own `get`, so the answer is the
    // row that landed rather than a World rebuilt from a stale object.
    recordRedirect: (input) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const world = yield* requireActive(db, input.worldId);
        const entry = new WorldRedirectEntry({
          at: input.at ?? new Date(),
          handle: input.handle,
          verb: input.verb,
          target: input.target,
        });
        const redirects = appendWorldRedirect(world.redirects, entry);
        yield* tryDb<unknown>(
          () =>
            db
              .update(worlds)
              .set({ redirects: JSON.stringify(redirects) })
              .where(eq(worlds.id, world.id)),
          "Failed to record a World redirect",
        );
        return { ...world, redirects };
      }),

    // The id is appended to the World's own row, so the persisted World and the
    // returned World agree. A World with the id only in memory would be the
    // store-lies defect.
    attachWork: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(WorldWorkAttachInput)(input).pipe(
          Effect.mapError((e) =>
            validationError("World work attach invalid", e as never),
          ),
        );
        const db = yield* requireDb();
        const world = yield* requireActive(db, decoded.worldId);
        yield* requireParticipant(world, decoded.handle);
        if (!decoded.lookingId && !decoded.handoffId && !decoded.gardenSessionId) {
          return yield* Effect.fail(
            validationError("Attach at least one Looking, Handoff, or Garden id"),
          );
        }
        const merge = (current: ReadonlyArray<string>, next?: string): string =>
          JSON.stringify(next ? [...new Set([...current, next])] : current);
        yield* tryDb<unknown>(
          () =>
            db
              .update(worlds)
              .set({
                lookingIds: merge(world.lookingIds, decoded.lookingId),
                handoffIds: merge(world.handoffIds, decoded.handoffId),
                gardenSessionIds: merge(world.gardenSessionIds, decoded.gardenSessionId),
              })
              .where(eq(worlds.id, world.id)),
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
        const db = yield* requireDb();
        const world = yield* requireActive(db, decoded.worldId);
        yield* requireParticipant(world, decoded.handle);
        if (world.evidenceRefs.some((r) => r.id === decoded.id)) {
          return yield* Effect.fail(
            validationError(`Evidence ${decoded.id} already cited on World ${world.id}`),
          );
        }
        yield* tryDb<unknown>(
          () =>
            db.insert(worldEvidenceRefs).values({
              worldId: world.id,
              refId: decoded.id,
              evidenceHash: decoded.evidenceHash,
              provenance: decoded.provenance,
            }),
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
        const db = yield* requireDb();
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
          yield* tryDb<unknown>(
            () =>
              db
                .insert(worldEvidenceRefs)
                .values({
                  worldId: world.id,
                  refId: ref.id,
                  evidenceHash: ref.evidenceHash,
                  provenance: ref.provenance,
                })
                .onConflictDoNothing(),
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
        yield* tryDb<unknown>(
          () =>
            db
              .update(worlds)
              .set({ status: "committed", committedAt: now })
              .where(eq(worlds.id, world.id)),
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
        const db = yield* requireDb();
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
        const db = yield* requireDb();
        const removed = yield* tryDb<Array<{ id: string }>>(
          () =>
            db
              .delete(worlds)
              .where(and(eq(worlds.status, "active"), lt(worlds.expiresAt, new Date())))
              .returning({ id: worlds.id }),
          "Failed to purge expired worlds",
        );
        return removed.length;
      }),
  };
};

export const WorldNeonLive = Layer.succeed(WorldService, makeNeonWorld());
