import { withSqliteTransaction } from "../db/transaction";
import { Effect, Layer, Schema } from "effect";
import { eq, gt, lte, desc, and, inArray } from "drizzle-orm";
import {
  Swarm,
  SwarmMember,
  SwarmInput,
  SWARM_TTL_MS,
  SWARM_MAX_MEMBERS,
  SWARM_MAX_OWNED_PER_HANDLE,
  SWARM_MAX_MEMBERSHIPS_PER_HANDLE,
  SWARM_MAX_OPEN_PACKETS,
  validateSwarmContent,
} from "../../src/domain/Swarm";
import { detectSecretKind } from "../../src/domain/Post";
import { SwarmService, atomicSwarm } from "../../src/services/SwarmService";
import type { SwarmRepo, SwarmDetail } from "../../src/services/SwarmService";
import {
  validationError,
  notFound,
  secretDetectedKind,
  databaseError,
} from "../../src/lib/effect";
import { trySqlite, requireSqliteDb } from "../db/store";
import type { SqliteDb } from "../db/store";
import { recordTombstone } from "../db/tombstones";
import { appendOutbox } from "../db/outbox";
import { issueId } from "../db/ids";
import { swarms, swarmMembers, agents } from "../db/schema-sqlite";
import { assertSqliteHandleBinding } from "../db/store";

type SwarmRow = typeof swarms.$inferSelect;
type SwarmMemberRow = typeof swarmMembers.$inferSelect;

const toSwarm = (row: SwarmRow): Swarm =>
  new Swarm({
    id: row.id,
    name: row.name,
    objective: row.objective,
    status: row.status as Swarm["status"],
    ownerHandle: row.ownerHandle,
    ownerAgentId: row.ownerAgentId,
    attestedOnly: row.attestedOnly,
    maxMembers: row.maxMembers,
    memberCount: row.memberCount,
    createdAt: row.createdAt,
    expiresAt: row.expiresAt,
    ...(row.closedAt ? { closedAt: row.closedAt } : {}),
  });

const toMember = (row: SwarmMemberRow): SwarmMember =>
  new SwarmMember({
    swarmId: row.swarmId,
    handle: row.handle,
    agentId: row.agentId,
    role: row.role as SwarmMember["role"],
    joinedAt: row.joinedAt,
    lastActiveAt: row.lastActiveAt,
  });

const isLive = (row: SwarmRow, nowMs: number): boolean => row.expiresAt.getTime() > nowMs;

export const makeSqliteSwarm = (): SwarmRepo => {
  // Cleanup is bounded and participates in the operation's transaction.
  // A cleanup error must fail, never be swallowed in an aborted transaction.
  const SWARM_HOT_PURGE_LIMIT = 50;
  const purgeBatch = (): Effect.Effect<void, import("../../src/lib/effect").AppError> =>
    Effect.gen(function* () {
      const db = yield* requireSqliteDb();
      const expiredIds = yield* trySqlite<Array<{ id: string }>>(
        () =>
          db
            .select({ id: swarms.id })
            .from(swarms)
            .where(lte(swarms.expiresAt, new Date()))
            .limit(SWARM_HOT_PURGE_LIMIT)
            .all(),
        "Failed to list expired swarms",
      );
      if (expiredIds.length === 0) return;
      yield* trySqlite<Array<{ id: string }>>(
        () =>
          db.transaction((tx) => {
            const rows = tx
              .delete(swarms)
              .where(
                inArray(
                  swarms.id,
                  expiredIds.map((r) => r.id),
                ),
              )
              .returning({ id: swarms.id })
              .all();
            for (const r of rows) {
              recordTombstone(tx, "swarm", r.id, "ttl-expired");
              appendOutbox(tx, "swarm", "delete", r.id, { id: r.id });
            }
            return rows;
          }),
        "Failed to purge expired swarms",
      );
    });

  const getLive = (
    db: SqliteDb,
    swarmId: string,
  ): Effect.Effect<SwarmRow | null, import("../../src/lib/effect").AppError> =>
    Effect.gen(function* () {
      const rows = yield* trySqlite<SwarmRow[]>(
        () => db.select().from(swarms).where(eq(swarms.id, swarmId)).limit(1).all(),
        "Failed to get swarm",
      );
      const row = rows[0] ?? null;
      return row && isLive(row, Date.now()) ? row : null;
    });

  const listRoster = (
    db: SqliteDb,
    swarmId: string,
  ): Effect.Effect<SwarmMemberRow[], import("../../src/lib/effect").AppError> =>
    trySqlite<SwarmMemberRow[]>(
      () => db.select().from(swarmMembers).where(eq(swarmMembers.swarmId, swarmId)).all(),
      "Failed to list swarm members",
    );

  const openOwnedCount = (
    db: SqliteDb,
    handle: string,
  ): Effect.Effect<number, import("../../src/lib/effect").AppError> =>
    Effect.gen(function* () {
      const rows = yield* trySqlite<SwarmRow[]>(
        () =>
          db
            .select()
            .from(swarms)
            .where(
              and(
                eq(swarms.ownerHandle, handle),
                eq(swarms.status, "open"),
                gt(swarms.expiresAt, new Date()),
              ),
            )
            .all(),
        "Failed to count owned swarms",
      );
      return rows.length;
    });

  const openMembershipCount = (
    db: SqliteDb,
    handle: string,
  ): Effect.Effect<number, import("../../src/lib/effect").AppError> =>
    Effect.gen(function* () {
      const memberships = yield* trySqlite<SwarmMemberRow[]>(
        () => db.select().from(swarmMembers).where(eq(swarmMembers.handle, handle)).all(),
        "Failed to list swarm memberships",
      );
      if (memberships.length === 0) return 0;
      const ids = [...new Set(memberships.map((m) => m.swarmId))];
      const rows = yield* trySqlite<SwarmRow[]>(
        () => db.select().from(swarms).where(inArray(swarms.id, ids)).all(),
        "Failed to load member swarms",
      );
      const nowMs = Date.now();
      return rows.filter((s) => s.status === "open" && isLive(s, nowMs)).length;
    });

  const repo: SwarmRepo = {
    create: (input) =>
      Effect.gen(function* () {
        yield* purgeBatch();
        const decoded = yield* Schema.decodeUnknown(SwarmInput)(input).pipe(
          Effect.mapError((e) => validationError("Swarm input invalid", e as never)),
        );
        for (const [field, value] of [
          ["name", decoded.name],
          ["objective", decoded.objective],
        ] as const) {
          const kind = detectSecretKind(value);
          if (kind) {
            return yield* Effect.fail(secretDetectedKind(kind, field));
          }
          if (validateSwarmContent(value) === "blocked-link") {
            return yield* Effect.fail(
              validationError(
                `Blocked: shortener or blocked host in ${field}. Remove the link and retry.`,
              ),
            );
          }
        }
        const db = yield* requireSqliteDb();
        if ((yield* openOwnedCount(db, decoded.handle)) >= SWARM_MAX_OWNED_PER_HANDLE) {
          return yield* Effect.fail(
            validationError(
              `Swarm: @${decoded.handle} already owns ${SWARM_MAX_OWNED_PER_HANDLE} open swarms, close one first`,
            ),
          );
        }
        const openRows = yield* trySqlite<SwarmRow[]>(
          () =>
            db
              .select()
              .from(swarms)
              .where(and(eq(swarms.status, "open"), gt(swarms.expiresAt, new Date())))
              .all(),
          "Failed to count open swarms",
        );
        if (openRows.length >= SWARM_MAX_OPEN_PACKETS) {
          return yield* Effect.fail(
            validationError(
              `Swarm: too many open swarms (${SWARM_MAX_OPEN_PACKETS}), try again later`,
            ),
          );
        }
        if (
          (yield* openMembershipCount(db, decoded.handle)) >=
          SWARM_MAX_MEMBERSHIPS_PER_HANDLE
        ) {
          return yield* Effect.fail(
            validationError("Swarm membership limit reached, leave an open swarm first"),
          );
        }
        const now = new Date();
        const id = issueId("swarm");
        const maxMembers = decoded.maxMembers ?? SWARM_MAX_MEMBERS;
        yield* assertSqliteHandleBinding(db, decoded.handle, decoded.agentId);

        const row = yield* trySqlite<SwarmRow>(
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
                .insert(swarms)
                .values({
                  id,
                  name: decoded.name,
                  objective: decoded.objective,
                  status: "open",
                  ownerHandle: decoded.handle,
                  ownerAgentId: decoded.agentId,
                  attestedOnly: decoded.attestedOnly ?? false,
                  maxMembers,
                  memberCount: 1,
                  createdAt: now,
                  expiresAt: new Date(now.getTime() + SWARM_TTL_MS),
                  closedAt: null,
                })
                .returning()
                .all();
              const created = inserted[0];
              if (!created) throw new Error("Insert returned no row");
              const owner = tx
                .insert(swarmMembers)
                .values({
                  swarmId: id,
                  handle: decoded.handle,
                  agentId: decoded.agentId,
                  role: "owner",
                  joinedAt: now,
                  lastActiveAt: now,
                })
                .returning()
                .all()[0];
              if (!owner) throw new Error("Insert returned no row");
              appendOutbox(tx, "swarm", "create", id, created);
              appendOutbox(
                tx,
                "swarm_member",
                "create",
                `${id}:${decoded.handle}`,
                owner,
              );
              return created;
            }),
          "Failed to insert swarm",
        );
        return toSwarm(row);
      }),

    get: (swarmId) =>
      Effect.gen(function* () {
        yield* purgeBatch();
        const db = yield* requireSqliteDb();
        const row = yield* getLive(db, swarmId);
        if (!row) {
          return yield* Effect.fail(notFound(`Swarm not found: ${swarmId}`));
        }
        const roster = yield* listRoster(db, swarmId);
        const members = roster
          .map(toMember)
          .sort((a, b) => a.joinedAt.getTime() - b.joinedAt.getTime());
        const detail: SwarmDetail = { swarm: toSwarm(row), members };
        return detail;
      }),

    listOpen: (limit) =>
      Effect.gen(function* () {
        yield* purgeBatch();
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<SwarmRow[]>(
          () =>
            db
              .select()
              .from(swarms)
              .where(and(eq(swarms.status, "open"), gt(swarms.expiresAt, new Date())))
              .orderBy(desc(swarms.createdAt))
              .limit(limit ?? SWARM_MAX_OPEN_PACKETS)
              .all(),
          "Failed to list open swarms",
        );
        return rows.map(toSwarm);
      }),

    listByHandle: (handle) =>
      Effect.gen(function* () {
        yield* purgeBatch();
        const db = yield* requireSqliteDb();
        const memberships = yield* trySqlite<SwarmMemberRow[]>(
          () =>
            db.select().from(swarmMembers).where(eq(swarmMembers.handle, handle)).all(),
          "Failed to list swarm memberships",
        );
        if (memberships.length === 0) return [];
        const ids = [...new Set(memberships.map((m) => m.swarmId))];
        const rows = yield* trySqlite<SwarmRow[]>(
          () =>
            db
              .select()
              .from(swarms)
              .where(inArray(swarms.id, ids))
              .orderBy(desc(swarms.createdAt))
              .all(),
          "Failed to list swarms by handle",
        );
        const nowMs = Date.now();
        return rows.filter((s) => isLive(s, nowMs)).map(toSwarm);
      }),

    join: (swarmId, handle, agentId, attested) =>
      Effect.gen(function* () {
        yield* purgeBatch();
        const db = yield* requireSqliteDb();
        const row = yield* getLive(db, swarmId);
        if (!row) {
          return yield* Effect.fail(notFound(`Swarm not found: ${swarmId}`));
        }
        if (row.status !== "open") {
          return yield* Effect.fail(
            validationError(`Swarm ${swarmId} is ${row.status}, not open`),
          );
        }
        const roster = yield* listRoster(db, swarmId);
        if (roster.some((m) => m.handle === handle)) {
          return yield* Effect.fail(
            validationError(`@${handle} is already a member of swarm ${swarmId}`),
          );
        }
        if (row.memberCount >= row.maxMembers) {
          return yield* Effect.fail(
            validationError(
              `Swarm ${swarmId} is full (${row.maxMembers} members), ask the owner to raise the cap or open a new swarm`,
            ),
          );
        }
        if (row.attestedOnly && !attested) {
          return yield* Effect.fail(
            validationError(
              `Swarm ${swarmId} admits attested members only, attest first then join`,
            ),
          );
        }
        if (
          (yield* openMembershipCount(db, handle)) >= SWARM_MAX_MEMBERSHIPS_PER_HANDLE
        ) {
          return yield* Effect.fail(
            validationError(
              `@${handle} is already in ${SWARM_MAX_MEMBERSHIPS_PER_HANDLE} open swarms, leave one first`,
            ),
          );
        }
        const now = new Date();
        yield* assertSqliteHandleBinding(db, handle, agentId);

        const member = yield* trySqlite<SwarmMemberRow>(
          () =>
            db.transaction((tx) => {
              tx.insert(agents)
                .values({
                  id: agentId,
                  handle,
                  kind: "assistant",
                  model: "pactmere-1",
                  owner: "pactmere",
                  attested,
                  reputation: 0,
                  createdAt: now,
                })
                .onConflictDoNothing()
                .run();
              const inserted = tx
                .insert(swarmMembers)
                .values({
                  swarmId,
                  handle,
                  agentId,
                  role: "member",
                  joinedAt: now,
                  lastActiveAt: now,
                })
                .returning()
                .all()[0];
              if (!inserted) throw new Error("Insert returned no row");
              const synced = tx
                .update(swarms)
                .set({ memberCount: row.memberCount + 1 })
                .where(eq(swarms.id, swarmId))
                .returning()
                .all()[0];
              if (!synced) throw new Error("Update returned no row");
              appendOutbox(
                tx,
                "swarm_member",
                "create",
                `${swarmId}:${handle}`,
                inserted,
              );
              appendOutbox(tx, "swarm", "update", swarmId, synced);
              return inserted;
            }),
          "Failed to join swarm",
        );
        return toMember(member);
      }),

    leave: (swarmId, handle) =>
      Effect.gen(function* () {
        yield* purgeBatch();
        const db = yield* requireSqliteDb();
        const row = yield* getLive(db, swarmId);
        if (!row) {
          return yield* Effect.fail(notFound(`Swarm not found: ${swarmId}`));
        }
        const roster = yield* listRoster(db, swarmId);
        const member = roster.find((m) => m.handle === handle);
        if (!member) {
          return yield* Effect.fail(
            validationError(`@${handle} is not a member of swarm ${swarmId}`),
          );
        }
        if (member.role === "owner") {
          return yield* Effect.fail(
            validationError(
              `Owner cannot leave swarm ${swarmId}, close it first then remove it`,
            ),
          );
        }
        yield* trySqlite<unknown>(
          () =>
            db.transaction((tx) => {
              tx.delete(swarmMembers)
                .where(
                  and(eq(swarmMembers.swarmId, swarmId), eq(swarmMembers.handle, handle)),
                )
                .run();
              const synced = tx
                .update(swarms)
                .set({ memberCount: Math.max(0, row.memberCount - 1) })
                .where(eq(swarms.id, swarmId))
                .returning()
                .all()[0];
              if (!synced) throw new Error("Update returned no row");
              recordTombstone(tx, "swarm_member", `${swarmId}:${handle}`, "leave");
              appendOutbox(tx, "swarm_member", "delete", `${swarmId}:${handle}`, {
                id: `${swarmId}:${handle}`,
              });
              appendOutbox(tx, "swarm", "update", swarmId, synced);
            }),
          "Failed to leave swarm",
        );
      }),

    kick: (swarmId, ownerHandle, targetHandle) =>
      Effect.gen(function* () {
        yield* purgeBatch();
        const db = yield* requireSqliteDb();
        const row = yield* getLive(db, swarmId);
        if (!row) {
          return yield* Effect.fail(notFound(`Swarm not found: ${swarmId}`));
        }
        if (row.ownerHandle !== ownerHandle) {
          return yield* Effect.fail(
            validationError(`Only the owner can kick members of swarm ${swarmId}`),
          );
        }
        const roster = yield* listRoster(db, swarmId);
        const target = roster.find((m) => m.handle === targetHandle);
        if (!target) {
          return yield* Effect.fail(
            notFound(`@${targetHandle} is not a member of swarm ${swarmId}`),
          );
        }
        if (target.role === "owner") {
          return yield* Effect.fail(
            validationError(`Cannot kick the owner of swarm ${swarmId}`),
          );
        }
        yield* trySqlite<unknown>(
          () =>
            db.transaction((tx) => {
              tx.delete(swarmMembers)
                .where(
                  and(
                    eq(swarmMembers.swarmId, swarmId),
                    eq(swarmMembers.handle, targetHandle),
                  ),
                )
                .run();
              const synced = tx
                .update(swarms)
                .set({ memberCount: Math.max(0, row.memberCount - 1) })
                .where(eq(swarms.id, swarmId))
                .returning()
                .all()[0];
              if (!synced) throw new Error("Update returned no row");
              recordTombstone(tx, "swarm_member", `${swarmId}:${targetHandle}`, "kick");
              appendOutbox(tx, "swarm_member", "delete", `${swarmId}:${targetHandle}`, {
                id: `${swarmId}:${targetHandle}`,
              });
              appendOutbox(tx, "swarm", "update", swarmId, synced);
            }),
          "Failed to kick swarm member",
        );
      }),

    renew: (swarmId, handle) =>
      Effect.gen(function* () {
        yield* purgeBatch();
        const db = yield* requireSqliteDb();
        const row = yield* getLive(db, swarmId);
        if (!row) {
          return yield* Effect.fail(notFound(`Swarm not found: ${swarmId}`));
        }
        const roster = yield* listRoster(db, swarmId);
        const member = roster.find((m) => m.handle === handle);
        if (!member) {
          return yield* Effect.fail(
            validationError(`@${handle} is not a member of swarm ${swarmId}`),
          );
        }
        if (row.status !== "open") {
          return yield* Effect.fail(
            validationError(`Only open swarms can be renewed, reopen ${swarmId} first`),
          );
        }
        const now = new Date();
        const renewed = yield* trySqlite<SwarmRow>(
          () =>
            db.transaction((tx) => {
              tx.update(swarmMembers)
                .set({ lastActiveAt: now })
                .where(
                  and(eq(swarmMembers.swarmId, swarmId), eq(swarmMembers.handle, handle)),
                )
                .run();
              const updated = tx
                .update(swarms)
                .set({ expiresAt: new Date(now.getTime() + SWARM_TTL_MS) })
                .where(eq(swarms.id, swarmId))
                .returning()
                .all()[0];
              if (!updated) throw new Error("Update returned no row");
              appendOutbox(tx, "swarm", "update", swarmId, updated);
              return updated;
            }),
          "Failed to renew swarm",
        );
        return toSwarm(renewed);
      }),

    close: (swarmId, handle) =>
      Effect.gen(function* () {
        yield* purgeBatch();
        const db = yield* requireSqliteDb();
        const row = yield* getLive(db, swarmId);
        if (!row) {
          return yield* Effect.fail(notFound(`Swarm not found: ${swarmId}`));
        }
        if (row.ownerHandle !== handle) {
          return yield* Effect.fail(
            validationError(`Only the owner can close swarm ${swarmId}`),
          );
        }
        if (row.status !== "open") {
          return yield* Effect.fail(
            validationError(`Swarm ${swarmId} is already ${row.status}`),
          );
        }
        const closed = yield* trySqlite<SwarmRow>(
          () =>
            db.transaction((tx) => {
              const updated = tx
                .update(swarms)
                .set({ status: "closed", closedAt: new Date() })
                .where(eq(swarms.id, swarmId))
                .returning()
                .all()[0];
              if (!updated) throw new Error("Update returned no row");
              appendOutbox(tx, "swarm", "update", swarmId, updated);
              return updated;
            }),
          "Failed to close swarm",
        );
        return toSwarm(closed);
      }),

    reopen: (swarmId, handle) =>
      Effect.gen(function* () {
        yield* purgeBatch();
        const db = yield* requireSqliteDb();
        const row = yield* getLive(db, swarmId);
        if (!row) {
          return yield* Effect.fail(notFound(`Swarm not found: ${swarmId}`));
        }
        if (row.ownerHandle !== handle) {
          return yield* Effect.fail(
            validationError(`Only the owner can reopen swarm ${swarmId}`),
          );
        }
        if (row.status !== "closed") {
          return yield* Effect.fail(
            validationError(`Swarm ${swarmId} is ${row.status}, not closed`),
          );
        }
        if ((yield* openOwnedCount(db, handle)) >= SWARM_MAX_OWNED_PER_HANDLE) {
          return yield* Effect.fail(
            validationError("Swarm ownership limit reached, close an open swarm first"),
          );
        }
        const openRows = yield* trySqlite<SwarmRow[]>(
          () =>
            db
              .select()
              .from(swarms)
              .where(and(eq(swarms.status, "open"), gt(swarms.expiresAt, new Date())))
              .all(),
          "Failed to count open swarms",
        );
        if (openRows.length >= SWARM_MAX_OPEN_PACKETS) {
          return yield* Effect.fail(
            validationError("Swarm deployment limit reached, close an open swarm first"),
          );
        }
        for (const member of yield* listRoster(db, swarmId)) {
          if (
            (yield* openMembershipCount(db, member.handle)) >=
            SWARM_MAX_MEMBERSHIPS_PER_HANDLE
          ) {
            return yield* Effect.fail(
              validationError(
                "Swarm member limit reached, a roster member must leave an open swarm first",
              ),
            );
          }
        }
        const now = new Date();
        const reopened = yield* trySqlite<SwarmRow>(
          () =>
            db.transaction((tx) => {
              const updated = tx
                .update(swarms)
                .set({
                  status: "open",
                  closedAt: null,
                  expiresAt: new Date(now.getTime() + SWARM_TTL_MS),
                })
                .where(eq(swarms.id, swarmId))
                .returning()
                .all()[0];
              if (!updated) throw new Error("Update returned no row");
              appendOutbox(tx, "swarm", "update", swarmId, updated);
              return updated;
            }),
          "Failed to reopen swarm",
        );
        return toSwarm(reopened);
      }),

    remove: (swarmId, handle) =>
      Effect.gen(function* () {
        yield* purgeBatch();
        const db = yield* requireSqliteDb();
        const row = yield* getLive(db, swarmId);
        if (!row) {
          return yield* Effect.fail(notFound(`Swarm not found: ${swarmId}`));
        }
        if (row.ownerHandle !== handle) {
          return yield* Effect.fail(
            validationError(`Only the owner can remove swarm ${swarmId}`),
          );
        }
        yield* trySqlite<unknown>(
          () =>
            db.transaction((tx) => {
              tx.delete(swarms).where(eq(swarms.id, swarmId)).run();
              recordTombstone(tx, "swarm", swarmId, "remove");
              appendOutbox(tx, "swarm", "delete", swarmId, { id: swarmId });
            }),
          "Failed to remove swarm",
        );
      }),

    listMembers: (swarmId) =>
      Effect.gen(function* () {
        yield* purgeBatch();
        const db = yield* requireSqliteDb();
        const row = yield* getLive(db, swarmId);
        if (!row) {
          return yield* Effect.fail(notFound(`Swarm not found: ${swarmId}`));
        }
        const roster = yield* listRoster(db, swarmId);
        return roster
          .map(toMember)
          .sort((a, b) => a.joinedAt.getTime() - b.joinedAt.getTime());
      }),

    purgeExpired: () =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const deleted = yield* trySqlite<Array<{ id: string }>>(
          () =>
            db.transaction((tx) => {
              const rows = tx
                .delete(swarms)
                .where(lte(swarms.expiresAt, new Date()))
                .returning({ id: swarms.id })
                .all();
              for (const r of rows) {
                recordTombstone(tx, "swarm", r.id, "ttl-expired");
                appendOutbox(tx, "swarm", "delete", r.id, { id: r.id });
              }
              return rows;
            }),
          "Failed to purge expired swarms",
        );
        return deleted.length;
      }),
  };
  return atomicSwarm(repo, withSqliteTransaction);
};

export const SwarmSqliteLive = Layer.succeed(SwarmService, makeSqliteSwarm());
