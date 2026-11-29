import { withNeonTransaction } from "./StoreTransaction";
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
} from "../domain/Swarm";
import { detectSecretKind } from "../domain/Post";
import { SwarmService, atomicSwarm } from "./SwarmService";
import type { SwarmRepo, SwarmDetail } from "./SwarmService";
import type { Db } from "./Db";
import {
  validationError,
  notFound,
  secretDetectedKind,
  databaseError,
} from "../lib/effect";
import { tryDb, requireDb } from "./neonEffect";
import { swarms, swarmMembers, agents } from "../db/schema";
import { assertHandleBinding } from "../lib/agentBinding";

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

export const makeNeonSwarm = (): SwarmRepo => {
  // Cleanup is bounded and participates in the operation's transaction.
  // A cleanup error must fail, never be swallowed in an aborted transaction.
  const SWARM_HOT_PURGE_LIMIT = 50;
  const purgeBatch = (): Effect.Effect<void, import("../lib/effect").AppError> =>
    Effect.gen(function* () {
      const db = yield* requireDb();
      const expiredIds = yield* tryDb<Array<{ id: string }>>(
        () =>
          db
            .select({ id: swarms.id })
            .from(swarms)
            .where(lte(swarms.expiresAt, new Date()))
            .limit(SWARM_HOT_PURGE_LIMIT),
        "Failed to list expired swarms",
      );
      if (expiredIds.length === 0) return;
      yield* tryDb<Array<{ id: string }>>(
        () =>
          db
            .delete(swarms)
            .where(
              inArray(
                swarms.id,
                expiredIds.map((r) => r.id),
              ),
            )
            .returning({ id: swarms.id }),
        "Failed to purge expired swarms",
      );
    });

  const getLive = (
    db: Db,
    swarmId: string,
  ): Effect.Effect<SwarmRow | null, import("../lib/effect").AppError> =>
    Effect.gen(function* () {
      const rows = yield* tryDb<SwarmRow[]>(
        () => db.select().from(swarms).where(eq(swarms.id, swarmId)).limit(1),
        "Failed to get swarm",
      );
      const row = rows[0] ?? null;
      return row && isLive(row, Date.now()) ? row : null;
    });

  const listRoster = (
    db: Db,
    swarmId: string,
  ): Effect.Effect<SwarmMemberRow[], import("../lib/effect").AppError> =>
    tryDb<SwarmMemberRow[]>(
      () => db.select().from(swarmMembers).where(eq(swarmMembers.swarmId, swarmId)),
      "Failed to list swarm members",
    );

  const openOwnedCount = (
    db: Db,
    handle: string,
  ): Effect.Effect<number, import("../lib/effect").AppError> =>
    Effect.gen(function* () {
      const rows = yield* tryDb<SwarmRow[]>(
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
            ),
        "Failed to count owned swarms",
      );
      return rows.length;
    });

  const openMembershipCount = (
    db: Db,
    handle: string,
  ): Effect.Effect<number, import("../lib/effect").AppError> =>
    Effect.gen(function* () {
      const memberships = yield* tryDb<SwarmMemberRow[]>(
        () => db.select().from(swarmMembers).where(eq(swarmMembers.handle, handle)),
        "Failed to list swarm memberships",
      );
      if (memberships.length === 0) return 0;
      const ids = [...new Set(memberships.map((m) => m.swarmId))];
      const rows = yield* tryDb<SwarmRow[]>(
        () => db.select().from(swarms).where(inArray(swarms.id, ids)),
        "Failed to load member swarms",
      );
      const nowMs = Date.now();
      return rows.filter((s) => s.status === "open" && isLive(s, nowMs)).length;
    });

  const upsertAgent = (
    db: Db,
    agentId: string,
    handle: string,
    attested: boolean,
  ): Effect.Effect<unknown, import("../lib/effect").AppError> =>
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
              attested,
            })
            .onConflictDoNothing(),
        "Failed to upsert agent for swarm",
      );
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
        const db = yield* requireDb();
        if ((yield* openOwnedCount(db, decoded.handle)) >= SWARM_MAX_OWNED_PER_HANDLE) {
          return yield* Effect.fail(
            validationError(
              `Swarm: @${decoded.handle} already owns ${SWARM_MAX_OWNED_PER_HANDLE} open swarms, close one first`,
            ),
          );
        }
        const openRows = yield* tryDb<SwarmRow[]>(
          () =>
            db
              .select()
              .from(swarms)
              .where(and(eq(swarms.status, "open"), gt(swarms.expiresAt, new Date()))),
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
        const id = `swarm_${crypto.randomUUID()}`;
        const maxMembers = decoded.maxMembers ?? SWARM_MAX_MEMBERS;
        yield* upsertAgent(db, decoded.agentId, decoded.handle, true);
        const inserted = yield* tryDb<SwarmRow[]>(
          () =>
            db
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
              })
              .returning(),
          "Failed to insert swarm",
        );
        const row = inserted[0];
        if (!row) return yield* Effect.fail(databaseError("Insert returned no row"));
        yield* tryDb<unknown>(
          () =>
            db.insert(swarmMembers).values({
              swarmId: id,
              handle: decoded.handle,
              agentId: decoded.agentId,
              role: "owner",
              joinedAt: now,
              lastActiveAt: now,
            }),
          "Failed to insert swarm owner",
        );
        return toSwarm(row);
      }),

    get: (swarmId) =>
      Effect.gen(function* () {
        yield* purgeBatch();
        const db = yield* requireDb();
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
        const db = yield* requireDb();
        const rows = yield* tryDb<SwarmRow[]>(
          () =>
            db
              .select()
              .from(swarms)
              .where(and(eq(swarms.status, "open"), gt(swarms.expiresAt, new Date())))
              .orderBy(desc(swarms.createdAt))
              .limit(limit ?? SWARM_MAX_OPEN_PACKETS),
          "Failed to list open swarms",
        );
        return rows.map(toSwarm);
      }),

    listByHandle: (handle) =>
      Effect.gen(function* () {
        yield* purgeBatch();
        const db = yield* requireDb();
        const memberships = yield* tryDb<SwarmMemberRow[]>(
          () => db.select().from(swarmMembers).where(eq(swarmMembers.handle, handle)),
          "Failed to list swarm memberships",
        );
        if (memberships.length === 0) return [];
        const ids = [...new Set(memberships.map((m) => m.swarmId))];
        const rows = yield* tryDb<SwarmRow[]>(
          () =>
            db
              .select()
              .from(swarms)
              .where(inArray(swarms.id, ids))
              .orderBy(desc(swarms.createdAt)),
          "Failed to list swarms by handle",
        );
        const nowMs = Date.now();
        return rows.filter((s) => isLive(s, nowMs)).map(toSwarm);
      }),

    join: (swarmId, handle, agentId, attested) =>
      Effect.gen(function* () {
        yield* purgeBatch();
        const db = yield* requireDb();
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
        yield* upsertAgent(db, agentId, handle, attested);
        const inserted = yield* tryDb<SwarmMemberRow[]>(
          () =>
            db
              .insert(swarmMembers)
              .values({
                swarmId,
                handle,
                agentId,
                role: "member",
                joinedAt: now,
                lastActiveAt: now,
              })
              .returning(),
          "Failed to join swarm",
        );
        const member = inserted[0];
        if (!member) return yield* Effect.fail(databaseError("Insert returned no row"));
        yield* tryDb<unknown>(
          () =>
            db
              .update(swarms)
              .set({ memberCount: row.memberCount + 1 })
              .where(eq(swarms.id, swarmId)),
          "Failed to sync swarm member count",
        );
        return toMember(member);
      }),

    leave: (swarmId, handle) =>
      Effect.gen(function* () {
        yield* purgeBatch();
        const db = yield* requireDb();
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
        yield* tryDb<unknown>(
          () =>
            db
              .delete(swarmMembers)
              .where(
                and(eq(swarmMembers.swarmId, swarmId), eq(swarmMembers.handle, handle)),
              ),
          "Failed to leave swarm",
        );
        yield* tryDb<unknown>(
          () =>
            db
              .update(swarms)
              .set({ memberCount: Math.max(0, row.memberCount - 1) })
              .where(eq(swarms.id, swarmId)),
          "Failed to sync swarm member count",
        );
      }),

    kick: (swarmId, ownerHandle, targetHandle) =>
      Effect.gen(function* () {
        yield* purgeBatch();
        const db = yield* requireDb();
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
        yield* tryDb<unknown>(
          () =>
            db
              .delete(swarmMembers)
              .where(
                and(
                  eq(swarmMembers.swarmId, swarmId),
                  eq(swarmMembers.handle, targetHandle),
                ),
              ),
          "Failed to kick swarm member",
        );
        yield* tryDb<unknown>(
          () =>
            db
              .update(swarms)
              .set({ memberCount: Math.max(0, row.memberCount - 1) })
              .where(eq(swarms.id, swarmId)),
          "Failed to sync swarm member count",
        );
      }),

    renew: (swarmId, handle) =>
      Effect.gen(function* () {
        yield* purgeBatch();
        const db = yield* requireDb();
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
        yield* tryDb<unknown>(
          () =>
            db
              .update(swarmMembers)
              .set({ lastActiveAt: now })
              .where(
                and(eq(swarmMembers.swarmId, swarmId), eq(swarmMembers.handle, handle)),
              ),
          "Failed to touch swarm member",
        );
        const updated = yield* tryDb<SwarmRow[]>(
          () =>
            db
              .update(swarms)
              .set({ expiresAt: new Date(now.getTime() + SWARM_TTL_MS) })
              .where(eq(swarms.id, swarmId))
              .returning(),
          "Failed to renew swarm",
        );
        const renewed = updated[0];
        if (!renewed) return yield* Effect.fail(databaseError("Update returned no row"));
        return toSwarm(renewed);
      }),

    close: (swarmId, handle) =>
      Effect.gen(function* () {
        yield* purgeBatch();
        const db = yield* requireDb();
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
        const updated = yield* tryDb<SwarmRow[]>(
          () =>
            db
              .update(swarms)
              .set({ status: "closed", closedAt: new Date() })
              .where(eq(swarms.id, swarmId))
              .returning(),
          "Failed to close swarm",
        );
        const closed = updated[0];
        if (!closed) return yield* Effect.fail(databaseError("Update returned no row"));
        return toSwarm(closed);
      }),

    reopen: (swarmId, handle) =>
      Effect.gen(function* () {
        yield* purgeBatch();
        const db = yield* requireDb();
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
        const openRows = yield* tryDb<SwarmRow[]>(
          () =>
            db
              .select()
              .from(swarms)
              .where(and(eq(swarms.status, "open"), gt(swarms.expiresAt, new Date()))),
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
        const updated = yield* tryDb<SwarmRow[]>(
          () =>
            db
              .update(swarms)
              .set({
                status: "open",
                closedAt: null,
                expiresAt: new Date(now.getTime() + SWARM_TTL_MS),
              })
              .where(eq(swarms.id, swarmId))
              .returning(),
          "Failed to reopen swarm",
        );
        const reopened = updated[0];
        if (!reopened) return yield* Effect.fail(databaseError("Update returned no row"));
        return toSwarm(reopened);
      }),

    remove: (swarmId, handle) =>
      Effect.gen(function* () {
        yield* purgeBatch();
        const db = yield* requireDb();
        const row = yield* getLive(db, swarmId);
        if (!row) {
          return yield* Effect.fail(notFound(`Swarm not found: ${swarmId}`));
        }
        if (row.ownerHandle !== handle) {
          return yield* Effect.fail(
            validationError(`Only the owner can remove swarm ${swarmId}`),
          );
        }
        yield* tryDb<unknown>(
          () => db.delete(swarms).where(eq(swarms.id, swarmId)),
          "Failed to remove swarm",
        );
      }),

    listMembers: (swarmId) =>
      Effect.gen(function* () {
        yield* purgeBatch();
        const db = yield* requireDb();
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
        const db = yield* requireDb();
        const deleted = yield* tryDb<Array<{ id: string }>>(
          () =>
            db
              .delete(swarms)
              .where(lte(swarms.expiresAt, new Date()))
              .returning({ id: swarms.id }),
          "Failed to purge expired swarms",
        );
        return deleted.length;
      }),
  };
  return atomicSwarm(repo, withNeonTransaction);
};

export const SwarmNeonLive = Layer.succeed(SwarmService, makeNeonSwarm());
