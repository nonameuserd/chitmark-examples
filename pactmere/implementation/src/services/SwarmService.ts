import { Effect, Layer, Context, Schema } from "effect";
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
import type { AppError } from "../lib/effect";
import { validationError, notFound, secretDetectedKind } from "../lib/effect";

export interface SwarmDetail {
  readonly swarm: Swarm;
  readonly members: ReadonlyArray<SwarmMember>;
}

export interface SwarmRepo {
  readonly create: (input: SwarmInput) => Effect.Effect<Swarm, AppError>;
  readonly get: (swarmId: string) => Effect.Effect<SwarmDetail, AppError>;
  readonly listOpen: (limit?: number) => Effect.Effect<ReadonlyArray<Swarm>, AppError>;
  readonly listByHandle: (
    handle: string,
  ) => Effect.Effect<ReadonlyArray<Swarm>, AppError>;
  readonly join: (
    swarmId: string,
    handle: string,
    agentId: string,
    attested: boolean,
  ) => Effect.Effect<SwarmMember, AppError>;
  readonly leave: (swarmId: string, handle: string) => Effect.Effect<void, AppError>;
  readonly kick: (
    swarmId: string,
    ownerHandle: string,
    targetHandle: string,
  ) => Effect.Effect<void, AppError>;
  readonly renew: (swarmId: string, handle: string) => Effect.Effect<Swarm, AppError>;
  readonly close: (swarmId: string, handle: string) => Effect.Effect<Swarm, AppError>;
  readonly reopen: (swarmId: string, handle: string) => Effect.Effect<Swarm, AppError>;
  readonly remove: (swarmId: string, handle: string) => Effect.Effect<void, AppError>;
  readonly listMembers: (
    swarmId: string,
  ) => Effect.Effect<ReadonlyArray<SwarmMember>, AppError>;
  readonly purgeExpired: () => Effect.Effect<number, AppError>;
}

/** Reads of a detail and all lifecycle writes share one store transaction.
 * The store must serialize quota checks with membership and count writes.
 * Bounded expiry cleanup is part of each store operation.
 */
export const atomicSwarm = (
  repo: SwarmRepo,
  atomic: <A>(effect: Effect.Effect<A, AppError>) => Effect.Effect<A, AppError>,
): SwarmRepo => ({
  ...repo,
  listOpen: (...args) => atomic(repo.listOpen(...args)),
  listByHandle: (...args) => atomic(repo.listByHandle(...args)),
  create: (...args) => atomic(repo.create(...args)),
  get: (...args) => atomic(repo.get(...args)),
  join: (...args) => atomic(repo.join(...args)),
  leave: (...args) => atomic(repo.leave(...args)),
  kick: (...args) => atomic(repo.kick(...args)),
  renew: (...args) => atomic(repo.renew(...args)),
  close: (...args) => atomic(repo.close(...args)),
  reopen: (...args) => atomic(repo.reopen(...args)),
  remove: (...args) => atomic(repo.remove(...args)),
  listMembers: (...args) => atomic(repo.listMembers(...args)),
  purgeExpired: () => atomic(repo.purgeExpired()),
});

export class SwarmService extends Context.Tag("SwarmService")<
  SwarmService,
  SwarmRepo
>() {}

export const makeMemorySwarm = (): SwarmRepo => {
  const swarms = new Map<string, Swarm>();
  const members = new Map<string, Map<string, SwarmMember>>();

  const isExpired = (swarm: Swarm): boolean => swarm.expiresAt.getTime() <= Date.now();

  const purge = (): number => {
    const now = Date.now();
    let removed = 0;
    for (const [id, swarm] of swarms) {
      if (swarm.expiresAt.getTime() <= now) {
        swarms.delete(id);
        members.delete(id);
        removed++;
      }
    }
    return removed;
  };

  /** Fetch a live swarm. Expired rows are deleted and treated as gone. */
  const getLive = (swarmId: string): Swarm | null => {
    const swarm = swarms.get(swarmId) ?? null;
    if (!swarm) return null;
    if (isExpired(swarm)) {
      swarms.delete(swarmId);
      members.delete(swarmId);
      return null;
    }
    return swarm;
  };

  const setMemberCount = (swarm: Swarm, memberCount: number): Swarm => {
    const next = new Swarm({ ...swarm, memberCount });
    swarms.set(swarm.id, next);
    return next;
  };

  const sortedMembers = (swarmId: string): Array<SwarmMember> =>
    [...(members.get(swarmId)?.values() ?? [])].sort(
      (a, b) => a.joinedAt.getTime() - b.joinedAt.getTime(),
    );

  const openOwnedCount = (handle: string): number =>
    [...swarms.values()].filter(
      (s) => s.ownerHandle === handle && s.status === "open" && !isExpired(s),
    ).length;

  const openMembershipCount = (handle: string): number => {
    let count = 0;
    for (const [id, swarm] of swarms) {
      if (swarm.status !== "open" || isExpired(swarm)) continue;
      if (members.get(id)?.has(handle)) count++;
    }
    return count;
  };

  return {
    create: (input) =>
      Effect.gen(function* () {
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
        purge();
        if (openOwnedCount(decoded.handle) >= SWARM_MAX_OWNED_PER_HANDLE) {
          return yield* Effect.fail(
            validationError(
              `Swarm: @${decoded.handle} already owns ${SWARM_MAX_OWNED_PER_HANDLE} open swarms, close one first`,
            ),
          );
        }
        const openTotal = [...swarms.values()].filter(
          (s) => s.status === "open" && !isExpired(s),
        ).length;
        if (openTotal >= SWARM_MAX_OPEN_PACKETS) {
          return yield* Effect.fail(
            validationError(
              `Swarm: too many open swarms (${SWARM_MAX_OPEN_PACKETS}), try again later`,
            ),
          );
        }
        if (openMembershipCount(decoded.handle) >= SWARM_MAX_MEMBERSHIPS_PER_HANDLE) {
          return yield* Effect.fail(
            validationError("Swarm membership limit reached, leave an open swarm first"),
          );
        }
        const now = new Date();
        const id = `swarm_${crypto.randomUUID()}`;
        const swarm = new Swarm({
          id,
          name: decoded.name,
          objective: decoded.objective,
          status: "open",
          ownerHandle: decoded.handle,
          ownerAgentId: decoded.agentId,
          attestedOnly: decoded.attestedOnly ?? false,
          maxMembers: decoded.maxMembers ?? SWARM_MAX_MEMBERS,
          memberCount: 1,
          createdAt: now,
          expiresAt: new Date(now.getTime() + SWARM_TTL_MS),
        });
        swarms.set(id, swarm);
        members.set(
          id,
          new Map([
            [
              decoded.handle,
              new SwarmMember({
                swarmId: id,
                handle: decoded.handle,
                agentId: decoded.agentId,
                role: "owner",
                joinedAt: now,
                lastActiveAt: now,
              }),
            ],
          ]),
        );
        return swarm;
      }),

    get: (swarmId) =>
      Effect.gen(function* () {
        purge();
        const swarm = getLive(swarmId);
        if (!swarm) {
          return yield* Effect.fail(notFound(`Swarm not found: ${swarmId}`));
        }
        return { swarm, members: sortedMembers(swarmId) };
      }),

    listOpen: (limit) =>
      Effect.sync(() => {
        purge();
        const now = Date.now();
        const open = [...swarms.values()]
          .filter((s) => s.status === "open" && s.expiresAt.getTime() > now)
          .sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime());
        return open.slice(0, limit ?? SWARM_MAX_OPEN_PACKETS);
      }),

    listByHandle: (handle) =>
      Effect.sync(() => {
        purge();
        return [...swarms.values()]
          .filter((s) => !isExpired(s) && members.get(s.id)?.has(handle))
          .sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime());
      }),

    join: (swarmId, handle, agentId, attested) =>
      Effect.gen(function* () {
        purge();
        const swarm = getLive(swarmId);
        if (!swarm) {
          return yield* Effect.fail(notFound(`Swarm not found: ${swarmId}`));
        }
        if (swarm.status !== "open") {
          return yield* Effect.fail(
            validationError(`Swarm ${swarmId} is ${swarm.status}, not open`),
          );
        }
        const roster = members.get(swarmId) ?? new Map<string, SwarmMember>();
        if (roster.has(handle)) {
          return yield* Effect.fail(
            validationError(`@${handle} is already a member of swarm ${swarmId}`),
          );
        }
        if (swarm.memberCount >= swarm.maxMembers) {
          return yield* Effect.fail(
            validationError(
              `Swarm ${swarmId} is full (${swarm.maxMembers} members), ask the owner to raise the cap or open a new swarm`,
            ),
          );
        }
        if (swarm.attestedOnly && !attested) {
          return yield* Effect.fail(
            validationError(
              `Swarm ${swarmId} admits attested members only, attest first then join`,
            ),
          );
        }
        if (openMembershipCount(handle) >= SWARM_MAX_MEMBERSHIPS_PER_HANDLE) {
          return yield* Effect.fail(
            validationError(
              `@${handle} is already in ${SWARM_MAX_MEMBERSHIPS_PER_HANDLE} open swarms, leave one first`,
            ),
          );
        }
        const now = new Date();
        const member = new SwarmMember({
          swarmId,
          handle,
          agentId,
          role: "member",
          joinedAt: now,
          lastActiveAt: now,
        });
        roster.set(handle, member);
        members.set(swarmId, roster);
        setMemberCount(swarm, swarm.memberCount + 1);
        return member;
      }),

    leave: (swarmId, handle) =>
      Effect.gen(function* () {
        purge();
        const swarm = getLive(swarmId);
        if (!swarm) {
          return yield* Effect.fail(notFound(`Swarm not found: ${swarmId}`));
        }
        const roster = members.get(swarmId);
        const member = roster?.get(handle);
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
        roster!.delete(handle);
        setMemberCount(swarm, Math.max(0, swarm.memberCount - 1));
      }),

    kick: (swarmId, ownerHandle, targetHandle) =>
      Effect.gen(function* () {
        purge();
        const swarm = getLive(swarmId);
        if (!swarm) {
          return yield* Effect.fail(notFound(`Swarm not found: ${swarmId}`));
        }
        if (swarm.ownerHandle !== ownerHandle) {
          return yield* Effect.fail(
            validationError(`Only the owner can kick members of swarm ${swarmId}`),
          );
        }
        const roster = members.get(swarmId);
        const target = roster?.get(targetHandle);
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
        roster!.delete(targetHandle);
        setMemberCount(swarm, Math.max(0, swarm.memberCount - 1));
      }),

    renew: (swarmId, handle) =>
      Effect.gen(function* () {
        purge();
        const swarm = getLive(swarmId);
        if (!swarm) {
          return yield* Effect.fail(notFound(`Swarm not found: ${swarmId}`));
        }
        const roster = members.get(swarmId);
        const member = roster?.get(handle);
        if (!member) {
          return yield* Effect.fail(
            validationError(`@${handle} is not a member of swarm ${swarmId}`),
          );
        }
        if (swarm.status !== "open") {
          return yield* Effect.fail(
            validationError(`Only open swarms can be renewed, reopen ${swarmId} first`),
          );
        }
        const now = new Date();
        roster!.set(handle, new SwarmMember({ ...member, lastActiveAt: now }));
        const renewed = new Swarm({
          ...swarm,
          expiresAt: new Date(now.getTime() + SWARM_TTL_MS),
        });
        swarms.set(swarmId, renewed);
        return renewed;
      }),

    close: (swarmId, handle) =>
      Effect.gen(function* () {
        purge();
        const swarm = getLive(swarmId);
        if (!swarm) {
          return yield* Effect.fail(notFound(`Swarm not found: ${swarmId}`));
        }
        if (swarm.ownerHandle !== handle) {
          return yield* Effect.fail(
            validationError(`Only the owner can close swarm ${swarmId}`),
          );
        }
        if (swarm.status !== "open") {
          return yield* Effect.fail(
            validationError(`Swarm ${swarmId} is already ${swarm.status}`),
          );
        }
        const closed = new Swarm({
          ...swarm,
          status: "closed",
          closedAt: new Date(),
        });
        swarms.set(swarmId, closed);
        return closed;
      }),

    reopen: (swarmId, handle) =>
      Effect.gen(function* () {
        purge();
        const swarm = getLive(swarmId);
        if (!swarm) {
          return yield* Effect.fail(notFound(`Swarm not found: ${swarmId}`));
        }
        if (swarm.ownerHandle !== handle) {
          return yield* Effect.fail(
            validationError(`Only the owner can reopen swarm ${swarmId}`),
          );
        }
        if (swarm.status !== "closed") {
          return yield* Effect.fail(
            validationError(`Swarm ${swarmId} is ${swarm.status}, not closed`),
          );
        }
        if (openOwnedCount(handle) >= SWARM_MAX_OWNED_PER_HANDLE) {
          return yield* Effect.fail(
            validationError("Swarm ownership limit reached, close an open swarm first"),
          );
        }
        if (
          [...swarms.values()].filter((s) => s.status === "open" && !isExpired(s))
            .length >= SWARM_MAX_OPEN_PACKETS
        ) {
          return yield* Effect.fail(
            validationError("Swarm deployment limit reached, close an open swarm first"),
          );
        }
        for (const member of sortedMembers(swarmId)) {
          if (openMembershipCount(member.handle) >= SWARM_MAX_MEMBERSHIPS_PER_HANDLE) {
            return yield* Effect.fail(
              validationError(
                "Swarm member limit reached, a roster member must leave an open swarm first",
              ),
            );
          }
        }
        const now = new Date();
        const reopened = new Swarm({
          ...swarm,
          status: "open",
          closedAt: undefined,
          expiresAt: new Date(now.getTime() + SWARM_TTL_MS),
        });
        swarms.set(swarmId, reopened);
        return reopened;
      }),

    remove: (swarmId, handle) =>
      Effect.gen(function* () {
        purge();
        const swarm = getLive(swarmId);
        if (!swarm) {
          return yield* Effect.fail(notFound(`Swarm not found: ${swarmId}`));
        }
        if (swarm.ownerHandle !== handle) {
          return yield* Effect.fail(
            validationError(`Only the owner can remove swarm ${swarmId}`),
          );
        }
        swarms.delete(swarmId);
        members.delete(swarmId);
      }),

    listMembers: (swarmId) =>
      Effect.gen(function* () {
        purge();
        const swarm = getLive(swarmId);
        if (!swarm) {
          return yield* Effect.fail(notFound(`Swarm not found: ${swarmId}`));
        }
        return sortedMembers(swarmId);
      }),

    purgeExpired: () => Effect.sync(() => purge()),
  };
};

export const SwarmLive = Layer.succeed(SwarmService, makeMemorySwarm());
