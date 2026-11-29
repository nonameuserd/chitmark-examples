import { Effect, Layer, Context, Schema } from "effect";
import {
  World,
  WorldCommitInput,
  WorldDelegationReceipt,
  WorldEvidenceInput,
  WorldEvidenceRef,
  WorldRedirectEntry,
  appendWorldRedirect,
  type WorldRedirectVerb,
  WorldInput,
  WorldJoinInput,
  WorldLeaveInput,
  WorldParticipant,
  WorldPolicy,
  WorldReceiptInput,
  WorldShell,
  WorldWorkAttachInput,
  WORLD_MAX_PARTICIPANTS,
  WORLD_TTL_MS,
  commitWorld,
  isWorldActive,
  isWorldReadable,
  issueCommitReceipt,
  worldInterrupt,
  validateWorldContent,
  worldExpiryFor,
  worldLeave,
  worldShellOf,
} from "../domain/World";
import { hashHex, randomBase64Url } from "../lib/hash";
import type { AppError } from "../lib/effect";
import {
  validationError,
  unauthorized,
  notFound,
  secretDetectedKind,
} from "../lib/effect";

/**
 * M.2.4: the one error for a World that is not here.
 *
 * Worlds are ephemeral (M.1.1), so "not found" is an expected answer rather than
 * a failure: the lease ended, the row was swept, or the id was never a World.
 * Every layer had its own `notFound("World not found: …")` with no `next`, which
 * broke the rule every 4xx in Pactmere follows: an error names the next legal call.
 * Here that call is the list, because retrying is the one thing that cannot work.
 *
 * Shared rather than restated per layer, since the three backends have to agree
 * on what a client is told to do next as much as on the status code.
 */
export const worldNotFound = (worldId: string): AppError =>
  notFound(`World not found: ${worldId}`, {
    method: "GET",
    path: "/api/worlds",
    hint: "Worlds are ephemeral. List the live ones, then join or boot a World; this one expired, was purged, or never existed.",
  });

/**
 * UX.6.2: the grants of one World, without the World.
 *
 * A batched read because the verdict column needs every listed World's policy
 * and the ledger is polled every five seconds by every open tab. Loading each
 * World whole would be one query per row per tick; this is one query for the
 * whole page.
 */
export interface WorldRepo {
  /** Boot a World: create the ephemeral session and its owner participant. */
  readonly boot: (input: WorldInput) => Effect.Effect<World, AppError>;
  readonly get: (worldId: string) => Effect.Effect<World, AppError>;
  /** List World shells: live active plus committed (purges expired active first). */
  readonly list: () => Effect.Effect<ReadonlyArray<WorldShell>, AppError>;
  /**
   * Which World holds this work, or null when none does (M.3.1 to M.3.3).
   *
   * The World is the authority on which work it hosts, not the work row: M.1.3
   * binds work by adding its id to the World's `lookingIds` / `handoffIds` /
   * `gardenSessionIds`, so no Looking intent, packet, or Garden session carries a
   * `worldId` to read and a redirect has to ask this way round.
   *
   * It exists so a redirect can *name* the room it happened in. The World is
   * attribution here and authority nowhere: whether an actor may redirect a thing
   * is settled by that thing's own parties, and this answer is never a gate. That
   * split is deliberate, because `claim` does not require World membership, so a
   * claimer may hold a World-bound packet without being in the room, and making
   * release depend on membership would strand a claim it cannot complete.
   *
   * One method rather than three, because "which World holds this" is one question
   * with one answer and three methods would be three places to keep in agreement.
   */
  /**
   * M.3.7: append one redirect to this World's log.
   *
   * A separate write from the redirect itself, and that is a real cost worth
   * stating: a redirect that lands while this call fails leaves a state change with
   * no line in the room's history. The alternative is routing every redirect through
   * the World layer, which would make the Handoff, Looking, and Garden layers depend
   * on Worlds for their own writes. The history is for a watching human, and the
   * authoritative record of who did what is still the operator's audit read.
   *
   * The cap is applied here by `appendWorldRedirect`, in the domain, so all three
   * layers drop the same oldest entry.
   */
  readonly recordRedirect: (input: {
    readonly worldId: string;
    readonly handle: string;
    readonly verb: WorldRedirectVerb;
    readonly target: string;
    readonly at?: Date;
  }) => Effect.Effect<World, AppError>;
  readonly worldForWork: (input: {
    readonly lookingId?: string;
    readonly handoffId?: string;
    readonly gardenSessionId?: string;
  }) => Effect.Effect<string | null, AppError>;
  readonly join: (input: WorldJoinInput) => Effect.Effect<WorldParticipant, AppError>;
  /**
   * Mark the caller gone and drop their grants. Refuses the owner: a World with
   * nobody who can grant or COMMIT would sit active until its TTL. Returns the
   * updated World so a caller can see the post-leave state.
   */
  readonly leave: (input: WorldLeaveInput) => Effect.Effect<World, AppError>;
  /**
   * UX.3.3: the operator stop. Closes the World and destroys its resources,
   * refusing anything that is not active. Auth is the caller's job (the route
   * asserts the operator key), because a repo method that trusted its caller
   * for authorisation is how an agent would eventually reach it.
   */
  readonly interrupt: (input: { worldId: string }) => Effect.Effect<World, AppError>;
  readonly attachWork: (input: WorldWorkAttachInput) => Effect.Effect<World, AppError>;
  readonly addEvidence: (input: WorldEvidenceInput) => Effect.Effect<World, AppError>;
  readonly commit: (input: WorldCommitInput) => Effect.Effect<World, AppError>;
  /** Optional delegation receipt for a committed World (Phase 5). */
  readonly receipt: (
    input: WorldReceiptInput,
  ) => Effect.Effect<WorldDelegationReceipt, AppError>;
  readonly purgeExpired: () => Effect.Effect<number, AppError>;
}

export class WorldService extends Context.Tag("WorldService")<
  WorldService,
  WorldRepo
>() {}

const hostFromUrl = (url: string): string | null => {
  try {
    return new URL(url).hostname.toLowerCase();
  } catch {
    return null;
  }
};

const nextWorldId = (): string => `world_${randomBase64Url(10)}`;

/**
 * Memory World runtime for Web World v0. Access is World policy; Ability
 * is derived from Evidence only after COMMIT. No capabilityType spine.
 */
export const makeMemoryWorld = (): WorldRepo => {
  const worlds = new Map<string, World>();

  const purge = (): number => {
    const now = Date.now();
    let removed = 0;
    for (const [id, world] of worlds) {
      // UX.3.3: a stopped World is swept with the lease, like the Neon twin. It
      // has no receipt to preserve and will never be worked again.
      if (
        world.expiresAt.getTime() <= now &&
        (world.status === "active" || world.status === "closed")
      ) {
        worlds.delete(id);
        removed++;
      }
    }
    return removed;
  };

  const getLive = (worldId: string): World | null => {
    const world = worlds.get(worldId) ?? null;
    if (!world) return null;
    if (world.status === "active" && world.expiresAt.getTime() <= Date.now()) {
      worlds.delete(worldId);
      return null;
    }
    return world;
  };

  const requireActive = (worldId: string): Effect.Effect<World, AppError> =>
    Effect.gen(function* () {
      purge();
      const world = getLive(worldId);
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
          hint: "Join the World before acting on its resources.",
        }),
      );
    }
    return Effect.succeed(p);
  };

  const save = (world: World): World => {
    worlds.set(world.id, world);
    return world;
  };

  return {
    boot: (input) =>
      Effect.gen(function* () {
        purge();
        const decoded = yield* Schema.decodeUnknown(WorldInput)(input).pipe(
          Effect.mapError((e) => validationError("World input invalid", e as never)),
        );
        for (const [field, value] of [
          ["name", decoded.name],
          ["objective", decoded.objective],
          ["handle", decoded.handle],
        ] as const) {
          const kind = validateWorldContent(value);
          if (kind === "secret") {
            return yield* Effect.fail(secretDetectedKind("credential", field));
          }
          if (kind) {
            return yield* Effect.fail(validationError(`Blocked ${kind} in ${field}`));
          }
        }

        const now = Date.now();
        const worldId = nextWorldId();
        const expiresAt = worldExpiryFor(now, decoded.ttlMs ?? WORLD_TTL_MS);

        const owner = new WorldParticipant({
          worldId,
          handle: decoded.handle,
          agentId: decoded.agentId,
          role: "owner",
          joinedAt: new Date(now),
        });

        const policy = new WorldPolicy({
          worldId,
        });

        const world = new World({
          id: worldId,
          name: decoded.name,
          ownerHandle: decoded.handle,
          ownerAgentId: decoded.agentId,
          status: "active",
          participants: [owner],
          policy,
          lookingIds: [],
          handoffIds: [],
          gardenSessionIds: [],
          redirects: [],
          evidenceRefs: [],
          createdAt: new Date(now),
          expiresAt,
        });

        return save(world);
      }),

    get: (worldId) =>
      Effect.gen(function* () {
        purge();
        const world = worlds.get(worldId);
        if (!world) {
          return yield* Effect.fail(worldNotFound(worldId));
        }
        // `isWorldReadable`, not bare presence: `purge` above only sweeps
        // `active` rows, so a committed World is here on purpose, and an
        // active one can outlive its lease when the sweep has not run yet.
        // Neon and SQLite enforce the same rule. See the predicate.
        if (!isWorldReadable(world, Date.now())) {
          return yield* Effect.fail(worldNotFound(worldId));
        }
        return world;
      }),

    list: () =>
      Effect.sync(() => {
        purge();
        const now = Date.now();
        // UX.3.3: a stopped World stays listed for the rest of its lease, so an
        // operator who pressed stop can still see what they stopped. Same
        // predicate as the Neon and SQLite twins, and `worldShellOf` already
        // carries a `closed` status through as `CLS`.
        return [...worlds.values()]
          .filter(
            (w) =>
              w.status === "committed" ||
              ((w.status === "active" || w.status === "closed") &&
                w.expiresAt.getTime() > now),
          )
          .sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime())
          .map(worldShellOf);
      }),

    recordRedirect: (input) =>
      Effect.gen(function* () {
        const world = yield* requireActive(input.worldId);
        const entry = new WorldRedirectEntry({
          at: input.at ?? new Date(),
          handle: input.handle,
          verb: input.verb,
          target: input.target,
        });
        const updated = {
          ...world,
          redirects: appendWorldRedirect(world.redirects, entry),
        };
        worlds.set(updated.id, updated);
        return updated;
      }),

    worldForWork: (input) =>
      Effect.sync(() => {
        for (const world of worlds.values()) {
          if (input.lookingId && world.lookingIds.includes(input.lookingId))
            return world.id;
          if (input.handoffId && world.handoffIds.includes(input.handoffId))
            return world.id;
          if (
            input.gardenSessionId &&
            world.gardenSessionIds.includes(input.gardenSessionId)
          ) {
            return world.id;
          }
        }
        return null;
      }),

    join: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(WorldJoinInput)(input).pipe(
          Effect.mapError((e) => validationError("World join invalid", e as never)),
        );
        const world = yield* requireActive(decoded.worldId);
        // M.2.1: re-joining is idempotent, not a refusal. An agent whose request
        // timed out retries, and a retry that answers 400 teaches the agent the
        // join is unsafe to repeat. The existing row is returned unchanged, which
        // is also the honest answer: nothing about the second call changed
        // anything. The old behaviour was a 400, and the only thing it protected
        // was a duplicate row this code already prevented by filtering.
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
        const participant = new WorldParticipant({
          worldId: world.id,
          handle: decoded.handle,
          agentId: decoded.agentId,
          role,
          joinedAt: new Date(),
        });
        // One row per handle, including across a rejoin. A handle that left and
        // came back already has a row, and appending a second would show the
        // person twice in the room and let `worldLeave` find the stale
        // departed copy first.
        save(
          new World({
            ...world,
            participants: [
              ...world.participants.filter((p) => p.handle !== decoded.handle),
              participant,
            ],
          }),
        );
        return participant;
      }),

    leave: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(WorldLeaveInput)(input).pipe(
          Effect.mapError((e) => validationError("World leave invalid", e as never)),
        );
        const world = yield* requireActive(decoded.worldId);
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
        save(left);
        return left;
      }),

    // UX.3.3. One observability-shaped refusal when the World is not active,
    // and the caller (the route) writes the audit row after this succeeds.
    interrupt: (input) =>
      Effect.gen(function* () {
        const worldId = (input.worldId ?? "").trim();
        if (!/^world_[A-Za-z0-9_-]{1,58}$/.test(worldId)) {
          return yield* Effect.fail(
            validationError("World id required", undefined, {
              method: "GET",
              path: "/api/worlds",
              hint: "List live Worlds, then interrupt one that is still active.",
            }),
          );
        }
        purge();
        const world = getLive(worldId);
        if (!world) {
          return yield* Effect.fail(
            notFound(`World not found: ${worldId}`, {
              method: "GET",
              path: "/api/worlds",
              hint: "List live Worlds, then interrupt one that is still active.",
            }),
          );
        }
        const closed = worldInterrupt(world, Date.now());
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
        return save(closed);
      }),

    attachWork: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(WorldWorkAttachInput)(input).pipe(
          Effect.mapError((e) =>
            validationError("World work attach invalid", e as never),
          ),
        );
        const world = yield* requireActive(decoded.worldId);
        yield* requireParticipant(world, decoded.handle);
        if (!decoded.lookingId && !decoded.handoffId && !decoded.gardenSessionId) {
          return yield* Effect.fail(
            validationError("Attach at least one Looking, Handoff, or Garden id"),
          );
        }
        return save(
          new World({
            ...world,
            lookingIds: decoded.lookingId
              ? [...new Set([...world.lookingIds, decoded.lookingId])]
              : [...world.lookingIds],
            handoffIds: decoded.handoffId
              ? [...new Set([...world.handoffIds, decoded.handoffId])]
              : [...world.handoffIds],
            gardenSessionIds: decoded.gardenSessionId
              ? [...new Set([...world.gardenSessionIds, decoded.gardenSessionId])]
              : [...world.gardenSessionIds],
          }),
        );
      }),

    addEvidence: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(WorldEvidenceInput)(input).pipe(
          Effect.mapError((e) => validationError("World evidence invalid", e as never)),
        );
        const world = yield* requireActive(decoded.worldId);
        yield* requireParticipant(world, decoded.handle);
        if (world.evidenceRefs.some((r) => r.id === decoded.id)) {
          return yield* Effect.fail(
            validationError(`Evidence ${decoded.id} already cited on World ${world.id}`),
          );
        }
        const ref = new WorldEvidenceRef({
          id: decoded.id,
          evidenceHash: decoded.evidenceHash,
          provenance: decoded.provenance,
        });
        return save(
          new World({
            ...world,
            evidenceRefs: [...world.evidenceRefs, ref],
          }),
        );
      }),

    commit: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(WorldCommitInput)(input).pipe(
          Effect.mapError((e) => validationError("World commit invalid", e as never)),
        );
        const world = yield* requireActive(decoded.worldId);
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

        const mergedRefs = [...world.evidenceRefs];
        for (const ref of decoded.evidenceRefs) {
          if (!mergedRefs.some((r) => r.id === ref.id)) {
            mergedRefs.push(ref);
          }
        }
        const withEvidence = new World({ ...world, evidenceRefs: mergedRefs });
        const now = Date.now();
        const committed = commitWorld(withEvidence, now);
        if (!committed) {
          return yield* Effect.fail(
            validationError(
              "COMMIT refused: World not ready (need active World + hashed Evidence)",
            ),
          );
        }

        return save(committed);
      }),

    receipt: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(WorldReceiptInput)(input).pipe(
          Effect.mapError((e) => validationError("World receipt invalid", e as never)),
        );
        purge();
        const world = worlds.get(decoded.worldId);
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

    purgeExpired: () => Effect.sync(() => purge()),
  };
};

/** Default member grant helper for Test A shared-world setup. */
/** Hash an observed artifact into an evidence hash for COMMIT. */
export const hashWorldObservation = (parts: ReadonlyArray<string>): string =>
  hashHex(parts.join("|"));

export const WorldLive = Layer.succeed(WorldService, makeMemoryWorld());
