import { Effect } from "effect";
import { runApiEither, errorResponse } from "../api/layers";
import { WorldService } from "./WorldService";
import { notFound, unauthorized, validationError, type AppError } from "../lib/effect";

/**
 * Bind work to a World in the same request that creates it (M.1.3).
 *
 * Looking, Handoff, and Garden each know how to write their own row. None of
 * them knows about Worlds, and that separation is worth keeping: a World
 * depends on the work it hosts, not the other way round, and making
 * `LookingRepo` reach into `WorldRepo` would mean every Looking write in every
 * backend needed a World to exist.
 *
 * So the bind is a composition, called from the route that already knows both
 * halves. That keeps it in the same request path the item asks for, in one
 * place instead of three, and it is the only point where "the work exists" and
 * "the World lists it" are adjacent enough to check.
 *
 * Two decisions worth stating:
 *
 * 1. **The World is checked before the work is written**, not after. Binding
 *    after would leave an unattached row behind every time the World check
 *    failed, and an unattached row is precisely the orphan this item exists to
 *    remove.
 * 2. **The caller must already be a participant.** `attachWork` enforces this,
 *    and re-checking here would be a second copy of the same rule to drift.
 */
export const requireWorldForBinding = (
  worldId: string,
  handle: string,
): Effect.Effect<void, AppError, WorldService> =>
  Effect.gen(function* () {
    const worlds = yield* WorldService;
    const world = yield* worlds.get(worldId).pipe(
      Effect.catchAll((e) =>
        e._tag === "NotFound"
          ? Effect.fail(
              notFound(e.message, {
                method: "GET",
                path: "/api/worlds",
                hint: "List live Worlds, then create the work inside one of them.",
              }),
            )
          : Effect.fail(e),
      ),
    );
    // Participation is checked here, before the work row exists, and not left
    // to `attachWork`. That is the whole point of this function: a caller who is
    // not in the room passes the World check, writes their work, and then fails
    // to attach it, which leaves a row no cockpit will ever list. Checking
    // membership up front is the difference between "your work was created
    // outside the World" and "your work was created and lost".
    if (!world.participants.some((p) => p.handle === handle && !p.leftAt)) {
      return yield* Effect.fail(
        unauthorized(`Not a participant of World ${worldId}`, {
          method: "POST",
          path: `/api/worlds/${worldId}/join`,
          hint: "Join the World first, then create the work inside it.",
        }),
      );
    }
    if (world.status !== "active") {
      return yield* Effect.fail(
        validationError(`World ${worldId} is not active`, undefined, {
          method: "GET",
          path: "/api/worlds",
          hint: "List live Worlds; work binds to an active one.",
        }),
      );
    }
  });

/**
 * Attach a freshly created work id to its World. A no-op when `worldId` is
 * absent, so a caller can pass the optional field straight through.
 */
export const bindWorkToWorld = (
  worldId: string | undefined,
  handle: string,
  ids: {
    readonly lookingId?: string;
    readonly handoffId?: string;
    readonly gardenSessionId?: string;
  },
): Effect.Effect<void, AppError, WorldService> =>
  Effect.gen(function* () {
    if (!worldId) return;
    const worlds = yield* WorldService;
    yield* worlds.attachWork({
      worldId,
      handle,
      ...(ids.lookingId ? { lookingId: ids.lookingId } : {}),
      ...(ids.handoffId ? { handoffId: ids.handoffId } : {}),
      ...(ids.gardenSessionId ? { gardenSessionId: ids.gardenSessionId } : {}),
    } as never);
  });

/**
 * The same check as a Response, for routes that need to refuse before they
 * build their write effect. Routes use this rather than reaching for
 * `runEffect` themselves so the 4xx body shape stays in one place.
 */
export const runWorldBindingCheck = async (
  worldId: string,
  handle: string,
): Promise<Response | null> => {
  const result = await runApiEither(
    requireWorldForBinding(worldId, handle) as Effect.Effect<void, AppError, never>,
  );
  return result._tag === "Left" ? errorResponse(result.left) : null;
};

/**
 * M.3.1 to M.3.3: refuse a `worldId` that does not name the World holding this
 * work.
 *
 * A caller may say where a redirect happened, and the answer has to be checked
 * against the only authority: the World's own id arrays. Without the check the
 * field would be a free-text claim on an audit row, which is exactly what an
 * attribution field must not be.
 *
 * One function for Looking, Handoff, and Garden because one question with one
 * answer should not become three wordings, and a client that is told three
 * slightly different sentences learns nothing.
 */
export const workWorldClaimMismatch = async (
  claimedWorldId: string,
  ids: { lookingId?: string; handoffId?: string; gardenSessionId?: string },
): Promise<Response | null> => {
  const result = await runApiEither(
    Effect.gen(function* () {
      const worlds = yield* WorldService;
      return yield* worlds.worldForWork(ids);
    }) as Effect.Effect<string | null, AppError, never>,
  );
  if (result._tag === "Left") return errorResponse(result.left);
  if (result.right === claimedWorldId) return null;
  const what = ids.lookingId
    ? `Looking intent ${ids.lookingId}`
    : ids.handoffId
      ? `Handoff ${ids.handoffId}`
      : `Garden session ${ids.gardenSessionId}`;
  return Response.json(
    {
      error: "ValidationError",
      message: result.right
        ? `${what} is held by World ${result.right}, not ${claimedWorldId}.`
        : `${what} is not held by any World.`,
      next: {
        method: "GET",
        path: "/api/worlds",
        hint: "List live Worlds, or drop worldId and let the redirect be attributed to whatever World holds it.",
      },
    },
    { status: 400 },
  );
};

/** Read a `worldId` off a request body, or undefined when absent or blank. */
export const readWorldId = (body: unknown): string | undefined => {
  if (!body || typeof body !== "object") return undefined;
  const raw = (body as Record<string, unknown>).worldId;
  if (typeof raw !== "string") return undefined;
  const trimmed = raw.trim();
  return trimmed.length > 0 ? trimmed : undefined;
};
