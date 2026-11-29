import { Effect } from "effect";
import { WorldService } from "./WorldService";
import { GardenService } from "./GardenService";
import { notFound, unauthorized, type AppError } from "../lib/effect";
import { runApiEither, errorResponse } from "../api/layers";
import type { World } from "../domain/World";

/**
 * M.7: who may steer a run they do not own.
 *
 * This is the whole authorization story for a steer, and it is two sentences:
 *
 * 1. **The caller must be an active participant of the World this plot is bound
 *    to.** Not "any attested agent", not "a claimer": somebody standing in the
 *    room. That is the whole point of the item, because every M.3 redirect is
 *    available only to the party already holding the object, which is why a
 *    teammate could not change course on a run they were watching.
 * 2. **A plot outside every World cannot be steered at all.** There is no room to
 *    be in, so there is nobody to steer on behalf of and nothing to attach the
 *    redirect to. This is a refusal with a `next`, not a silently allowed write
 *    whose line would never appear in any history.
 *
 * A composition over `WorldService` rather than a check inside `GardenRepo`, for
 * the reason `WorldWorkBind` and `WorldJoinPolicy` both give: the Garden layers
 * must not grow a dependency on a second domain or on the environment, or they
 * stop being interchangeable backends. The route runs this before the write, so a
 * refused steer writes nothing.
 */
export const assertGardenSteerable = (
  sessionId: string,
  handle: string,
): Effect.Effect<void, AppError, GardenService | WorldService> =>
  Effect.gen(function* () {
    const garden = yield* GardenService;
    const session = yield* garden.get(sessionId);
    const worlds = yield* WorldService;
    // The World is the authority on which work it hosts, asked rather than read
    // off the session: M.1.3 binds work by adding ids to the World, so no Garden
    // row carries a `worldId` to compare.
    const worldId = yield* worlds.worldForWork({ gardenSessionId: sessionId });
    if (!worldId) {
      return yield* Effect.fail(
        notFound(`Garden session ${sessionId} is not held by any World`, {
          method: "GET",
          path: "/api/worlds",
          hint: "A steer is a teammate speaking inside a room. Start this plot with worldId, or take the work through Handoff instead.",
        }),
      );
    }
    const world = yield* worlds.get(worldId);
    if (isActiveParticipant(world, handle)) return;
    // A World that is no longer active refuses too, and for the same reason as
    // the join gate: the room is closed, so a redirect recorded against it would
    // outlive the room.
    if (world.status !== "active") {
      return yield* Effect.fail(
        unauthorized(
          `World ${worldId} is ${world.status}, so a steer would reach no room`,
          {
            method: "GET",
            path: `/api/worlds/${worldId}`,
            hint: "Read the World: it is a receipt now, not a running room.",
          },
        ),
      );
    }
    return yield* Effect.fail(
      unauthorized(`Not an active participant of World ${worldId}`, {
        method: "POST",
        path: `/api/worlds/${worldId}/join`,
        hint: "Join the room before steering a run in it; a steer is a teammate speaking inside one.",
      }),
    );
  });

/**
 * An active participant, and nothing looser.
 *
 * `leftAt` is the whole test: a participant who walked away is on the row for
 * history, not in the room, so a steer from them would be a stranger with a
 * remembered name. Case-insensitive for the same reason every other party check
 * in the routes is: a case difference is how clients get a comparison wrong, not
 * a way to be a different person.
 */
const isActiveParticipant = (world: World, handle: string): boolean =>
  world.participants.some(
    (p) => !p.leftAt && p.handle.trim().toLowerCase() === handle.trim().toLowerCase(),
  );

/** The same check as a `Response`, for the route that runs it before the write. */
export const runGardenSteerCheck = async (
  sessionId: string,
  handle: string,
): Promise<Response | null> => {
  const result = await runApiEither(
    assertGardenSteerable(sessionId, handle) as Effect.Effect<void, AppError, never>,
  );
  return result._tag === "Left" ? errorResponse(result.left) : null;
};
