import { Effect } from "effect";
import { Schema } from "effect";
import { WorldService } from "./WorldService";
import { GardenService } from "./GardenService";
import { EvidenceService } from "./EvidenceService";
import type { AppError } from "../lib/effect";

/**
 * UX.6.3: what is in flight, and what does it cost.
 *
 * Four numbers, because the plan says four and because the fifth it also asked
 * for, refusals, cannot be here. Refusals live in the observability log and
 * every observability read is operator-key-only (`isOperatorRoute`), so a public
 * Index cannot count them without exposing the log or unauthenticated-ifying a
 * read. They print on the Ops audit panel instead, where the key already gates
 * them. The alternative, a narrower "refusals on public reads" count, would
 * disagree with the Ops audit number, and two counters with one name and two
 * answers is worse than one counter in the right place.
 *
 * Every number is a count over rows a reader could already list:
 * `GET /api/worlds`, `GET /api/garden?handle=`, and `GET /api/evidence` are all
 * public reads already, so this route discloses no row that is not already
 * visible and adds no handle to any surface that did not have one.
 *
 * Composed from three services rather than a fourth table, for the same reason
 * `buildWorldSnapshot` is composed: the interesting half of a fleet count is
 * other tables, and a `fleet_counters` table would need a write on every
 * Garden tick and every COMMIT to stay right.
 */
export const FLEET_EXPIRY_WINDOW_MS = 60 * 60 * 1000;

export class FleetCounters extends Schema.Class<FleetCounters>("FleetCounters")({
  /**
   * Live World participants across every active World. "Sessions in flight" is
   * participants rather than Worlds because one World with three actors is
   * three things running, and an operator asking what is in flight is asking
   * about the actors.
   */
  sessionsInFlight: Schema.Number.pipe(Schema.int(), Schema.greaterThanOrEqualTo(0)),
  /** Garden steps burned across live Garden sessions. The cost side of question 7. */
  gardenSteps: Schema.Number.pipe(Schema.int(), Schema.greaterThanOrEqualTo(0)),
  /** Live evidence rows across the deployment. What survived COMMIT, in total. */
  evidenceVolume: Schema.Number.pipe(Schema.int(), Schema.greaterThanOrEqualTo(0)),
  /** Active Worlds whose lease ends inside the next hour. */
  expiringSoon: Schema.Number.pipe(Schema.int(), Schema.greaterThanOrEqualTo(0)),
  /** Worlds counted in this answer, so a capped read does not read as the fleet. */
  worldsCounted: Schema.Number.pipe(Schema.int(), Schema.greaterThanOrEqualTo(0)),
  /** Worlds the store lists but did not return, because of the list cap. */
  worldsCapped: Schema.Boolean,
}) {}

export type FleetCounterDeps = WorldService | GardenService | EvidenceService;

/**
 * Build the counters.
 *
 * `worldsCapped` is the honesty field. `WorldService.list` caps at 50 newest, so
 * on a deployment with 400 active Worlds these four numbers describe the 50
 * most recent and the reader is told that rather than being shown a fleet total
 * that is quietly a page. Growing the cap to make the number true would put 400
 * rows behind a mast line; the cap and the flag are cheaper and both are true.
 */
export const buildFleetCounters = (
  nowMs: number,
): Effect.Effect<FleetCounters, AppError, FleetCounterDeps> =>
  Effect.gen(function* () {
    const worlds = yield* WorldService;
    const garden = yield* GardenService;
    const evidence = yield* EvidenceService;
    const [shells, sessions, rows] = yield* Effect.all(
      [worlds.list(), garden.listActive(), evidence.listAll()],
      { concurrency: 3 },
    );
    const active = shells.filter((s) => s.status === "active");
    const inWindow = (iso: Date): boolean => {
      const at = iso.getTime();
      return at > nowMs && at - nowMs <= FLEET_EXPIRY_WINDOW_MS;
    };
    return new FleetCounters({
      sessionsInFlight: active.reduce((sum, s) => sum + s.participantCount, 0),
      gardenSteps: sessions.reduce((sum, s) => sum + s.steps, 0),
      evidenceVolume: rows.length,
      expiringSoon: active.filter((s) => inWindow(s.expiresAt)).length,
      worldsCounted: shells.length,
      // The store's own cap is 50 (`list` on every layer). Reading a page and
      // calling it the fleet is the lie this field exists to prevent.
      worldsCapped: shells.length >= WORLD_LIST_CAP,
    });
  });

/**
 * The store's list cap, mirrored here so `worldsCapped` has one number to name.
 *
 * It is a literal rather than an import because it is written independently in
 * three places (memory has no `LIMIT` clause at all, Neon and SQLite both say
 * 50) and no single one of them exports it. A test asserts all three agree, so
 * this constant drifting shows up as a failure rather than as a mast that
 * quietly stops counting.
 */
export const WORLD_LIST_CAP = 50;
