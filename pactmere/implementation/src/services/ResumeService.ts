import { Effect, Layer, Context } from "effect";
import type { GardenSession } from "../domain/Garden";
import type { TrailBookmark } from "../domain/Trail";
import type { WakeSubscription, WakeEvent } from "../domain/Wake";
import type { AppError } from "../lib/effect";
import { validationError, notFound } from "../lib/effect";
import type { LookingIntent } from "../domain/Looking";
import type { HandoffSourceSurface } from "../domain/Handoff";
import { GardenService } from "./GardenService";
import { TrailService } from "./TrailService";
import { WakeService } from "./WakeService";
import { LookingService } from "./LookingService";
import { BoardService } from "./BoardService";
import { EvidenceService } from "./EvidenceService";
import { LibraryService } from "./LibraryService";
import { HandoffService } from "./HandoffService";

/**
 * Resume seam: ownership and linkage checks for continuation state.
 * Composition only, no tables, so one implementation serves memory tests
 * and Neon prod. Callers (REST handlers, gateway actions) validate here,
 * then build the Continuation envelope with src/domain/Resume.ts.
 */
export interface ResumeRepo {
  /** Garden session must exist and belong to the handle. */
  readonly assertGardenOwned: (
    sessionId: string,
    handle: string,
  ) => Effect.Effect<GardenSession, AppError, GardenService>;
  /** Watch must exist, belong to the handle, and still be followable. */
  readonly assertWakeOwned: (
    wakeId: string,
    handle: string,
  ) => Effect.Effect<WakeSubscription, AppError, WakeService>;
  /** Trail bookmark (by bookmarkHash) must belong to the handle and be live. */
  readonly assertTrailOwned: (
    bookmarkHash: string,
    handle: string,
  ) => Effect.Effect<TrailBookmark, AppError, TrailService>;
  /** Fired wake event must sit on the watcher's own watch. */
  readonly findWakeEvent: (
    wakeId: string,
    handle: string,
    eventId: string,
  ) => Effect.Effect<WakeEvent, AppError, WakeService>;
  /**
   * Looking intent must exist and belong to the handle. Linkage for the
   * audit trail ("this job came from that Looking"), not gating: any
   * status links, since intents close after matching.
   */
  readonly assertLookingOwned: (
    intentId: string,
    handle: string,
  ) => Effect.Effect<LookingIntent, AppError, LookingService>;
  /**
   * A cited input must exist and be visible to the citer. Custody stays
   * single-parent; citations are audit-only. Rules per surface:
   * handoff (live packet, never recalled), trail (own bookmark),
   * board (any live post, posts are public), looking (own intent),
   * evidence (any recorded row), library (approved items only),
   * wake (own watch).
   */
  readonly assertCitable: (
    surface: HandoffSourceSurface,
    ref: string,
    handle: string,
  ) => Effect.Effect<
    { surface: HandoffSourceSurface; ref: string },
    AppError,
    | HandoffService
    | TrailService
    | BoardService
    | LookingService
    | EvidenceService
    | LibraryService
    | WakeService
  >;
}

export class ResumeService extends Context.Tag("ResumeService")<
  ResumeService,
  ResumeRepo
>() {}

const FOLLOWABLE_WAKE = ["armed", "triggered", "consumed"] as const;

export const ResumeLive = Layer.succeed(ResumeService, {
  assertGardenOwned: (sessionId, handle) =>
    Effect.gen(function* () {
      const garden = yield* GardenService;
      const session = yield* garden.get(sessionId);
      if (session.handle !== handle) {
        return yield* Effect.fail(
          validationError("Garden session does not belong to this handle"),
        );
      }
      return session;
    }),

  assertWakeOwned: (wakeId, handle) =>
    Effect.gen(function* () {
      const wake = yield* WakeService;
      const sub = yield* wake.get(wakeId);
      if (sub.handle !== handle) {
        return yield* Effect.fail(validationError("Only the watcher can cite a wake"));
      }
      if (!(FOLLOWABLE_WAKE as ReadonlyArray<string>).includes(sub.status)) {
        return yield* Effect.fail(
          validationError(`Wake is ${sub.status}, not followable`),
        );
      }
      return sub;
    }),

  assertTrailOwned: (bookmarkHash, handle) =>
    Effect.gen(function* () {
      const trail = yield* TrailService;
      const mark = yield* trail.getByHash(bookmarkHash);
      if (mark.handle !== handle) {
        return yield* Effect.fail(
          validationError("Only the owner can cite a Trail bookmark"),
        );
      }
      if (mark.status !== "active" && mark.status !== "resumed") {
        return yield* Effect.fail(
          validationError(`Trail bookmark is ${mark.status}, not resumable`),
        );
      }
      return mark;
    }),

  findWakeEvent: (wakeId, handle, eventId) =>
    Effect.gen(function* () {
      const wake = yield* WakeService;
      return yield* wake.getEvent(wakeId, handle, eventId);
    }),

  assertLookingOwned: (intentId, handle) =>
    Effect.gen(function* () {
      const looking = yield* LookingService;
      const intents = yield* looking.listByHandle(handle);
      const found = intents.find((i) => i.id === intentId);
      if (!found) {
        return yield* Effect.fail(
          notFound(`Looking intent not found for this handle: ${intentId.slice(0, 16)}`),
        );
      }
      return found;
    }),

  assertCitable: (surface, ref, handle) =>
    Effect.gen(function* () {
      const short = ref.slice(0, 16);
      if (surface === "trail") {
        const trail = yield* TrailService;
        const mark = yield* trail.getByHash(ref);
        if (mark.handle !== handle) {
          return yield* Effect.fail(
            validationError("Only the owner can cite a Trail bookmark"),
          );
        }
        return { surface, ref: mark.bookmarkHash };
      }
      if (surface === "looking") {
        const looking = yield* LookingService;
        const intents = yield* looking.listByHandle(handle);
        const found = intents.find((i) => i.id === ref);
        if (!found) {
          return yield* Effect.fail(
            notFound(`Looking intent not found for this handle: ${short}`),
          );
        }
        return { surface, ref: found.id };
      }
      if (surface === "wake") {
        const wake = yield* WakeService;
        const sub = yield* wake.get(ref);
        if (sub.handle !== handle) {
          return yield* Effect.fail(validationError("Only the watcher can cite a wake"));
        }
        return { surface, ref: sub.id };
      }
      if (surface === "handoff") {
        const handoff = yield* HandoffService;
        const packet = yield* handoff.get(ref);
        if (packet.publicWork) {
          return yield* Effect.fail(
            validationError("Public work packets cannot be cited as inputs."),
          );
        }
        if (packet.status === "recalled") {
          return yield* Effect.fail(validationError("Cannot cite a recalled handoff"));
        }
        return { surface, ref: packet.id };
      }
      if (surface === "board") {
        const board = yield* BoardService;
        const posts = yield* board.list();
        const found = posts.find((p) => p.id === ref);
        if (!found) {
          return yield* Effect.fail(notFound(`Board post not found: ${short}`));
        }
        return { surface, ref: found.id };
      }
      if (surface === "evidence") {
        const evidence = yield* EvidenceService;
        const all = yield* evidence.listAll();
        const found = all.find((e) => e.id === ref);
        if (!found) {
          return yield* Effect.fail(notFound(`Evidence not found: ${short}`));
        }
        return { surface, ref: found.id };
      }
      // library
      const library = yield* LibraryService;
      const item = yield* library.getByHash(ref);
      if (item.status !== "approved") {
        return yield* Effect.fail(
          validationError("Only approved Library items are citable"),
        );
      }
      return { surface, ref: item.contentHash };
    }),
});
