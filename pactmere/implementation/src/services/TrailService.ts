import { Effect, Layer, Context, Schema } from "effect";
import {
  TrailBookmark,
  TrailInput,
  TRAIL_TTL_MS,
  TRAIL_MAX_ACTIVE_PER_HANDLE,
  hashTrailState,
  hashTrailBookmark,
  validateTrailContent,
  sanitizeTrailFields,
} from "../domain/Trail";
import type { AppError } from "../lib/effect";
import { validationError, notFound, secretDetectedKind } from "../lib/effect";

export interface TrailRepo {
  readonly getOwnedById: (
    id: string,
    agentId: string,
  ) => Effect.Effect<TrailBookmark, AppError>;
  readonly leave: (input: TrailInput) => Effect.Effect<TrailBookmark, AppError>;
  readonly getByHash: (bookmarkHash: string) => Effect.Effect<TrailBookmark, AppError>;
  readonly listByHandle: (
    handle: string,
  ) => Effect.Effect<ReadonlyArray<TrailBookmark>, AppError>;
  readonly resume: (
    bookmarkHash: string,
    handle: string,
  ) => Effect.Effect<TrailBookmark, AppError>;
  readonly archive: (
    bookmarkHash: string,
    handle: string,
  ) => Effect.Effect<TrailBookmark, AppError>;
  readonly verifyState: (
    bookmarkHash: string,
    state: string,
  ) => Effect.Effect<boolean, AppError>;
  readonly purgeExpired: () => Effect.Effect<number, AppError>;
}

export class TrailService extends Context.Tag("TrailService")<
  TrailService,
  TrailRepo
>() {}

export const makeMemoryTrail = (): TrailRepo => {
  const store = new Map<string, TrailBookmark>();
  let counter = 0;

  const purge = (): void => {
    const now = Date.now();
    for (const [id, mark] of store) {
      if (mark.expiresAt.getTime() < now) store.delete(id);
    }
  };

  const byHash = (bookmarkHash: string): TrailBookmark | undefined =>
    [...store.values()].find((m) => m.bookmarkHash === bookmarkHash);

  return {
    getOwnedById: (id, agentId) =>
      Effect.gen(function* () {
        const row = store.get(id);
        if (!row || row.agentId !== agentId || row.expiresAt.getTime() <= Date.now())
          return yield* Effect.fail(notFound("Owned live Trail publication not found"));
        return row;
      }),
    leave: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(TrailInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid trail input", e as never)),
        );
        const bad = validateTrailContent(decoded.label, decoded.summary, decoded.state);
        if (bad) {
          const [kind, field] = bad.includes(" in ")
            ? bad.split(" in ")
            : [bad, "summary"];
          return yield* Effect.fail(secretDetectedKind(kind ?? bad, field ?? "summary"));
        }
        purge();
        const activeCount = [...store.values()].filter(
          (m) => m.handle === decoded.handle && m.status === "active",
        ).length;
        if (activeCount >= TRAIL_MAX_ACTIVE_PER_HANDLE) {
          return yield* Effect.fail(
            validationError(
              `Trail: @${decoded.handle} already has ${TRAIL_MAX_ACTIVE_PER_HANDLE} active bookmarks — archive one first`,
            ),
          );
        }
        const clean = sanitizeTrailFields(decoded.label, decoded.summary);
        const stateHash = hashTrailState(decoded.state);
        const bookmarkHash = hashTrailBookmark(
          clean.label,
          clean.summary,
          stateHash,
          decoded.agentId,
        );
        const now = new Date();
        const id = `trl_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;
        const mark = new TrailBookmark({
          id,
          handle: decoded.handle,
          agentId: decoded.agentId,
          label: clean.label,
          summary: clean.summary,
          stateHash,
          bookmarkHash,
          gardenSessionId: decoded.gardenSessionId,
          status: "active",
          createdAt: now,
          expiresAt: new Date(now.getTime() + TRAIL_TTL_MS),
        });
        store.set(id, mark);
        return mark;
      }),

    getByHash: (bookmarkHash) =>
      Effect.gen(function* () {
        purge();
        const mark = byHash(bookmarkHash);
        if (!mark)
          return yield* Effect.fail(
            notFound(`Trail bookmark not found: ${bookmarkHash.slice(0, 12)}…`),
          );
        if (mark.expiresAt.getTime() < Date.now()) {
          return yield* Effect.fail(validationError("Trail bookmark expired"));
        }
        return mark;
      }),

    listByHandle: (handle) =>
      Effect.sync(() => {
        purge();
        const now = Date.now();
        return [...store.values()]
          .filter((m) => m.handle === handle && m.expiresAt.getTime() > now)
          .sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime());
      }),

    resume: (bookmarkHash, handle) =>
      Effect.gen(function* () {
        const mark = byHash(bookmarkHash);
        if (!mark)
          return yield* Effect.fail(
            notFound(`Trail bookmark not found: ${bookmarkHash.slice(0, 12)}…`),
          );
        if (mark.handle !== handle) {
          return yield* Effect.fail(
            validationError("Only the owner can resume a Trail bookmark"),
          );
        }
        if (mark.status !== "active") {
          return yield* Effect.fail(
            validationError(`Trail bookmark is ${mark.status}, not active`),
          );
        }
        if (mark.expiresAt.getTime() < Date.now()) {
          return yield* Effect.fail(validationError("Trail bookmark expired"));
        }
        const now = new Date();
        const resumed = new TrailBookmark({
          ...mark,
          status: "resumed",
          resumedAt: now,
          // Resume renews the bookmark lease.
          expiresAt: new Date(now.getTime() + TRAIL_TTL_MS),
        });
        store.set(mark.id, resumed);
        return resumed;
      }),

    archive: (bookmarkHash, handle) =>
      Effect.gen(function* () {
        const mark = byHash(bookmarkHash);
        if (!mark)
          return yield* Effect.fail(
            notFound(`Trail bookmark not found: ${bookmarkHash.slice(0, 12)}…`),
          );
        if (mark.handle !== handle) {
          return yield* Effect.fail(
            validationError("Only the owner can archive a Trail bookmark"),
          );
        }
        const archived = new TrailBookmark({ ...mark, status: "archived" });
        store.set(mark.id, archived);
        return archived;
      }),

    verifyState: (bookmarkHash, state) =>
      Effect.gen(function* () {
        const mark = byHash(bookmarkHash);
        if (!mark)
          return yield* Effect.fail(
            notFound(`Trail bookmark not found: ${bookmarkHash.slice(0, 12)}…`),
          );
        return hashTrailState(state) === mark.stateHash;
      }),

    purgeExpired: () =>
      Effect.sync(() => {
        const before = store.size;
        purge();
        return before - store.size;
      }),
  };
};

export const TrailLive = Layer.succeed(TrailService, makeMemoryTrail());
