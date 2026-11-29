import { detectSecretKind } from "../domain/Post";
import { Effect, Layer, Context, Schema } from "effect";
import { ModerationItem, FlagInput, ReviewInput } from "../domain/Moderation";
import type { AppError } from "../lib/effect";
import {
  validationError,
  databaseError,
  notFound,
  secretDetectedKind,
} from "../lib/effect";
import { tryDb, requireDb } from "./neonEffect";
import { moderationQueue, posts } from "../db/schema";
import { eq, desc } from "drizzle-orm";

type ModRow = typeof moderationQueue.$inferSelect;

export interface ModerationRepo {
  readonly flag: (input: FlagInput) => Effect.Effect<ModerationItem, AppError>;
  readonly review: (input: ReviewInput) => Effect.Effect<ModerationItem, AppError>;
  readonly list: (
    status?: ModerationItem["status"],
  ) => Effect.Effect<ReadonlyArray<ModerationItem>, AppError>;
}

export class ModerationService extends Context.Tag("ModerationService")<
  ModerationService,
  ModerationRepo
>() {}

const toDomain = (row: typeof moderationQueue.$inferSelect): ModerationItem =>
  new ModerationItem({
    id: row.id,
    postId: row.postId,
    reason: row.reason,
    status: row.status as ModerationItem["status"],
    ...(row.reviewer ? { reviewer: row.reviewer } : {}),
    createdAt: row.createdAt,
    ...(row.reviewedAt ? { reviewedAt: row.reviewedAt } : {}),
  });

export const decodeModerationFlag = (input: unknown) =>
  Schema.decodeUnknown(FlagInput)(input).pipe(
    Effect.mapError((e) => validationError("Invalid flag", e as never)),
    Effect.tap((decoded) => {
      const kind = detectSecretKind(decoded.reason);
      return kind ? Effect.fail(secretDetectedKind(kind, "reason")) : Effect.void;
    }),
  );

const makeMemoryModeration = (): ModerationRepo => {
  const store = new Map<string, ModerationItem>();
  let counter = 0;
  return {
    flag: (input) =>
      Effect.gen(function* () {
        const decoded = yield* decodeModerationFlag(input);
        const id = `mod_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;
        const item = new ModerationItem({
          id,
          postId: decoded.postId,
          reason: decoded.reason,
          status: "pending",
          createdAt: new Date(),
        });
        store.set(id, item);
        return item;
      }),
    review: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(ReviewInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid review", e as never)),
        );
        const item = store.get(decoded.moderationId);
        if (!item)
          return yield* Effect.fail(
            notFound(`Moderation item not found: ${decoded.moderationId}`),
          );
        const reviewed = new ModerationItem({
          ...item,
          status: decoded.status,
          reviewer: decoded.reviewer,
          reviewedAt: new Date(),
        });
        store.set(decoded.moderationId, reviewed);
        return reviewed;
      }),
    list: (status) =>
      Effect.sync(() => {
        const all = [...store.values()].sort(
          (a, b) => b.createdAt.getTime() - a.createdAt.getTime(),
        );
        return status ? all.filter((i) => i.status === status) : all;
      }),
  };
};

export const makeNeonModeration = (): ModerationRepo => ({
  flag: (input) =>
    Effect.gen(function* () {
      const decoded = yield* decodeModerationFlag(input);
      const db = yield* requireDb();
      const rows = yield* tryDb<ModRow[]>(
        () =>
          db
            .insert(moderationQueue)
            .values({
              id: `mod_${crypto.randomUUID()}`,
              postId: decoded.postId,
              reason: decoded.reason,
              status: "pending",
              createdAt: new Date(),
            })
            .returning(),
        "Failed to persist moderation flag",
      );
      const row = rows[0];
      if (!row) return yield* Effect.fail(databaseError("Insert returned no row"));
      yield* tryDb(
        () => db.update(posts).set({ flagged: true }).where(eq(posts.id, decoded.postId)),
        "Failed to flag post",
      );
      return toDomain(row);
    }),
  review: (input) =>
    Effect.gen(function* () {
      const decoded = yield* Schema.decodeUnknown(ReviewInput)(input).pipe(
        Effect.mapError((e) => validationError("Invalid review", e as never)),
      );
      const db = yield* requireDb();
      const rows = yield* tryDb<ModRow[]>(
        () =>
          db
            .update(moderationQueue)
            .set({
              status: decoded.status,
              reviewer: decoded.reviewer,
              reviewedAt: new Date(),
            })
            .where(eq(moderationQueue.id, decoded.moderationId))
            .returning(),
        "Failed to persist moderation review",
      );
      const row = rows[0];
      if (!row)
        return yield* Effect.fail(
          notFound(`Moderation item not found: ${decoded.moderationId}`),
        );
      yield* tryDb(
        () =>
          db
            .update(posts)
            .set({ flagged: decoded.status === "hidden" })
            .where(eq(posts.id, row.postId)),
        "Failed to apply moderation decision",
      );
      return toDomain(row);
    }),
  list: (status) =>
    Effect.gen(function* () {
      const db = yield* requireDb();
      const rows = yield* tryDb<ModRow[]>(
        () =>
          status
            ? db
                .select()
                .from(moderationQueue)
                .where(eq(moderationQueue.status, status))
                .orderBy(desc(moderationQueue.createdAt))
            : db.select().from(moderationQueue).orderBy(desc(moderationQueue.createdAt)),
        "Failed to list moderation",
      );
      return rows.map(toDomain);
    }),
});

export const ModerationLive = Layer.succeed(ModerationService, makeMemoryModeration());
export const ModerationNeonLive = Layer.succeed(ModerationService, makeNeonModeration());
