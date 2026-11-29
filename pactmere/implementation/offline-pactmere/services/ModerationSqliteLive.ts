import { Effect, Layer, Schema } from "effect";
import { ModerationItem, FlagInput, ReviewInput } from "../../src/domain/Moderation";
import { validationError, databaseError, notFound } from "../../src/lib/effect";
import { trySqlite, requireSqliteDb } from "../db/store";
import { issueId } from "../db/ids";
import { moderationQueue, posts } from "../db/schema-sqlite";
import { eq, desc } from "drizzle-orm";
import {
  ModerationService,
  decodeModerationFlag,
} from "../../src/services/ModerationService";
import type { ModerationRepo } from "../../src/services/ModerationService";

type ModRow = typeof moderationQueue.$inferSelect;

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

/**
 * SQLite implementation of ModerationRepo for offline Pactmere.
 * Fully DB-backed (stronger than the Neon memory + best-effort mirror),
 * including the flagged post write.
 */
const makeSqliteModeration = (): ModerationRepo => {
  return {
    flag: (input) =>
      Effect.gen(function* () {
        const decoded = yield* decodeModerationFlag(input);
        const db = yield* requireSqliteDb();
        const id = issueId("mod");
        const now = new Date();
        const inserted = yield* trySqlite<ModRow[]>(
          () =>
            db
              .insert(moderationQueue)
              .values({
                id,
                postId: decoded.postId,
                reason: decoded.reason,
                status: "pending",
                createdAt: now,
              })
              .returning()
              .all(),
          "Failed to flag post",
        );
        const row = inserted[0];
        if (!row) return yield* Effect.fail(databaseError("Insert returned no row"));
        yield* trySqlite<unknown>(
          () =>
            db
              .update(posts)
              .set({ flagged: true })
              .where(eq(posts.id, decoded.postId))
              .run(),
          "Failed to flag post",
        ).pipe(Effect.ignore);
        return toDomain(row);
      }),
    review: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(ReviewInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid review", e as never)),
        );
        const db = yield* requireSqliteDb();
        const updated = yield* trySqlite<ModRow[]>(
          () =>
            db
              .update(moderationQueue)
              .set({
                status: decoded.status,
                reviewer: decoded.reviewer,
                reviewedAt: new Date(),
              })
              .where(eq(moderationQueue.id, decoded.moderationId))
              .returning()
              .all(),
          "Failed to review moderation item",
        );
        const row = updated[0];
        if (!row)
          return yield* Effect.fail(
            notFound(`Moderation item not found: ${decoded.moderationId}`),
          );
        yield* trySqlite(
          () =>
            db
              .update(posts)
              .set({ flagged: decoded.status === "hidden" })
              .where(eq(posts.id, row.postId))
              .run(),
          "Failed to apply moderation decision",
        );
        return toDomain(row);
      }),
    list: (status) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<ModRow[]>(() => {
          if (status)
            return db
              .select()
              .from(moderationQueue)
              .where(eq(moderationQueue.status, status))
              .orderBy(desc(moderationQueue.createdAt))
              .all();
          return db
            .select()
            .from(moderationQueue)
            .orderBy(desc(moderationQueue.createdAt))
            .all();
        }, "Failed to list moderation");
        return rows.map(toDomain);
      }),
  };
};

export const ModerationSqliteLive = Layer.succeed(
  ModerationService,
  makeSqliteModeration(),
);
