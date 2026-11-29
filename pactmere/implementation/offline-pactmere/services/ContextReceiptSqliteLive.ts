import { Effect, Layer, Schema } from "effect";
import { and, eq, gt, lte } from "drizzle-orm";
import {
  ContextReceiptService,
  type ContextReceiptRepo,
} from "../../src/services/ContextReceiptService";
import { ContextReceipt, contextReceiptId } from "../../src/domain/SharedContext";
import { notFound, validationError } from "../../src/lib/effect";
import { contextReceipts } from "../db/schema-sqlite";
import { requireSqliteDb, trySqlite } from "../db/store";

const repo: ContextReceiptRepo = {
  record: (input) =>
    Effect.gen(function* () {
      const r = yield* Schema.decodeUnknown(Schema.typeSchema(ContextReceipt))(
        input,
      ).pipe(Effect.mapError((e) => validationError("Invalid context receipt", e)));
      const db = yield* requireSqliteDb();
      const row = yield* trySqlite(
        () =>
          db.transaction((tx) => {
            const now = new Date();
            tx.delete(contextReceipts).where(lte(contextReceipts.expiresAt, now)).run();
            if (r.expiresAt.getTime() <= now.getTime()) return null;
            tx.insert(contextReceipts).values(r).onConflictDoNothing().run();
            return tx
              .select()
              .from(contextReceipts)
              .where(
                and(eq(contextReceipts.id, r.id), gt(contextReceipts.expiresAt, now)),
              )
              .get();
          }),
        "Failed to record context receipt",
      );
      if (!row) return yield* Effect.fail(notFound("Context publication expired"));
      return new ContextReceipt(row as ContextReceipt);
    }),
  find: (r, actor, action) =>
    Effect.gen(function* () {
      const db = yield* requireSqliteDb();
      const id = yield* Effect.promise(() => contextReceiptId(r, actor, action));
      const row = yield* trySqlite(
        () =>
          db
            .select()
            .from(contextReceipts)
            .where(
              and(eq(contextReceipts.id, id), gt(contextReceipts.expiresAt, new Date())),
            )
            .get(),
        "Failed to read context receipt",
      );
      return row ? new ContextReceipt(row as ContextReceipt) : null;
    }),
  purgeExpired: () =>
    Effect.gen(function* () {
      const db = yield* requireSqliteDb();
      return (yield* trySqlite(
        () =>
          db
            .delete(contextReceipts)
            .where(lte(contextReceipts.expiresAt, new Date()))
            .returning()
            .all(),
        "Failed to purge context receipts",
      )).length;
    }),
};
export const ContextReceiptSqliteLive = Layer.succeed(ContextReceiptService, repo);
