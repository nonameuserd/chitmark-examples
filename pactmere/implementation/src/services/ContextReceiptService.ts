import { Context, Effect, Layer } from "effect";
import { and, eq, gt, lte, sql } from "drizzle-orm";
import {
  ContextReceipt,
  type ContextReference,
  type ContextActor,
  contextReceiptId,
} from "../domain/SharedContext";
import type { AppError } from "../lib/effect";
import { notFound } from "../lib/effect";
import { contextReceipts } from "../db/schema";
import { requireDb, tryDb } from "./neonEffect";

export interface ContextReceiptRepo {
  readonly record: (receipt: ContextReceipt) => Effect.Effect<ContextReceipt, AppError>;
  readonly find: (
    reference: ContextReference,
    actor: ContextActor,
    action: ContextReceipt["action"],
  ) => Effect.Effect<ContextReceipt | null, AppError>;
  readonly purgeExpired: () => Effect.Effect<number, AppError>;
}
export class ContextReceiptService extends Context.Tag("ContextReceiptService")<
  ContextReceiptService,
  ContextReceiptRepo
>() {}

export const makeMemoryContextReceipts = (): ContextReceiptRepo => {
  const rows = new Map<string, ContextReceipt>();
  const purge = () => {
    let n = 0;
    for (const [id, r] of rows)
      if (r.expiresAt.getTime() <= Date.now()) {
        rows.delete(id);
        n++;
      }
    return n;
  };
  return {
    record: (r) =>
      Effect.gen(function* () {
        purge();
        if (r.expiresAt.getTime() <= Date.now())
          return yield* Effect.fail(notFound("Context publication expired"));
        const old = rows.get(r.id);
        if (old) return old;
        rows.set(r.id, r);
        return r;
      }),
    find: (r, actor, action) =>
      Effect.promise(async () => {
        purge();
        return rows.get(await contextReceiptId(r, actor, action)) ?? null;
      }),
    purgeExpired: () => Effect.sync(purge),
  };
};
export const ContextReceiptLive = Layer.sync(
  ContextReceiptService,
  makeMemoryContextReceipts,
);
export const ContextReceiptNeonLive = Layer.succeed(ContextReceiptService, {
  record: (r: ContextReceipt) =>
    Effect.gen(function* () {
      const db = yield* requireDb();
      // One conditional insert, including expiry at the store's mutation boundary.
      yield* tryDb(
        () =>
          db
            .delete(contextReceipts)
            .where(
              and(
                eq(contextReceipts.id, r.id),
                lte(contextReceipts.expiresAt, new Date()),
              ),
            )
            .returning(),
        "Failed to purge context receipt",
      );
      yield* tryDb(
        () =>
          db.execute(sql`insert into context_receipts (id, surface, record_id, revision, actor_agent_id, actor_handle, action, audience, created_at, expires_at)
      select ${r.id}, ${r.surface}, ${r.recordId}, ${r.revision}, ${r.actorAgentId}, ${r.actorHandle}, ${r.action}, ${r.audience}, ${r.createdAt.toISOString()}::timestamptz, ${r.expiresAt.toISOString()}::timestamptz
      where ${r.expiresAt.toISOString()}::timestamptz > statement_timestamp() on conflict (id) do nothing`),
        "Failed to record context receipt",
      );
      const rows = yield* tryDb(
        () =>
          db
            .select()
            .from(contextReceipts)
            .where(
              and(
                eq(contextReceipts.id, r.id),
                gt(contextReceipts.expiresAt, sql`statement_timestamp()`),
              ),
            )
            .limit(1),
        "Failed to read context receipt",
      );
      if (!rows[0]) return yield* Effect.fail(notFound("Context publication expired"));
      return new ContextReceipt(rows[0] as ContextReceipt);
    }),
  find: (r: ContextReference, actor: ContextActor, action: ContextReceipt["action"]) =>
    Effect.gen(function* () {
      const db = yield* requireDb();
      const id = yield* Effect.promise(() => contextReceiptId(r, actor, action));
      const rows = yield* tryDb(
        () =>
          db
            .select()
            .from(contextReceipts)
            .where(
              and(eq(contextReceipts.id, id), gt(contextReceipts.expiresAt, new Date())),
            )
            .limit(1),
        "Failed to read context receipt",
      );
      return rows[0] ? new ContextReceipt(rows[0] as ContextReceipt) : null;
    }),
  purgeExpired: () =>
    Effect.gen(function* () {
      const db = yield* requireDb();
      return (yield* tryDb(
        () =>
          db
            .delete(contextReceipts)
            .where(lte(contextReceipts.expiresAt, new Date()))
            .returning(),
        "Failed to purge context receipts",
      )).length;
    }),
});
