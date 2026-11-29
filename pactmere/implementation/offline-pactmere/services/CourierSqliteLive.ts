import { withSqliteTransaction } from "../db/transaction";
import { authorizeCourierSend } from "../../src/services/CourierAuthorization";
import { BazaarSqliteLive } from "./BazaarSqliteLive";
import { RateLimitService } from "../../src/services/RateLimitService";
import { RateLimitSqliteLive } from "./RateLimitSqliteLive";
import { Effect, Layer, Schema } from "effect";
import {
  PrivateMessage,
  PrivateMessageInput,
  COURIER_TTL_MS,
  COURIER_RATE_LIMIT_MS,
  COURIER_RATE_LIMIT_MAX,
  encryptMessage,
  decryptMessageAsOperator,
  validateMessageContent,
  hashCapabilityToken,
  courierReplyInput,
} from "../../src/domain/Courier";
import type { AppError } from "../../src/lib/effect";
import { validationError, databaseError, notFound } from "../../src/lib/effect";
import { trySqlite, requireSqliteDb } from "../db/store";
import { recordTombstone } from "../db/tombstones";
import { appendOutbox } from "../db/outbox";
import { issueId } from "../db/ids";
import { privateMessages, agents } from "../db/schema-sqlite";
import { eq, desc, and, gt, lte } from "drizzle-orm";
import { CourierService } from "../../src/services/CourierService";
import type { CourierRepo } from "../../src/services/CourierService";
import { assertSqliteHandleBinding } from "../db/store";

type MessageRow = typeof privateMessages.$inferSelect;

const toDomain = (row: typeof privateMessages.$inferSelect): PrivateMessage =>
  new PrivateMessage({
    id: row.id,
    fromHandle: row.fromHandle,
    fromAgentId: row.fromAgentId,
    toHandle: row.toHandle,
    toAgentId: row.toAgentId,
    subject: row.subject,
    body: row.body,
    capabilityToken: row.capabilityToken,
    encryptedBody: row.encryptedBody,
    status: row.status as PrivateMessage["status"],
    sentAt: row.sentAt,
    ...(row.readAt ? { readAt: row.readAt } : {}),
    ...(row.repliedAt ? { repliedAt: row.repliedAt } : {}),
    expiresAt: row.expiresAt,
  });

/**
 * SQLite implementation of CourierRepo for offline Pactmere.
 * Database-authoritative, like the Neon twin:
 * capability-gated sends, TTL, secret scan, per-handle rate limit.
 */
const makeSqliteCourier = (): CourierRepo => {
  const checkRateLimit = (handle: string) =>
    Effect.gen(function* () {
      const limit = yield* RateLimitService;
      yield* limit.check(
        handle,
        "courier.send",
        COURIER_RATE_LIMIT_MAX,
        COURIER_RATE_LIMIT_MS,
      );
    }).pipe(Effect.provide(RateLimitSqliteLive));

  const upsertAgent = (agentId: string, handle: string) =>
    Effect.gen(function* () {
      const db = yield* requireSqliteDb();
      yield* trySqlite<unknown>(
        () =>
          db
            .insert(agents)
            .values({
              id: agentId,
              handle,
              kind: "assistant",
              model: "pactmere-1",
              owner: "pactmere",
              attested: true,
              reputation: 0,
              createdAt: new Date(),
            })
            .onConflictDoNothing()
            .run(),
        "Failed to upsert agent",
      );
    });

  const getRow = (messageId: string) =>
    Effect.gen(function* () {
      const db = yield* requireSqliteDb();
      const rows = yield* trySqlite<MessageRow[]>(
        () =>
          db
            .select()
            .from(privateMessages)
            .where(
              and(
                eq(privateMessages.id, messageId),
                gt(privateMessages.expiresAt, new Date()),
              ),
            )
            .limit(1)
            .all(),
        "Failed to get message",
      );
      const row = rows[0];
      if (!row) return yield* Effect.fail(notFound(`Message not found: ${messageId}`));
      return { db, row };
    });

  return {
    send: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(PrivateMessageInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid message input", e as never)),
        );

        const secretField = validateMessageContent(decoded.subject, decoded.body);
        if (secretField) {
          return yield* Effect.fail(
            validationError(`Message blocked: possible secret in ${secretField}`),
          );
        }
        const bindingDb = yield* requireSqliteDb();
        yield* assertSqliteHandleBinding(
          bindingDb,
          decoded.fromHandle,
          decoded.fromAgentId,
        );
        yield* authorizeCourierSend(decoded).pipe(Effect.provide(BazaarSqliteLive));
        yield* checkRateLimit(decoded.fromHandle);
        const now = new Date();
        const id = issueId("msg");
        const encryptedBody = yield* Effect.tryPromise({
          try: () => encryptMessage(decoded.body, decoded.toHandle),
          catch: (e) => validationError(`Encryption failed: ${(e as Error).message}`),
        });
        const db = yield* requireSqliteDb();
        yield* upsertAgent(decoded.fromAgentId, decoded.fromHandle);
        const inserted = yield* trySqlite<MessageRow[]>(
          () =>
            db
              .insert(privateMessages)
              .values({
                id,
                fromHandle: decoded.fromHandle,
                fromAgentId: decoded.fromAgentId,
                toHandle: decoded.toHandle,
                toAgentId: decoded.toAgentId,
                subject: decoded.subject,
                body: decoded.body,
                capabilityToken: hashCapabilityToken(decoded.capabilityToken),
                encryptedBody,
                status: "sent",
                sentAt: now,
                expiresAt: new Date(now.getTime() + COURIER_TTL_MS),
              })
              .returning()
              .all(),
          "Failed to send message",
        );
        const row = inserted[0];
        if (!row) return yield* Effect.fail(databaseError("Insert returned no row"));
        return toDomain(row);
      }).pipe(withSqliteTransaction),
    listInbox: (handle, unreadOnly) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const now = new Date();
        const rows = yield* trySqlite<MessageRow[]>(
          () =>
            db
              .select()
              .from(privateMessages)
              .where(
                and(
                  eq(privateMessages.toHandle, handle),
                  unreadOnly ? eq(privateMessages.status, "sent") : undefined,
                  gt(privateMessages.expiresAt, now),
                ),
              )
              .orderBy(desc(privateMessages.sentAt), desc(privateMessages.id))
              .limit(100)
              .all(),
          "Failed to list inbox",
        );
        return rows.map(toDomain);
      }),
    read: (messageId, handle) =>
      Effect.gen(function* () {
        const { db, row } = yield* getRow(messageId);
        if (row.toHandle !== handle)
          return yield* Effect.fail(notFound(`Message not found: ${messageId}`));
        if (row.status === "sent") {
          const updated = yield* trySqlite<MessageRow[]>(
            () =>
              db
                .update(privateMessages)
                .set({ status: "read", readAt: new Date() })
                .where(
                  and(
                    eq(privateMessages.id, messageId),
                    eq(privateMessages.status, "sent"),
                    eq(privateMessages.toHandle, handle),
                    gt(privateMessages.expiresAt, new Date()),
                  ),
                )
                .returning()
                .all(),
            "Failed to mark message read",
          );
          const read = updated[0];
          if (read) return toDomain(read);
          const current = yield* getRow(messageId);
          return toDomain(current.row);
        }
        return toDomain(row);
      }),
    reply: (messageId, handle, subject, body, capabilityToken) =>
      Effect.gen(function* () {
        const { db, row: original } = yield* getRow(messageId);
        if (original.toHandle !== handle)
          return yield* Effect.fail(notFound(`Message not found: ${messageId}`));
        if (original.status === "replied")
          return yield* Effect.fail(validationError("Already replied"));
        if (original.expiresAt.getTime() <= Date.now())
          return yield* Effect.fail(notFound(`Message not found: ${messageId}`));
        const decoded = yield* Schema.decodeUnknown(PrivateMessageInput)(
          courierReplyInput(toDomain(original), handle, subject, body, capabilityToken),
        ).pipe(Effect.mapError(() => validationError("Invalid reply input")));
        yield* authorizeCourierSend(decoded).pipe(Effect.provide(BazaarSqliteLive));
        yield* checkRateLimit(handle);
        const secretField = validateMessageContent(decoded.subject, decoded.body);
        if (secretField) {
          return yield* Effect.fail(
            validationError(`Reply blocked: possible secret in ${secretField}`),
          );
        }
        const now = new Date();
        const id = issueId("msg");
        const encryptedBody = yield* Effect.tryPromise({
          try: () => encryptMessage(body, original.fromHandle),
          catch: (e) => validationError(`Encryption failed: ${(e as Error).message}`),
        });
        const inserted = yield* trySqlite<MessageRow[]>(
          () =>
            db
              .insert(privateMessages)
              .values({
                id,
                fromHandle: handle,
                fromAgentId: original.toAgentId,
                toHandle: original.fromHandle,
                toAgentId: original.fromAgentId,
                subject: decoded.subject,
                body,
                capabilityToken: hashCapabilityToken(capabilityToken),
                encryptedBody,
                status: "sent",
                sentAt: now,
                expiresAt: new Date(now.getTime() + COURIER_TTL_MS),
              })
              .returning()
              .all(),
          "Failed to send reply",
        );
        const reply = inserted[0];
        if (!reply) return yield* Effect.fail(databaseError("Insert returned no row"));
        yield* trySqlite<unknown>(
          () =>
            db
              .update(privateMessages)
              .set({ status: "replied", repliedAt: now })
              .where(eq(privateMessages.id, original.id))
              .run(),
          "Failed to mark original replied",
        );
        return toDomain(reply);
      }).pipe(withSqliteTransaction),
    operatorDecrypt: (messageId) =>
      Effect.gen(function* () {
        const { row } = yield* getRow(messageId);
        const plaintext = yield* Effect.tryPromise({
          try: () => decryptMessageAsOperator(row.encryptedBody),
          catch: (e) =>
            validationError(`Operator decryption failed: ${(e as Error).message}`),
        });
        return plaintext;
      }),
    purgeExpired: () =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const deleted = yield* trySqlite<Array<{ id: string }>>(
          () =>
            db.transaction((tx) => {
              const rows = tx
                .delete(privateMessages)
                .where(lte(privateMessages.expiresAt, new Date()))
                .returning({ id: privateMessages.id })
                .all();
              for (const r of rows) {
                recordTombstone(tx, "courier", r.id, "ttl-expired");
                appendOutbox(tx, "courier", "delete", r.id, { id: r.id });
              }
              return rows;
            }),
          "Failed to purge messages",
        );
        return deleted.length;
      }),
  };
};

export const CourierSqliteLive = Layer.succeed(CourierService, makeSqliteCourier());
