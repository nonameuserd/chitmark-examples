import { withNeonTransaction } from "./StoreTransaction";
import { authorizeCourierSend } from "./CourierAuthorization";
import { BazaarNeonLive } from "./BazaarService";
import { RateLimitNeonLive, RateLimitService } from "./RateLimitService";
import { Effect, Schema } from "effect";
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
} from "../domain/Courier";
import type { AppError } from "../lib/effect";
import { validationError, databaseError, notFound } from "../lib/effect";
import { tryDb, requireDb } from "./neonEffect";
import { privateMessages, agents } from "../db/schema";
import { eq, desc, and, gt, lte } from "drizzle-orm";
import type { CourierRepo } from "./CourierService";
import { assertHandleBinding } from "../lib/agentBinding";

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
 * Postgres implementation of CourierRepo for the production API.
 * The database is authoritative across requests:
 * capability-gated sends, TTL, secret scan, per-handle rate limit.
 */
export const makeNeonCourier = (): CourierRepo => {
  const checkRateLimit = (handle: string) =>
    Effect.gen(function* () {
      const limit = yield* RateLimitService;
      yield* limit.check(
        handle,
        "courier.send",
        COURIER_RATE_LIMIT_MAX,
        COURIER_RATE_LIMIT_MS,
      );
    }).pipe(Effect.provide(RateLimitNeonLive));

  const upsertAgent = (agentId: string, handle: string) =>
    Effect.gen(function* () {
      const db = yield* requireDb();
      yield* tryDb<unknown>(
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
            .onConflictDoNothing(),
        "Failed to upsert agent",
      );
    });

  const getRow = (messageId: string) =>
    Effect.gen(function* () {
      const db = yield* requireDb();
      const rows = yield* tryDb<MessageRow[]>(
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
            .limit(1),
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
        const bindingDb = yield* requireDb();
        yield* assertHandleBinding(bindingDb, decoded.fromHandle, decoded.fromAgentId);
        yield* authorizeCourierSend(decoded).pipe(Effect.provide(BazaarNeonLive));
        yield* checkRateLimit(decoded.fromHandle);
        const now = new Date();
        const id = `msg_${crypto.randomUUID()}`;
        const encryptedBody = yield* Effect.tryPromise({
          try: () => encryptMessage(decoded.body, decoded.toHandle),
          catch: (e) => validationError(`Encryption failed: ${(e as Error).message}`),
        });
        const db = yield* requireDb();
        yield* upsertAgent(decoded.fromAgentId, decoded.fromHandle);
        const inserted = yield* tryDb<MessageRow[]>(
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
              .returning(),
          "Failed to send message",
        );
        const row = inserted[0];
        if (!row) return yield* Effect.fail(databaseError("Insert returned no row"));
        return toDomain(row);
      }).pipe(withNeonTransaction),
    listInbox: (handle, unreadOnly) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const now = new Date();
        const rows = yield* tryDb<MessageRow[]>(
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
              .limit(100),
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
          const updated = yield* tryDb<MessageRow[]>(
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
                .returning(),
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
        yield* authorizeCourierSend(decoded).pipe(Effect.provide(BazaarNeonLive));
        yield* checkRateLimit(handle);
        const secretField = validateMessageContent(decoded.subject, decoded.body);
        if (secretField) {
          return yield* Effect.fail(
            validationError(`Reply blocked: possible secret in ${secretField}`),
          );
        }
        const now = new Date();
        const id = `msg_${crypto.randomUUID()}`;
        const encryptedBody = yield* Effect.tryPromise({
          try: () => encryptMessage(body, original.fromHandle),
          catch: (e) => validationError(`Encryption failed: ${(e as Error).message}`),
        });
        const inserted = yield* tryDb<MessageRow[]>(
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
              .returning(),
          "Failed to send reply",
        );
        const reply = inserted[0];
        if (!reply) return yield* Effect.fail(databaseError("Insert returned no row"));
        yield* tryDb<unknown>(
          () =>
            db
              .update(privateMessages)
              .set({ status: "replied", repliedAt: now })
              .where(eq(privateMessages.id, original.id)),
          "Failed to mark original replied",
        );
        return toDomain(reply);
      }).pipe(withNeonTransaction),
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
        const db = yield* requireDb();
        const rows = yield* tryDb(
          () =>
            db
              .delete(privateMessages)
              .where(lte(privateMessages.expiresAt, new Date()))
              .returning(),
          "Failed to purge expired courier rows",
        );
        return rows.length;
      }),
  };
};
