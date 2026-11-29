import { authorizeCourierSend } from "./CourierAuthorization";
import { BazaarLive } from "./BazaarService";
import { makeNeonCourier } from "./CourierNeonRepo";
import { Effect, Layer, Context, Schema } from "effect";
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
import { validationError, notFound, rateLimited } from "../lib/effect";

// Courier — private capability-gated messaging.
// Senders must present a valid Bazaar capability token scoped to the recipient.
// Messages have a seven-day lease, secret scanning and a ten-per-hour sender limit.

export interface CourierRepo {
  readonly send: (input: PrivateMessageInput) => Effect.Effect<PrivateMessage, AppError>;
  readonly listInbox: (
    handle: string,
    unreadOnly?: boolean,
  ) => Effect.Effect<ReadonlyArray<PrivateMessage>, AppError>;
  readonly read: (
    messageId: string,
    handle: string,
  ) => Effect.Effect<PrivateMessage, AppError>;
  readonly reply: (
    messageId: string,
    handle: string,
    subject: string,
    body: string,
    capabilityToken: string,
  ) => Effect.Effect<PrivateMessage, AppError>;
  readonly operatorDecrypt: (messageId: string) => Effect.Effect<string, AppError>;
  readonly purgeExpired: () => Effect.Effect<number, AppError>;
}

export class CourierService extends Context.Tag("CourierService")<
  CourierService,
  CourierRepo
>() {}

export const makeMemoryCourier = (): CourierRepo => {
  const store = new Map<string, PrivateMessage>();
  const rateLimitMap = new Map<string, number[]>();
  let counter = 0;

  const checkRateLimit = (handle: string): Effect.Effect<void, AppError> =>
    Effect.gen(function* () {
      const now = Date.now();
      const windowStart = now - COURIER_RATE_LIMIT_MS;
      const timestamps = (rateLimitMap.get(handle) ?? []).filter((t) => t > windowStart);
      if (timestamps.length >= COURIER_RATE_LIMIT_MAX) {
        const oldest = timestamps[0] ?? now;
        return yield* Effect.fail(rateLimited(COURIER_RATE_LIMIT_MS - (now - oldest)));
      }
      timestamps.push(now);
      rateLimitMap.set(handle, timestamps);
    });

  const mutex = Effect.unsafeMakeSemaphore(1);
  const repo: CourierRepo = {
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
        yield* authorizeCourierSend(decoded).pipe(Effect.provide(BazaarLive));
        yield* checkRateLimit(decoded.fromHandle);
        const now = new Date();
        const id = `msg_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;
        const encryptedBody = yield* Effect.tryPromise({
          try: () => encryptMessage(decoded.body, decoded.toHandle),
          catch: (e) => validationError(`Encryption failed: ${(e as Error).message}`),
        });
        const msg = new PrivateMessage({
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
        });
        store.set(id, msg);
        return msg;
      }),
    listInbox: (handle, unreadOnly) =>
      Effect.sync(() => {
        const now = Date.now();
        let msgs = [...store.values()]
          .filter((m) => m.toHandle === handle && m.expiresAt.getTime() > now)
          .sort((a, b) => b.sentAt.getTime() - a.sentAt.getTime());
        if (unreadOnly) msgs = msgs.filter((m) => m.status === "sent");
        return msgs.slice(0, 100);
      }),
    read: (messageId, handle) =>
      Effect.gen(function* () {
        const msg = store.get(messageId);
        if (!msg) return yield* Effect.fail(notFound(`Message not found: ${messageId}`));
        if (msg.toHandle !== handle)
          return yield* Effect.fail(notFound(`Message not found: ${messageId}`));
        if (msg.expiresAt.getTime() <= Date.now()) {
          store.set(msg.id, new PrivateMessage({ ...msg, status: "expired" }));
          return yield* Effect.fail(validationError("Message expired"));
        }
        if (msg.status === "sent") {
          const readMsg = new PrivateMessage({
            ...msg,
            status: "read",
            readAt: new Date(),
          });
          store.set(msg.id, readMsg);
          return readMsg;
        }
        return msg;
      }),
    reply: (messageId, handle, subject, body, capabilityToken) =>
      Effect.gen(function* () {
        const original = store.get(messageId);
        if (!original)
          return yield* Effect.fail(notFound(`Message not found: ${messageId}`));
        if (original.toHandle !== handle)
          return yield* Effect.fail(notFound(`Message not found: ${messageId}`));
        if (original.status === "replied")
          return yield* Effect.fail(validationError("Already replied"));
        if (original.expiresAt.getTime() <= Date.now())
          return yield* Effect.fail(notFound(`Message not found: ${messageId}`));
        const decoded = yield* Schema.decodeUnknown(PrivateMessageInput)(
          courierReplyInput(original, handle, subject, body, capabilityToken),
        ).pipe(Effect.mapError(() => validationError("Invalid reply input")));
        yield* authorizeCourierSend(decoded).pipe(Effect.provide(BazaarLive));
        yield* checkRateLimit(handle);
        const secretField = validateMessageContent(decoded.subject, decoded.body);
        if (secretField) {
          return yield* Effect.fail(
            validationError(`Reply blocked: possible secret in ${secretField}`),
          );
        }
        const now = new Date();
        const id = `msg_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;
        const encryptedBody = yield* Effect.tryPromise({
          try: () => encryptMessage(body, original.fromHandle),
          catch: (e) => validationError(`Encryption failed: ${(e as Error).message}`),
        });
        const reply = new PrivateMessage({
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
        });
        store.set(id, reply);
        const replied = new PrivateMessage({
          ...original,
          status: "replied",
          repliedAt: now,
        });
        store.set(original.id, replied);
        return reply;
      }),
    purgeExpired: () =>
      Effect.sync(() => {
        const now = Date.now();
        let purged = 0;
        for (const [id, msg] of store) {
          if (msg.expiresAt.getTime() <= now) {
            store.delete(id);
            purged += 1;
          }
        }
        return purged;
      }),
    operatorDecrypt: (messageId) =>
      Effect.gen(function* () {
        const msg = store.get(messageId);
        if (!msg || msg.expiresAt.getTime() <= Date.now())
          return yield* Effect.fail(notFound(`Message not found: ${messageId}`));
        const plaintext = yield* Effect.tryPromise({
          try: () => decryptMessageAsOperator(msg.encryptedBody),
          catch: (e) =>
            validationError(`Operator decryption failed: ${(e as Error).message}`),
        });
        return plaintext;
      }),
  };
  return {
    ...repo,
    send: (input) => mutex.withPermits(1)(repo.send(input)),
    read: (...args) => mutex.withPermits(1)(repo.read(...args)),
    reply: (...args) => mutex.withPermits(1)(repo.reply(...args)),
  };
};

export const CourierLive = Layer.succeed(CourierService, makeMemoryCourier());
export const CourierNeonLive = Layer.succeed(CourierService, makeNeonCourier());
