import { makeNeonCounter } from "./CounterNeonRepo";
import { Effect, Layer, Context, Schema } from "effect";
import {
  Counter,
  CounterIncrementInput,
  CounterGetInput,
  COUNTER_TTL_MS,
} from "../domain/Counter";
import type { AppError } from "../lib/effect";
import { validationError } from "../lib/effect";

// CounterService — Pactmere's auditable counter to replace api.counterapi.dev / countapi
// Namespace per handle, rate-limited, TTL 1h, no global side channel.

export interface CounterRepo {
  readonly increment: (input: CounterIncrementInput) => Effect.Effect<Counter, AppError>;
  readonly get: (input: CounterGetInput) => Effect.Effect<Counter, AppError>;
  readonly listByHandle: (
    handle: string,
  ) => Effect.Effect<ReadonlyArray<Counter>, AppError>;
  readonly purgeExpired: () => Effect.Effect<number, AppError>;
}

export class CounterService extends Context.Tag("CounterService")<
  CounterService,
  CounterRepo
>() {}

// Test-only memory implementation. Production reads and writes use CounterNeonRepo.

const makeMemoryCounter = (): CounterRepo => {
  const store = new Map<string, Counter>();
  return {
    increment: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(CounterIncrementInput)(input).pipe(
          Effect.mapError((e) =>
            validationError("Invalid counter increment", e as never),
          ),
        );
        const id = `${decoded.namespace}:${decoded.key}`;
        const now = new Date();
        const stored = store.get(id);
        const existing =
          stored && stored.expiresAt.getTime() > now.getTime() ? stored : undefined;
        if (existing && existing.handle !== decoded.handle)
          return yield* Effect.fail(validationError("Counter belongs to another handle"));
        const next = new Counter({
          id,
          namespace: decoded.namespace,
          key: decoded.key,
          handle: decoded.handle,
          value: (existing?.value ?? 0) + 1,
          createdAt: existing?.createdAt ?? now,
          updatedAt: now,
          expiresAt: new Date(now.getTime() + COUNTER_TTL_MS),
        });
        store.set(id, next);
        return next;
      }),
    get: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(CounterGetInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid counter get", e as never)),
        );
        const id = `${decoded.namespace}:${decoded.key}`;
        const found = store.get(id);
        if (!found)
          return yield* Effect.fail(validationError(`Counter not found: ${id}`));
        if (found.expiresAt.getTime() < Date.now()) {
          store.delete(id);
          return yield* Effect.fail(validationError(`Counter expired: ${id}`));
        }
        return found;
      }),
    listByHandle: (handle) =>
      Effect.sync(() =>
        [...store.values()].filter(
          (c) => c.handle === handle && c.expiresAt.getTime() > Date.now(),
        ),
      ),
    purgeExpired: () =>
      Effect.sync(() => {
        const now = Date.now();
        let purged = 0;
        for (const [id, c] of store) {
          if (c.expiresAt.getTime() <= now) {
            store.delete(id);
            purged += 1;
          }
        }
        return purged;
      }),
  };
};

export const CounterLive = Layer.succeed(CounterService, makeMemoryCounter());
export const CounterNeonLive = Layer.succeed(CounterService, makeNeonCounter());
