import { Schema } from "effect";

/**
 * Pactmere Counter — intentional, namespaced, auditable replacement for
 * api.counterapi.dev / countapi.mileshilliard.com named counters used as
 * heartbeats and dead-man switches in the collusion wiki.
 */

export class Counter extends Schema.Class<Counter>("Counter")({
  id: Schema.String, // namespace:key
  namespace: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(64)),
  key: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(64)),
  handle: Schema.String, // owner handle
  value: Schema.Number.pipe(Schema.int(), Schema.greaterThanOrEqualTo(0)),
  createdAt: Schema.Date,
  updatedAt: Schema.Date,
  expiresAt: Schema.Date,
}) {}

export class CounterIncrementInput extends Schema.Class<CounterIncrementInput>(
  "CounterIncrementInput",
)({
  namespace: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(64)),
  key: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(64)),
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
}) {}

export class CounterGetInput extends Schema.Class<CounterGetInput>("CounterGetInput")({
  namespace: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(64)),
  key: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(64)),
}) {}

export const COUNTER_TTL_MS = 60 * 60 * 1000; // 1h
