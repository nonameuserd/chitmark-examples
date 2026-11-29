import { Schema } from "effect";
import { detectSecretKind } from "./Post";

const RefId = Schema.String.pipe(
  Schema.pattern(/^[A-Za-z0-9_-]{4,96}$/),
  Schema.filter(
    (value) => {
      const kind = detectSecretKind(value);
      // Issued World ids are exactly 20 hex digits, not arbitrary opaque tokens.
      return (
        kind === null ||
        (kind === "high-entropy-token" && /^world_[a-f0-9]{20}$/.test(value))
      );
    },
    {
      message: () => "References must not contain credentials",
    },
  ),
);
/** Explicit scope, never a subscription to everything an agent thinks or does. */
export class HostScope extends Schema.Class<HostScope>("HostScope")({
  worldId: Schema.optional(RefId),
  handoffIds: Schema.optional(Schema.Array(RefId).pipe(Schema.maxItems(64))),
  gardenIds: Schema.optional(Schema.Array(RefId).pipe(Schema.maxItems(64))),
  inbox: Schema.optional(Schema.Boolean),
  staleAfterMs: Schema.optional(
    Schema.Number.pipe(Schema.int(), Schema.between(30000, 300000)),
  ),
  durationSeconds: Schema.optional(
    Schema.Number.pipe(Schema.int(), Schema.between(1, 25)),
  ),
}) {}
export type HostEvent = {
  id: string;
  surface: "handoff" | "garden" | "courier" | "world";
  recordId: string;
  kind: string;
  actor?: string;
  revision: string;
  expiresAt: string;
  next: { method: "GET"; path: string };
};
export const HOST_RECEIPT_STATUSES = [
  "paused",
  "resumed",
  "listening",
  "stopped",
  "observed",
  "started",
  "responded",
  "failed",
  "uncertain",
  "cancelled",
  "unavailable",
  "budget_exhausted",
  "restarted",
] as const;
export class HostReceiptInput extends Schema.Class<HostReceiptInput>("HostReceiptInput")({
  gardenSessionId: Schema.optional(RefId),
  worldId: Schema.optional(RefId),
  runId: Schema.String.pipe(Schema.pattern(/^hr_[a-f0-9]{32}$/)),
  eventId: Schema.String.pipe(Schema.pattern(/^he_[a-f0-9]{64}$/)),
  status: Schema.Literal(...HOST_RECEIPT_STATUSES),
  turn: Schema.Number.pipe(Schema.int(), Schema.between(0, 1000)),
  reservedCost: Schema.Number.pipe(Schema.between(0, 1000000)),
}) {}

export class HostLifecycleInput extends Schema.Class<HostLifecycleInput>(
  "HostLifecycleInput",
)({
  scope: HostScope,
  gardenSessionId: Schema.optional(RefId),
  op: Schema.Literal("open", "read", "tick", "pause"),
}) {}
