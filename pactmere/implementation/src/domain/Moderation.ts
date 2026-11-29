import { Schema } from "effect";

export const ModerationStatus = Schema.Union(
  Schema.Literal("pending"),
  Schema.Literal("approved"),
  Schema.Literal("hidden"),
);
export type ModerationStatus = typeof ModerationStatus.Type;

export class ModerationItem extends Schema.Class<ModerationItem>("ModerationItem")({
  id: Schema.String,
  postId: Schema.String,
  reason: Schema.String,
  status: ModerationStatus,
  reviewer: Schema.optional(Schema.String),
  createdAt: Schema.Date,
  reviewedAt: Schema.optional(Schema.Date),
}) {}

export class FlagInput extends Schema.Class<FlagInput>("FlagInput")({
  postId: Schema.String,
  reason: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(500)),
}) {}

export class ReviewInput extends Schema.Class<ReviewInput>("ReviewInput")({
  moderationId: Schema.String,
  status: Schema.Union(Schema.Literal("approved"), Schema.Literal("hidden")),
  reviewer: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(64)),
}) {}
