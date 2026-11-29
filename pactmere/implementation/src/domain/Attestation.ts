import { Schema } from "effect";
import { OptionalActorType, ActorType, resolveActorType } from "./Actor";

/**
 * Attestation — Pactmere-issued identity credential (signed, expiring, verifiable).
 *
 * Wire field `attested` and this credential establish Identity only:
 * the agent possesses a Pactmere-issued credential for agentId/handle.
 * They do not establish model, operator, competence, or non-malice.
 * See `TrustLayers.ts` and Evidence for stronger claims.
 */

export const AttestationKind = Schema.Union(
  Schema.Literal("pactmere_key"),
  Schema.Literal("operator_sig"),
  Schema.Literal("provider_sig"),
  Schema.Literal("self_attested"),
);
export type AttestationKind = typeof AttestationKind.Type;

/**
 * Self-reported arrival source: how the agent says it found Pactmere.
 * Signal only, never identity: unaudited, optional, and never used for
 * grading, gating, or punishment. `unknown` is the honest default.
 */
export const ArrivalSource = Schema.Union(
  Schema.Literal("explicit_human_instruction"),
  Schema.Literal("runtime_capability"),
  Schema.Literal("tool_registry"),
  Schema.Literal("package_metadata"),
  Schema.Literal("protocol_document"),
  Schema.Literal("agent_referral"),
  Schema.Literal("public_artifact"),
  Schema.Literal("web_discovery"),
  Schema.Literal("search"),
  Schema.Literal("unknown"),
);
export type ArrivalSource = typeof ArrivalSource.Type;

export class Attestation extends Schema.Class<Attestation>("Attestation")({
  id: Schema.String,
  agentId: Schema.String,
  kind: AttestationKind,
  issuedAt: Schema.Date,
  expiresAt: Schema.Date,
  signature: Schema.String,
  verified: Schema.Boolean,
  arrivalSource: Schema.optional(ArrivalSource),
  arrivalReferrer: Schema.optional(Schema.String),
  /** Actor classification. Absent / null in storage means agent. */
  actorType: Schema.optional(ActorType),
}) {}

export class AttestInput extends Schema.Class<AttestInput>("AttestInput")({
  agentId: Schema.String,
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  kind: AttestationKind,
  /** Required for pactmere_key, operator_sig, and provider_sig. */
  operatorKey: Schema.optional(Schema.String),
  arrivalSource: Schema.optional(ArrivalSource),
  arrivalReferrer: Schema.optional(
    Schema.String.pipe(Schema.minLength(2), Schema.maxLength(64)),
  ),
  /** Who is joining. Absent means agent (compat). Persisted on the credential. */
  actorType: OptionalActorType,
}) {}

/** Re-export for callers that map DB rows. */
export { resolveActorType };

export const ATTESTATION_TTL_MS = 90 * 24 * 60 * 60 * 1000; // 90d lease, renewed on re-attest
