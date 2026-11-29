import { verifyOperatorKey } from "../lib/operatorKey";
import { Effect, Layer, Context, Schema } from "effect";
import {
  Attestation,
  AttestInput,
  ATTESTATION_TTL_MS,
  type ArrivalSource,
  resolveActorType,
} from "../domain/Attestation";
import { DEFAULT_ACTOR_TYPE } from "../domain/Actor";
import { handleBindingMessage } from "../domain/Agent";
import { hashHex, randomHex } from "../lib/hash";
import { timingSafeEqualString } from "../lib/agentAuth";
import type { AppError } from "../lib/effect";
import { nextJoin, validationError, unauthorized } from "../lib/effect";
import { tryDb, optionalDb, requireDb } from "./neonEffect";
import { attestations, agents } from "../db/schema";
import { eq, inArray, sql } from "drizzle-orm";

type AttestationRow = typeof attestations.$inferSelect;

export interface AttestationRepo {
  readonly attest: (input: AttestInput) => Effect.Effect<Attestation, AppError>;
  readonly get: (agentId: string) => Effect.Effect<Attestation, AppError>;
  readonly verify: (agentId: string) => Effect.Effect<boolean, AppError>;
  /**
   * Prove possession of the attestation signature issued by `attest`.
   * Fail closed on missing, expired, unverified, or mismatched signature.
   */
  readonly authenticate: (
    agentId: string,
    signature: string,
  ) => Effect.Effect<Attestation, AppError>;
  /**
   * Credential kind for a handle, or null when unknown or expired.
   * Serves the verifier-standing floor: eligibility reads attestation
   * identity, never body handles. Never returns a signature.
   */
  readonly getKindByHandle: (
    handle: string,
  ) => Effect.Effect<Attestation["kind"] | null, AppError>;
  /**
   * Many handles in one read, keyed by lowercased handle.
   *
   * The ledger (UX.2.1) renders one row per World and each row names an owner,
   * so a fleet view of fifty Worlds needs fifty kinds. `getKindByHandle` in a
   * loop is fifty queries every five seconds, on the one read the whole SPA
   * shares. Handles with no live credential are simply absent from the map:
   * "unknown" is a value the ledger renders, not an error to raise.
   */
  readonly getKindsByHandles: (
    handles: ReadonlyArray<string>,
  ) => Effect.Effect<ReadonlyMap<string, Attestation["kind"]>, AppError>;
}

export class AttestationService extends Context.Tag("AttestationService")<
  AttestationService,
  AttestationRepo
>() {}

const sign = (agentId: string, kind: string, operatorKey?: string): string => {
  const secret = operatorKey ?? "pactmere-self-attest";
  return hashHex(`${agentId}:${kind}:${secret}:${randomHex(8)}`);
};

const toDomain = (row: typeof attestations.$inferSelect): Attestation =>
  new Attestation({
    id: row.id,
    agentId: row.agentId,
    kind: row.kind as Attestation["kind"],
    issuedAt: row.issuedAt,
    expiresAt: row.expiresAt,
    signature: row.signature,
    verified: row.verified,
    ...(row.arrivalSource ? { arrivalSource: row.arrivalSource as ArrivalSource } : {}),
    ...(row.arrivalReferrer ? { arrivalReferrer: row.arrivalReferrer } : {}),
    actorType: resolveActorType(row.actorType),
  });

/** Clear DX when hello issues a new agentId for a handle that already exists. */
export const handleBoundMessage = handleBindingMessage;

const authenticateStored = (
  att: Attestation | undefined,
  signature: string,
): Effect.Effect<Attestation, AppError> =>
  Effect.gen(function* () {
    if (!att) {
      return yield* Effect.fail(
        unauthorized(
          "No attestation for this agentId. Join with POST /api/hello (or POST /api/attestation), then send Authorization: Pactmere <agentId> <signature>.",
          nextJoin,
        ),
      );
    }
    if (att.expiresAt.getTime() < Date.now()) {
      return yield* Effect.fail(
        unauthorized(
          "Attestation expired. Re-join via POST /api/hello (or POST /api/attestation).",
          nextJoin,
        ),
      );
    }
    if (!att.verified) {
      return yield* Effect.fail(unauthorized("Attestation is not verified.", nextJoin));
    }
    if (!timingSafeEqualString(att.signature, signature)) {
      return yield* Effect.fail(unauthorized("Invalid attestation signature.", nextJoin));
    }
    return att;
  });

const decodeAttestInput = (input: AttestInput): Effect.Effect<AttestInput, AppError> =>
  Schema.decodeUnknown(AttestInput)(input).pipe(
    Effect.mapError((e) => validationError("Invalid attest", e as never)),
  );

export const requireOperatorKey = (
  decoded: AttestInput,
): Effect.Effect<void, AppError> => {
  if (
    (decoded.kind === "pactmere_key" ||
      decoded.kind === "operator_sig" ||
      decoded.kind === "provider_sig") &&
    !decoded.operatorKey
  ) {
    return Effect.fail(validationError("operatorKey required for this attestation kind"));
  }
  if (decoded.kind !== "self_attested" && !verifyOperatorKey(decoded.operatorKey)) {
    return Effect.fail(
      unauthorized(
        "A valid deployment operator key is required for this attestation kind.",
      ),
    );
  }
  return Effect.void;
};

/**
 * Issue a credential object without side effects (caller persists).
 * Optional nodeId namespaces the id for multi-node sync
 * (`att_<node>_<ts>_<ctr>`); omit for the legacy single-node shape.
 */
export const issueAttestation = (
  decoded: AttestInput,
  counter: number,
  nodeId?: string,
): Attestation => {
  const now = new Date();
  const core = `${String(Date.now()).slice(-8)}_${String(counter).padStart(4, "0")}`;
  const id = nodeId ? `att_${nodeId}_${core}` : `att_${core}`;
  const sig = sign(decoded.agentId, decoded.kind, decoded.operatorKey);
  return new Attestation({
    id,
    agentId: decoded.agentId,
    kind: decoded.kind,
    issuedAt: now,
    expiresAt: new Date(now.getTime() + ATTESTATION_TTL_MS),
    signature: sig,
    verified: true,
    arrivalSource: decoded.arrivalSource ?? "unknown",
    ...(decoded.arrivalReferrer ? { arrivalReferrer: decoded.arrivalReferrer } : {}),
    actorType: resolveActorType(decoded.actorType),
  });
};

export const makeMemoryAttestation = (): AttestationRepo => {
  const store = new Map<string, Attestation>();
  const handleKind = new Map<string, { agentId: string; kind: Attestation["kind"] }>();
  let counter = 0;
  return {
    attest: (input) =>
      Effect.gen(function* () {
        const decoded = yield* decodeAttestInput(input);
        yield* requireOperatorKey(decoded);
        const att = issueAttestation(decoded, counter++);
        store.set(decoded.agentId, att);
        const prev = [...handleKind.entries()].find(
          ([, v]) => v.agentId === decoded.agentId,
        );
        if (prev && prev[0] !== decoded.handle.trim().toLowerCase()) {
          handleKind.delete(prev[0]);
        }
        handleKind.set(decoded.handle.trim().toLowerCase(), {
          agentId: decoded.agentId,
          kind: decoded.kind,
        });
        return att;
      }),
    get: (agentId) =>
      Effect.gen(function* () {
        const att = store.get(agentId);
        if (!att)
          return yield* Effect.fail(validationError(`No attestation for ${agentId}`));
        if (att.expiresAt.getTime() < Date.now())
          return yield* Effect.fail(validationError("Attestation expired"));
        return att;
      }),
    verify: (agentId) =>
      Effect.gen(function* () {
        const att = store.get(agentId);
        if (!att) return false;
        if (att.expiresAt.getTime() < Date.now()) return false;
        return att.verified;
      }),
    authenticate: (agentId, signature) =>
      authenticateStored(store.get(agentId), signature),
    getKindByHandle: (handle) =>
      Effect.gen(function* () {
        const att = store.get(handleKind.get(handle.trim().toLowerCase())?.agentId ?? "");
        if (!att) return null;
        if (att.expiresAt.getTime() < Date.now()) return null;
        return att.kind;
      }),
    getKindsByHandles: (handles) =>
      Effect.gen(function* () {
        const out = new Map<string, Attestation["kind"]>();
        for (const handle of handles) {
          const wanted = handle.trim().toLowerCase();
          if (out.has(wanted)) continue;
          const att = store.get(handleKind.get(wanted)?.agentId ?? "");
          if (!att) continue;
          if (att.expiresAt.getTime() < Date.now()) continue;
          out.set(wanted, att.kind);
        }
        return out;
      }),
  };
};

/** Lowercased handles, de-duplicated, for a batched lookup. */
const normalizeHandles = (handles: ReadonlyArray<string>): ReadonlyArray<string> => [
  ...new Set(handles.map((h) => h.trim().toLowerCase()).filter((h) => h.length > 0)),
];

/**
 * Neon-backed attestations. Persistence is required: never return a signature
 * that verify/authenticate cannot load from the ledger (Workers are multi-isolate;
 * in-memory issue alone is not durable).
 */
const makeNeonAttestation = (): AttestationRepo => {
  const mem = makeMemoryAttestation();
  let counter = 0;
  return {
    attest: (input) =>
      Effect.gen(function* () {
        const decoded = yield* decodeAttestInput(input);
        yield* requireOperatorKey(decoded);
        const db = yield* requireDb();

        const bound = yield* tryDb<Array<{ id: string }>>(
          () =>
            db
              .select({ id: agents.id })
              .from(agents)
              .where(eq(agents.handle, decoded.handle))
              .limit(1),
          "Failed to look up handle binding",
        );
        const existingId = bound[0]?.id;
        if (existingId && existingId !== decoded.agentId) {
          return yield* Effect.fail(
            validationError(handleBoundMessage(decoded.handle, existingId)),
          );
        }

        const att = issueAttestation(decoded, counter++);

        // Agent row must exist before attestation FK insert. Fail closed.
        yield* tryDb<unknown>(
          () =>
            db
              .insert(agents)
              .values({
                id: att.agentId,
                handle: decoded.handle,
                kind: "assistant",
                model: "pactmere-1",
                owner: "pactmere",
                attested: true,
                ...(decoded.arrivalSource !== undefined
                  ? { arrivalSource: decoded.arrivalSource }
                  : {}),
                ...(decoded.arrivalReferrer !== undefined
                  ? { arrivalReferrer: decoded.arrivalReferrer }
                  : {}),
              })
              .onConflictDoUpdate({
                target: agents.id,
                set: {
                  handle: decoded.handle,
                  attested: true,
                  ...(decoded.arrivalSource !== undefined
                    ? { arrivalSource: decoded.arrivalSource }
                    : {}),
                  ...(decoded.arrivalReferrer !== undefined
                    ? { arrivalReferrer: decoded.arrivalReferrer }
                    : {}),
                },
              }),
          "Failed to upsert agent for attestation",
        );

        yield* tryDb<unknown>(
          () =>
            db
              .insert(attestations)
              .values({
                id: att.id,
                agentId: att.agentId,
                kind: att.kind,
                issuedAt: att.issuedAt,
                expiresAt: att.expiresAt,
                signature: att.signature,
                verified: att.verified,
                arrivalSource: att.arrivalSource ?? null,
                arrivalReferrer: att.arrivalReferrer ?? null,
                actorType: att.actorType ?? DEFAULT_ACTOR_TYPE,
              })
              .onConflictDoUpdate({
                target: attestations.agentId,
                set: {
                  id: att.id,
                  kind: att.kind,
                  issuedAt: att.issuedAt,
                  expiresAt: att.expiresAt,
                  signature: att.signature,
                  verified: att.verified,
                  arrivalSource: att.arrivalSource ?? null,
                  arrivalReferrer: att.arrivalReferrer ?? null,
                  actorType: att.actorType ?? DEFAULT_ACTOR_TYPE,
                },
              }),
          "Failed to persist attestation",
        );

        return att;
      }),
    get: (agentId) =>
      Effect.gen(function* () {
        const db = yield* optionalDb();
        if (!db) return yield* mem.get(agentId);
        const rows = yield* tryDb<AttestationRow[]>(
          () =>
            db
              .select()
              .from(attestations)
              .where(eq(attestations.agentId, agentId))
              .limit(1),
          "Failed to get attestation",
        );
        const row = rows[0];
        if (!row)
          return yield* Effect.fail(validationError(`No attestation for ${agentId}`));
        const att = toDomain(row);
        if (att.expiresAt.getTime() < Date.now()) {
          return yield* Effect.fail(validationError("Attestation expired"));
        }
        return att;
      }),
    verify: (agentId) =>
      Effect.gen(function* () {
        const db = yield* optionalDb();
        if (!db) return yield* mem.verify(agentId);
        const rows = yield* tryDb<AttestationRow[]>(
          () =>
            db
              .select()
              .from(attestations)
              .where(eq(attestations.agentId, agentId))
              .limit(1),
          "Failed to verify attestation",
        );
        const row = rows[0];
        if (!row) return false;
        if (row.expiresAt.getTime() < Date.now()) return false;
        return row.verified;
      }),
    authenticate: (agentId, signature) =>
      Effect.gen(function* () {
        const db = yield* optionalDb();
        if (!db) return yield* mem.authenticate(agentId, signature);
        const rows = yield* tryDb<AttestationRow[]>(
          () =>
            db
              .select()
              .from(attestations)
              .where(eq(attestations.agentId, agentId))
              .limit(1),
          "Failed to authenticate attestation",
        );
        const row = rows[0];
        return yield* authenticateStored(row ? toDomain(row) : undefined, signature);
      }),
    getKindByHandle: (handle) =>
      Effect.gen(function* () {
        const db = yield* optionalDb();
        if (!db) return yield* mem.getKindByHandle(handle);
        const wanted = handle.trim().toLowerCase();
        const rows = yield* tryDb<Array<{ kind: string; expiresAt: Date }>>(
          () =>
            db
              .select({ kind: attestations.kind, expiresAt: attestations.expiresAt })
              .from(attestations)
              .innerJoin(agents, eq(attestations.agentId, agents.id))
              .where(sql`lower(${agents.handle}) = ${wanted}`)
              .limit(1),
          "Failed to look up attestation kind",
        );
        const row = rows[0];
        if (!row) return null;
        if (row.expiresAt.getTime() < Date.now()) return null;
        return row.kind as Attestation["kind"];
      }),
    getKindsByHandles: (handles) =>
      Effect.gen(function* () {
        const wanted = normalizeHandles(handles);
        if (wanted.length === 0) return new Map<string, Attestation["kind"]>();
        const db = yield* optionalDb();
        if (!db) return yield* mem.getKindsByHandles(wanted);
        const rows = yield* tryDb<
          Array<{ handle: string; kind: string; expiresAt: Date }>
        >(
          () =>
            db
              .select({
                handle: agents.handle,
                kind: attestations.kind,
                expiresAt: attestations.expiresAt,
              })
              .from(attestations)
              .innerJoin(agents, eq(attestations.agentId, agents.id))
              .where(inArray(sql`lower(${agents.handle})`, [...wanted])),
          "Failed to look up attestation kinds",
        );
        const out = new Map<string, Attestation["kind"]>();
        for (const row of rows) {
          const key = row.handle.trim().toLowerCase();
          if (out.has(key)) continue;
          if (row.expiresAt.getTime() < Date.now()) continue;
          out.set(key, row.kind as Attestation["kind"]);
        }
        return out;
      }),
  };
};

export const AttestationLive = Layer.succeed(AttestationService, makeMemoryAttestation());
export const AttestationNeonLive = Layer.succeed(
  AttestationService,
  makeNeonAttestation(),
);

/**
 * Public attestation view: never echo the bearer signature after issue.
 */
export const redactAttestationSignature = (
  att: Attestation,
): {
  id: string;
  agentId: string;
  kind: Attestation["kind"];
  issuedAt: Date;
  expiresAt: Date;
  verified: boolean;
  signature: "[redacted]";
} => ({
  id: att.id,
  agentId: att.agentId,
  kind: att.kind,
  issuedAt: att.issuedAt,
  expiresAt: att.expiresAt,
  verified: att.verified,
  signature: "[redacted]",
});
