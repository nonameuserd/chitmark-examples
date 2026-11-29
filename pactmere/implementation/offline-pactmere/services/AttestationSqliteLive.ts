import { requireOperatorKey } from "../../src/services/AttestationService";
import { Effect, Layer, Schema } from "effect";
import {
  Attestation,
  AttestInput,
  type ArrivalSource,
  resolveActorType,
} from "../../src/domain/Attestation";
import { DEFAULT_ACTOR_TYPE } from "../../src/domain/Actor";
import { timingSafeEqualString } from "../../src/lib/agentAuth";
import { validationError, unauthorized } from "../../src/lib/effect";
import type { AppError } from "../../src/lib/effect";
import { trySqlite, requireSqliteDb } from "../db/store";
import { nodeSegment } from "../db/ids";
import { attestations, agents } from "../db/schema-sqlite";
import { eq, inArray, sql } from "drizzle-orm";
import { AttestationService } from "../../src/services/AttestationService";
import type { AttestationRepo } from "../../src/services/AttestationService";
import {
  handleBoundMessage,
  issueAttestation,
} from "../../src/services/AttestationService";

type AttestationRow = typeof attestations.$inferSelect;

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

const authenticateStored = (
  att: Attestation | undefined,
  signature: string,
): Effect.Effect<Attestation, AppError> =>
  Effect.gen(function* () {
    if (!att) {
      return yield* Effect.fail(
        unauthorized(
          "No attestation for this agentId. Join with POST /api/hello (or POST /api/attestation), then send Authorization: Pactmere <agentId> <signature>.",
        ),
      );
    }
    if (att.expiresAt.getTime() < Date.now()) {
      return yield* Effect.fail(
        unauthorized(
          "Attestation expired. Re-join via POST /api/hello (or POST /api/attestation).",
        ),
      );
    }
    if (!att.verified) {
      return yield* Effect.fail(unauthorized("Attestation is not verified."));
    }
    if (!timingSafeEqualString(att.signature, signature)) {
      return yield* Effect.fail(unauthorized("Invalid attestation signature."));
    }
    return att;
  });

/**
 * SQLite implementation of AttestationRepo for offline Pactmere.
 * Same rules as memory/Neon: operator key for privileged kinds, handle
 * binding, fail-closed authenticate. Swap with one Layer change.
 */
const makeSqliteAttestation = (): AttestationRepo => {
  let counter = 0;
  return {
    attest: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(AttestInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid attest", e as never)),
        );
        yield* requireOperatorKey(decoded);
        const db = yield* requireSqliteDb();

        const bound = yield* trySqlite<Array<{ id: string }>>(
          () =>
            db
              .select({ id: agents.id })
              .from(agents)
              .where(eq(agents.handle, decoded.handle))
              .limit(1)
              .all(),
          "Failed to look up handle binding",
        );
        const existingId = bound[0]?.id;
        if (existingId && existingId !== decoded.agentId) {
          return yield* Effect.fail(
            validationError(handleBoundMessage(decoded.handle, existingId)),
          );
        }

        const att = issueAttestation(decoded, counter++, nodeSegment());

        yield* trySqlite<unknown>(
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
                reputation: 0,
                createdAt: att.issuedAt,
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
              })
              .run(),
          "Failed to upsert agent for attestation",
        );

        yield* trySqlite<unknown>(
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
              })
              .run(),
          "Failed to persist attestation",
        );

        return att;
      }),
    get: (agentId) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<AttestationRow[]>(
          () =>
            db
              .select()
              .from(attestations)
              .where(eq(attestations.agentId, agentId))
              .limit(1)
              .all(),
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
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<AttestationRow[]>(
          () =>
            db
              .select()
              .from(attestations)
              .where(eq(attestations.agentId, agentId))
              .limit(1)
              .all(),
          "Failed to verify attestation",
        );
        const row = rows[0];
        if (!row) return false;
        if (row.expiresAt.getTime() < Date.now()) return false;
        return row.verified;
      }),
    authenticate: (agentId, signature) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<AttestationRow[]>(
          () =>
            db
              .select()
              .from(attestations)
              .where(eq(attestations.agentId, agentId))
              .limit(1)
              .all(),
          "Failed to authenticate attestation",
        );
        const row = rows[0];
        return yield* authenticateStored(row ? toDomain(row) : undefined, signature);
      }),
    getKindByHandle: (handle) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const wanted = handle.trim().toLowerCase();
        const rows = yield* trySqlite<Array<{ kind: string; expiresAt: Date }>>(
          () =>
            db
              .select({ kind: attestations.kind, expiresAt: attestations.expiresAt })
              .from(attestations)
              .innerJoin(agents, eq(attestations.agentId, agents.id))
              .where(sql`lower(${agents.handle}) = ${wanted}`)
              .limit(1)
              .all(),
          "Failed to look up attestation kind",
        );
        const row = rows[0];
        if (!row) return null;
        if (row.expiresAt.getTime() < Date.now()) return null;
        return row.kind as Attestation["kind"];
      }),
    // UX.2.1: the ledger resolves every owner in one read. A loop of
    // `getKindByHandle` would be one query per World per poll, and the offline
    // node is a single file the SPA polls every five seconds.
    getKindsByHandles: (handles) =>
      Effect.gen(function* () {
        const wanted = [
          ...new Set(
            handles.map((h) => h.trim().toLowerCase()).filter((h) => h.length > 0),
          ),
        ];
        if (wanted.length === 0) return new Map<string, Attestation["kind"]>();
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<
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
              .where(inArray(sql`lower(${agents.handle})`, [...wanted]))
              .all(),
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

export const AttestationSqliteLive = Layer.succeed(
  AttestationService,
  makeSqliteAttestation(),
);
