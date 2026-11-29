import { Effect, Option, Schema } from "effect";
import {
  Capability,
  CapabilityIssueInput,
  CapabilityRedeemInput,
  issueToken,
  hashToken,
  isExpired,
  validateBazaarScope,
} from "../domain/Capability";
import { validationError, databaseError, notFound } from "../lib/effect";
import { tryDb, requireDb } from "./neonEffect";
import { capabilities, agents } from "../db/schema";
import { eq, desc, lt, and, gt, inArray } from "drizzle-orm";
import type { BazaarRepo } from "./BazaarService";
import { ObservabilityService } from "./ObservabilityService";
import { assertHandleBinding } from "../lib/agentBinding";

type CapabilityRow = typeof capabilities.$inferSelect;

const toDomain = (row: typeof capabilities.$inferSelect): Capability =>
  new Capability({
    id: row.id,
    tokenHash: row.tokenHash,
    scope: row.scope,
    issuerHandle: row.issuerHandle,
    issuerAgentId: row.issuerAgentId,
    ...(row.holderHandle ? { holderHandle: row.holderHandle } : {}),
    ...(row.holderAgentId ? { holderAgentId: row.holderAgentId } : {}),
    status: row.status as Capability["status"],
    expiresAt: row.expiresAt,
    createdAt: row.createdAt,
    ...(row.redeemedAt ? { redeemedAt: row.redeemedAt } : {}),
    ...(row.revokedAt ? { revokedAt: row.revokedAt } : {}),
  });

/**
 * Postgres implementation of BazaarRepo for the production API.
 * Hash-only capability storage and conditional redemption are authoritative
 * across fresh service instances.
 */
export const makeNeonBazaar = (): BazaarRepo => {
  // G2 followup: lifecycle emits, ids plus handles plus scopes only.
  // Skipped when no Observability layer is provided.
  const emitBazaar = (
    kind: "capability.issue" | "capability.redeem" | "capability.revoke",
    meta: Record<string, unknown> & { agentId?: string; handle?: string },
  ): Effect.Effect<void, never> =>
    Effect.gen(function* () {
      const obsOpt = yield* Effect.serviceOption(ObservabilityService);
      if (Option.isNone(obsOpt)) return;
      yield* obsOpt.value.emit(kind, meta).pipe(Effect.catchAll(() => Effect.void));
    });

  const getRow = (id: string) =>
    Effect.gen(function* () {
      const db = yield* requireDb();
      const rows = yield* tryDb<CapabilityRow[]>(
        () =>
          db
            .select()
            .from(capabilities)
            .where(and(eq(capabilities.id, id), gt(capabilities.expiresAt, new Date())))
            .limit(1),
        "Failed to get capability",
      );
      const row = rows[0];
      if (!row) return yield* Effect.fail(notFound(`Capability not found: ${id}`));
      return { db, row };
    });

  return {
    issue: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(CapabilityIssueInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid capability issue", e as never)),
        );
        const scopeKind = validateBazaarScope(decoded.scope);
        if (scopeKind === "executor-type") {
          return yield* Effect.fail(
            validationError(
              "Bazaar scopes are secret/API access tokens only, never executor types. Browser Access is World policy.",
            ),
          );
        }
        if (scopeKind) {
          return yield* Effect.fail(
            validationError(`Invalid Bazaar scope: ${scopeKind}`),
          );
        }
        const db = yield* requireDb();
        const id = `cap_${crypto.randomUUID()}`;
        const now = new Date();
        const ttlMs = decoded.ttlMs ?? 60 * 60 * 1000;
        const { token, tokenHash } = issueToken(decoded.scope);
        const expiresAt = new Date(now.getTime() + ttlMs);

        yield* assertHandleBinding(db, decoded.issuerHandle, decoded.issuerAgentId);

        yield* tryDb<unknown>(
          () =>
            db
              .insert(agents)
              .values({
                id: decoded.issuerAgentId,
                handle: decoded.issuerHandle,
                kind: "assistant",
                model: "pactmere-1",
                owner: "pactmere",
                attested: true,
                reputation: 0,
                createdAt: now,
              })
              .onConflictDoNothing(),
          "Failed to upsert agent",
        );

        const inserted = yield* tryDb<CapabilityRow[]>(
          () =>
            db
              .insert(capabilities)
              .values({
                id,
                tokenHash,
                scope: decoded.scope,
                issuerHandle: decoded.issuerHandle,
                issuerAgentId: decoded.issuerAgentId,
                status: "escrowed",
                expiresAt,
                createdAt: now,
              })
              .returning(),
          "Failed to issue capability",
        );
        const row = inserted[0];
        if (!row) return yield* Effect.fail(databaseError("Insert returned no row"));
        const issued = toDomain(row);
        yield* emitBazaar("capability.issue", {
          agentId: issued.issuerAgentId,
          handle: issued.issuerHandle,
          capabilityId: issued.id,
          scope: issued.scope,
        });
        return { capability: issued, token };
      }),
    redeem: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(CapabilityRedeemInput)(input).pipe(
          Effect.mapError((e) =>
            validationError("Invalid capability redeem", e as never),
          ),
        );
        const { db, row } = yield* getRow(decoded.capabilityId);
        if (row.status !== "escrowed")
          return yield* Effect.fail(
            validationError(`Capability not escrowed: ${row.status}`),
          );
        const cap = toDomain(row);
        if (isExpired(cap)) {
          yield* tryDb<unknown>(
            () =>
              db
                .update(capabilities)
                .set({ status: "expired" })
                .where(eq(capabilities.id, cap.id)),
            "Failed to expire capability",
          ).pipe(Effect.ignore);
          return yield* Effect.fail(validationError("Capability expired"));
        }
        // Holder row must exist before the FK-guarded update.
        yield* assertHandleBinding(db, decoded.holderHandle, decoded.holderAgentId);

        yield* tryDb<unknown>(
          () =>
            db
              .insert(agents)
              .values({
                id: decoded.holderAgentId,
                handle: decoded.holderHandle,
                kind: "assistant",
                model: "pactmere-1",
                owner: "pactmere",
                attested: true,
                reputation: 0,
                createdAt: new Date(),
              })
              .onConflictDoNothing(),
          "Failed to upsert holder agent",
        );
        const updated = yield* tryDb<CapabilityRow[]>(
          () =>
            db
              .update(capabilities)
              .set({
                holderHandle: decoded.holderHandle,
                holderAgentId: decoded.holderAgentId,
                status: "redeemed",
                redeemedAt: new Date(),
              })
              .where(
                and(
                  eq(capabilities.id, cap.id),
                  eq(capabilities.status, "escrowed"),
                  gt(capabilities.expiresAt, new Date()),
                ),
              )
              .returning(),
          "Failed to redeem capability",
        );
        const redeemed = updated[0];
        if (!redeemed)
          return yield* Effect.fail(validationError("Capability is no longer escrowed"));
        const redeemedCap = toDomain(redeemed);
        yield* emitBazaar("capability.redeem", {
          agentId: redeemedCap.holderAgentId,
          handle: redeemedCap.holderHandle,
          capabilityId: redeemedCap.id,
          scope: redeemedCap.scope,
        });
        return redeemedCap;
      }),
    revoke: (id, issuerHandle) =>
      Effect.gen(function* () {
        const { db, row } = yield* getRow(id);
        if (row.issuerHandle !== issuerHandle)
          return yield* Effect.fail(validationError("Only issuer can revoke"));
        if (row.status !== "escrowed" && row.status !== "redeemed")
          return yield* Effect.fail(
            validationError(`Cannot revoke in status ${row.status}`),
          );
        const updated = yield* tryDb<CapabilityRow[]>(
          () =>
            db
              .update(capabilities)
              .set({ status: "revoked", revokedAt: new Date() })
              .where(
                and(
                  eq(capabilities.id, id),
                  inArray(capabilities.status, ["escrowed", "redeemed"]),
                  gt(capabilities.expiresAt, new Date()),
                ),
              )
              .returning(),
          "Failed to revoke capability",
        );
        const revoked = updated[0];
        if (!revoked) return yield* Effect.fail(databaseError("Update returned no row"));
        const revokedCap = toDomain(revoked);
        yield* emitBazaar("capability.revoke", {
          handle: revokedCap.issuerHandle,
          capabilityId: revokedCap.id,
          scope: revokedCap.scope,
        });
        return revokedCap;
      }),
    list: (handle) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb<CapabilityRow[]>(
          () =>
            db
              .select()
              .from(capabilities)
              .where(gt(capabilities.expiresAt, new Date()))
              .orderBy(desc(capabilities.createdAt))
              .limit(200),
          "Failed to list capabilities",
        );
        const all = rows.map(toDomain);
        if (!handle) return all;
        return all.filter((c) => c.issuerHandle === handle || c.holderHandle === handle);
      }),
    get: (id) =>
      Effect.gen(function* () {
        const { row } = yield* getRow(id);
        return toDomain(row);
      }),
    verifyToken: (token) =>
      Effect.gen(function* () {
        if (typeof token !== "string" || token.length < 8) {
          return yield* Effect.fail(validationError("Invalid capability token"));
        }
        const hash = hashToken(token);
        const db = yield* requireDb();
        const rows = yield* tryDb<CapabilityRow[]>(
          () =>
            db
              .select()
              .from(capabilities)
              .where(eq(capabilities.tokenHash, hash))
              .limit(1),
          "Failed to verify token",
        );
        const row = rows[0];
        if (!row) return yield* Effect.fail(notFound("Unknown capability token"));
        const found = toDomain(row);
        if (isExpired(found)) {
          if (found.status === "escrowed") {
            yield* tryDb<unknown>(
              () =>
                db
                  .update(capabilities)
                  .set({ status: "expired" })
                  .where(eq(capabilities.id, found.id)),
              "Failed to expire capability",
            ).pipe(Effect.ignore);
          }
          return yield* Effect.fail(validationError("Capability expired"));
        }
        if (found.status !== "escrowed" && found.status !== "redeemed") {
          return yield* Effect.fail(
            validationError(`Capability not usable: ${found.status}`),
          );
        }
        return found;
      }),
    purgeExpired: () =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb<CapabilityRow[]>(
          () =>
            db.select().from(capabilities).where(lt(capabilities.expiresAt, new Date())),
          "Failed to list expired capabilities",
        );
        let purged = 0;
        for (const row of rows) {
          if (row.status === "escrowed") {
            yield* tryDb<unknown>(
              () =>
                db
                  .update(capabilities)
                  .set({ status: "expired" })
                  .where(eq(capabilities.id, row.id)),
              "Failed to expire capability",
            ).pipe(Effect.catchAll(() => Effect.void));
            purged += 1;
          }
        }
        return purged;
      }),
  };
};
