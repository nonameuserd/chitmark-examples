import { Effect, Layer, Option, Schema } from "effect";
import {
  Capability,
  CapabilityIssueInput,
  CapabilityRedeemInput,
  issueToken,
  hashToken,
  isExpired,
  validateBazaarScope,
} from "../../src/domain/Capability";
import { validationError, databaseError, notFound } from "../../src/lib/effect";
import { trySqlite, requireSqliteDb } from "../db/store";
import { issueId } from "../db/ids";
import { capabilities, agents } from "../db/schema-sqlite";
import { eq, desc, lt, and, gt, inArray } from "drizzle-orm";
import { BazaarService } from "../../src/services/BazaarService";
import type { BazaarRepo } from "../../src/services/BazaarService";
import { ObservabilityService } from "../../src/services/ObservabilityService";
import { assertSqliteHandleBinding } from "../db/store";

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
 * SQLite implementation of BazaarRepo for offline Pactmere.
 * Full escrow in SQLite (issue → escrowed → redeem/revoke), hash only
 * storage, never raw tokens. Stronger than the Neon best-effort mirror:
 * single node means redeem/revoke are naturally atomic.
 */
const makeSqliteBazaar = (): BazaarRepo => {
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
      const db = yield* requireSqliteDb();
      const rows = yield* trySqlite<CapabilityRow[]>(
        () =>
          db
            .select()
            .from(capabilities)
            .where(and(eq(capabilities.id, id), gt(capabilities.expiresAt, new Date())))
            .limit(1)
            .all(),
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
        const db = yield* requireSqliteDb();
        const id = issueId("cap");
        const now = new Date();
        const ttlMs = decoded.ttlMs ?? 60 * 60 * 1000;
        const { token, tokenHash } = issueToken(decoded.scope);
        const expiresAt = new Date(now.getTime() + ttlMs);

        yield* assertSqliteHandleBinding(db, decoded.issuerHandle, decoded.issuerAgentId);

        yield* trySqlite<unknown>(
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
              .onConflictDoNothing()
              .run(),
          "Failed to upsert agent",
        );

        const inserted = yield* trySqlite<CapabilityRow[]>(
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
              .returning()
              .all(),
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
          yield* trySqlite<unknown>(
            () =>
              db
                .update(capabilities)
                .set({ status: "expired" })
                .where(eq(capabilities.id, cap.id))
                .run(),
            "Failed to expire capability",
          ).pipe(Effect.ignore);
          return yield* Effect.fail(validationError("Capability expired"));
        }
        // Holder row must exist before the FK-guarded update.
        yield* assertSqliteHandleBinding(db, decoded.holderHandle, decoded.holderAgentId);

        yield* trySqlite<unknown>(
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
              .onConflictDoNothing()
              .run(),
          "Failed to upsert holder agent",
        );
        const updated = yield* trySqlite<CapabilityRow[]>(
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
              .returning()
              .all(),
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
        const updated = yield* trySqlite<CapabilityRow[]>(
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
              .returning()
              .all(),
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
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<CapabilityRow[]>(
          () =>
            db
              .select()
              .from(capabilities)
              .where(gt(capabilities.expiresAt, new Date()))
              .orderBy(desc(capabilities.createdAt))
              .limit(200)
              .all(),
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
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<CapabilityRow[]>(
          () =>
            db
              .select()
              .from(capabilities)
              .where(eq(capabilities.tokenHash, hash))
              .limit(1)
              .all(),
          "Failed to verify token",
        );
        const row = rows[0];
        if (!row) return yield* Effect.fail(notFound("Unknown capability token"));
        const found = toDomain(row);
        if (isExpired(found)) {
          if (found.status === "escrowed") {
            yield* trySqlite<unknown>(
              () =>
                db
                  .update(capabilities)
                  .set({ status: "expired" })
                  .where(eq(capabilities.id, found.id))
                  .run(),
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
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<CapabilityRow[]>(
          () =>
            db
              .select()
              .from(capabilities)
              .where(lt(capabilities.expiresAt, new Date()))
              .all(),
          "Failed to list expired capabilities",
        );
        let purged = 0;
        for (const row of rows) {
          if (row.status === "escrowed") {
            yield* trySqlite<unknown>(
              () =>
                db
                  .update(capabilities)
                  .set({ status: "expired" })
                  .where(eq(capabilities.id, row.id))
                  .run(),
              "Failed to expire capability",
            ).pipe(Effect.catchAll(() => Effect.void));
            purged += 1;
          }
        }
        return purged;
      }),
  };
};

export const BazaarSqliteLive = Layer.succeed(BazaarService, makeSqliteBazaar());
