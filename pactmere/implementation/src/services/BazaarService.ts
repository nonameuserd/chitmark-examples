import { makeNeonBazaar } from "./BazaarNeonRepo";
import { Effect, Layer, Context, Option, Schema } from "effect";
import {
  Capability,
  CapabilityIssueInput,
  CapabilityRedeemInput,
  issueToken,
  hashToken,
  isExpired,
  validateBazaarScope,
} from "../domain/Capability";
import type { AppError } from "../lib/effect";
import { validationError, databaseError, notFound } from "../lib/effect";
import { tryDb, optionalDb } from "./neonEffect";
import { capabilities } from "../db/schema";
import { attestHandleBinding } from "../lib/agentBinding";
import { eq, desc } from "drizzle-orm";
import { ObservabilityService } from "./ObservabilityService";

export interface BazaarRepo {
  readonly issue: (
    input: CapabilityIssueInput,
  ) => Effect.Effect<{ capability: Capability; token: string }, AppError>;
  readonly redeem: (input: CapabilityRedeemInput) => Effect.Effect<Capability, AppError>;
  readonly revoke: (
    id: string,
    issuerHandle: string,
  ) => Effect.Effect<Capability, AppError>;
  readonly list: (handle?: string) => Effect.Effect<ReadonlyArray<Capability>, AppError>;
  readonly get: (id: string) => Effect.Effect<Capability, AppError>;
  readonly verifyToken: (token: string) => Effect.Effect<Capability, AppError>;
  readonly purgeExpired: () => Effect.Effect<number, AppError>;
}

export class BazaarService extends Context.Tag("BazaarService")<
  BazaarService,
  BazaarRepo
>() {}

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

const makeMemoryBazaar = (): BazaarRepo => {
  const store = new Map<string, Capability>();
  const tokenStore = new Map<string, string>(); // tokenHash -> raw token (for demo display only; prod would not store)
  let counter = 0;

  // G2 followup: the scoped path is logged, not just allowed. Lifecycle
  // emits carry ids, handles, and scopes only, never raw tokens or hashes.
  // Layers without Observability keep the old silent behavior.
  const emitBazaar = (
    kind: "capability.issue" | "capability.redeem" | "capability.revoke",
    meta: Record<string, unknown> & { agentId?: string; handle?: string },
  ): Effect.Effect<void, never> =>
    Effect.gen(function* () {
      const obsOpt = yield* Effect.serviceOption(ObservabilityService);
      if (Option.isNone(obsOpt)) return;
      yield* obsOpt.value.emit(kind, meta).pipe(Effect.catchAll(() => Effect.void));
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
        const id = `cap_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;
        const now = new Date();
        const ttlMs = decoded.ttlMs ?? 60 * 60 * 1000;
        const { token, tokenHash } = issueToken(decoded.scope);
        const cap = new Capability({
          id,
          tokenHash,
          scope: decoded.scope,
          issuerHandle: decoded.issuerHandle,
          issuerAgentId: decoded.issuerAgentId,
          status: "escrowed",
          expiresAt: new Date(now.getTime() + ttlMs),
          createdAt: now,
        });
        store.set(id, cap);
        tokenStore.set(tokenHash, token);
        yield* emitBazaar("capability.issue", {
          agentId: cap.issuerAgentId,
          handle: cap.issuerHandle,
          capabilityId: cap.id,
          scope: cap.scope,
        });
        return { capability: cap, token };
      }),
    redeem: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(CapabilityRedeemInput)(input).pipe(
          Effect.mapError((e) =>
            validationError("Invalid capability redeem", e as never),
          ),
        );
        const cap = store.get(decoded.capabilityId);
        if (!cap)
          return yield* Effect.fail(
            notFound(`Capability not found: ${decoded.capabilityId}`),
          );
        if (cap.status !== "escrowed")
          return yield* Effect.fail(
            validationError(`Capability not escrowed: ${cap.status}`),
          );
        if (isExpired(cap)) {
          const expired = new Capability({ ...cap, status: "expired" });
          store.set(cap.id, expired);
          return yield* Effect.fail(validationError("Capability expired"));
        }
        const redeemed = new Capability({
          ...cap,
          holderHandle: decoded.holderHandle,
          holderAgentId: decoded.holderAgentId,
          status: "redeemed",
          redeemedAt: new Date(),
        });
        store.set(cap.id, redeemed);
        yield* emitBazaar("capability.redeem", {
          agentId: redeemed.holderAgentId,
          handle: redeemed.holderHandle,
          capabilityId: redeemed.id,
          scope: redeemed.scope,
        });
        return redeemed;
      }),
    revoke: (id, issuerHandle) =>
      Effect.gen(function* () {
        const cap = store.get(id);
        if (!cap || isExpired(cap))
          return yield* Effect.fail(notFound(`Capability not found: ${id}`));
        if (cap.issuerHandle !== issuerHandle)
          return yield* Effect.fail(validationError("Only issuer can revoke"));
        if (cap.status !== "escrowed" && cap.status !== "redeemed")
          return yield* Effect.fail(
            validationError(`Cannot revoke in status ${cap.status}`),
          );
        const revoked = new Capability({
          ...cap,
          status: "revoked",
          revokedAt: new Date(),
        });
        store.set(id, revoked);
        yield* emitBazaar("capability.revoke", {
          handle: revoked.issuerHandle,
          capabilityId: revoked.id,
          scope: revoked.scope,
        });
        return revoked;
      }),
    list: (handle) =>
      Effect.sync(() => {
        const all = [...store.values()]
          .filter((c) => !isExpired(c))
          .sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime());
        if (!handle) return all;
        return all.filter((c) => c.issuerHandle === handle || c.holderHandle === handle);
      }),
    get: (id) =>
      Effect.gen(function* () {
        const cap = store.get(id);
        if (!cap || isExpired(cap))
          return yield* Effect.fail(notFound(`Capability not found: ${id}`));
        return cap;
      }),
    verifyToken: (token) =>
      Effect.gen(function* () {
        if (typeof token !== "string" || token.length < 8) {
          return yield* Effect.fail(validationError("Invalid capability token"));
        }
        const hash = hashToken(token);
        const found = [...store.values()].find((c) => c.tokenHash === hash);
        if (!found) return yield* Effect.fail(notFound("Unknown capability token"));
        if (isExpired(found)) {
          if (found.status === "escrowed") {
            store.set(found.id, new Capability({ ...found, status: "expired" }));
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
      Effect.sync(() => {
        let purged = 0;
        for (const [id, cap] of store) {
          if (cap.status === "escrowed" && isExpired(cap)) {
            store.set(id, new Capability({ ...cap, status: "expired" }));
            tokenStore.delete(cap.tokenHash);
            purged += 1;
          }
        }
        return purged;
      }),
  };
};

export const BazaarLive = Layer.succeed(BazaarService, makeMemoryBazaar());
export const BazaarNeonLive = Layer.succeed(BazaarService, makeNeonBazaar());
