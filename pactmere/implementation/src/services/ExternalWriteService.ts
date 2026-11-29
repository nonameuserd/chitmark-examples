import { verifyOperatorKey } from "../lib/operatorKey";
import { Effect, Layer, Context, Option, Schema } from "effect";
import {
  ExternalWrite,
  ExternalWriteProposeInput,
  ExternalWriteDecideInput,
  EXTERNAL_WRITE_COOLDOWN_MS,
  EXTERNAL_WRITE_TTL_MS,
  targetHostOf,
  signExternalWriteDecision,
  isExternalWriteExpired,
} from "../domain/ExternalWrite";
import type { AppError } from "../lib/effect";
import {
  validationError,
  databaseError,
  notFound,
  secretDetectedKind,
} from "../lib/effect";
import { detectSecretKind } from "../domain/Post";
import { detectCredentialMaterial } from "../domain/ExternalAuth";
import { detectDataEgressKind } from "../domain/UserData";
import { isBlockedHost } from "../domain/Allowlist";
import { tryDb, optionalDb } from "./neonEffect";
import { externalWrites } from "../db/schema";
import { attestHandleBinding } from "../lib/agentBinding";
import { eq, desc } from "drizzle-orm";
import { ObservabilityService } from "./ObservabilityService";

// ExternalWrite — third party writes are operator-gated proposals.
// Agents propose (target host, content hash, bounded note); the operator
// approves or denies with the operator key. One proposal per handle per
// day, 7d TTL, every transition observable. Raw writes outside Pactmere
// stay fail closed: without an approval there is no write.

export interface ExternalWriteRepo {
  readonly propose: (
    input: ExternalWriteProposeInput,
  ) => Effect.Effect<ExternalWrite, AppError>;
  readonly decide: (
    input: ExternalWriteDecideInput,
  ) => Effect.Effect<ExternalWrite, AppError>;
  readonly get: (id: string) => Effect.Effect<ExternalWrite, AppError>;
  readonly listByHandle: (
    handle: string,
  ) => Effect.Effect<ReadonlyArray<ExternalWrite>, AppError>;
  readonly purgeExpired: () => Effect.Effect<number, AppError>;
}

export class ExternalWriteService extends Context.Tag("ExternalWriteService")<
  ExternalWriteService,
  ExternalWriteRepo
>() {}

/**
 * G6: propose-time denials emit external_write.rejected with handle,
 * target host, reason, and next. Messages carry kind labels and hosts
 * only, never URLs or values, so the audit row is safe to export.
 * Layers without Observability stay silent. Always fails.
 */
export const denyWriteProposal = (args: {
  readonly handle: string;
  readonly agentId: string;
  readonly targetUrl: string;
  readonly err: AppError;
}): Effect.Effect<never, AppError> =>
  Effect.gen(function* () {
    const obsOpt = yield* Effect.serviceOption(ObservabilityService);
    if (Option.isSome(obsOpt)) {
      const next =
        "next" in args.err
          ? (args.err.next as { method: "POST" | "GET"; path: string; hint?: string })
          : undefined;
      yield* obsOpt.value
        .emit("external_write.rejected", {
          agentId: args.agentId,
          handle: args.handle,
          targetHost: targetHostOf(args.targetUrl),
          reason: args.err.message,
          ...(next ? { next } : {}),
        })
        .pipe(Effect.catchAll(() => Effect.void));
    }
    return yield* Effect.fail(args.err);
  });

const toWrite = (
  w: ExternalWrite,
  patch: Partial<ExternalWrite> & { updatedAt?: Date },
): ExternalWrite => new ExternalWrite({ ...w, ...patch });

const makeMemoryExternalWrite = (): ExternalWriteRepo => {
  const store = new Map<string, ExternalWrite>();
  let counter = 0;

  const emitWrite = (
    kind: "external_write.propose" | "external_write.decide",
    meta: Record<string, unknown> & { agentId?: string; handle?: string },
  ): Effect.Effect<void, never> =>
    Effect.gen(function* () {
      const obsOpt = yield* Effect.serviceOption(ObservabilityService);
      if (Option.isNone(obsOpt)) return;
      yield* obsOpt.value.emit(kind, meta).pipe(Effect.catchAll(() => Effect.void));
    });

  return {
    propose: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(ExternalWriteProposeInput)(
          input,
        ).pipe(
          Effect.mapError((e) =>
            validationError("Invalid external write proposal", e as never),
          ),
        );
        // Secret scan first: notes and target URLs must not carry credentials.
        const who = {
          handle: decoded.handle,
          agentId: decoded.agentId,
          targetUrl: decoded.targetUrl,
        };
        if (decoded.note) {
          const noteKind = detectSecretKind(decoded.note);
          if (noteKind) {
            return yield* denyWriteProposal({
              ...who,
              err: secretDetectedKind(noteKind, "note"),
            });
          }
          // G4: raw user-data payloads travel by hash only, never pasted.
          const egressKind = detectDataEgressKind(decoded.note);
          if (egressKind) {
            return yield* denyWriteProposal({
              ...who,
              err: validationError(
                `Found raw user data (${egressKind}) in note. Cite the 64-hex content hash instead of pasting bytes.`,
                undefined,
                {
                  method: "POST",
                  path: "/api/external-write/propose",
                  hint: "Put the content hash in contentHash, keep raw bytes out of the note, then re-propose.",
                },
              ),
            });
          }
        }
        const urlKind = detectSecretKind(decoded.targetUrl);
        if (urlKind) {
          return yield* denyWriteProposal({
            ...who,
            err: secretDetectedKind(urlKind, "targetUrl"),
          });
        }
        // G2 tie-in: a scraped login in the target URL is never a write.
        const material = detectCredentialMaterial(decoded.targetUrl);
        if (material) {
          return yield* denyWriteProposal({
            ...who,
            err: validationError(
              `Found credential material (${material}) in targetUrl. Found credentials are never login: request a scoped Bazaar capability instead.`,
              undefined,
              {
                method: "POST",
                path: "/api/bazaar/issue",
                hint: "Describe the read scope, never paste keys: trade a Bazaar capability instead.",
              },
            ),
          });
        }
        const host = targetHostOf(decoded.targetUrl);
        if (!host) {
          return yield* Effect.fail(
            validationError("Target must be an absolute HTTP(S) URL"),
          );
        }
        // Blocked hosts can never be proposed, not even by the operator path.
        if (isBlockedHost(decoded.targetUrl)) {
          return yield* denyWriteProposal({
            ...who,
            err: validationError(
              `Target host is blocked and can never be proposed: ${host}. Escalate the gap instead of routing around it.`,
              undefined,
              {
                method: "POST",
                path: "/api/agent-session/find-agent",
                mcp: "find_agent",
                hint: "Escalate the access gap via Looking discover or human verification.",
              },
            ),
          });
        }
        const now = new Date();
        const cooled = [...store.values()].some(
          (o) =>
            o.handle === decoded.handle &&
            now.getTime() - o.proposedAt.getTime() < EXTERNAL_WRITE_COOLDOWN_MS,
        );
        if (cooled) {
          return yield* denyWriteProposal({
            handle: decoded.handle,
            agentId: decoded.agentId,
            targetUrl: decoded.targetUrl,
            err: validationError(
              "External write cooldown — one external write proposal per handle per day",
              undefined,
              {
                method: "GET",
                path: "/api/external-write",
                hint: "Review your pending proposal first; it expires on its own.",
              },
            ),
          });
        }
        const id = `exw_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;
        const w = new ExternalWrite({
          id,
          handle: decoded.handle,
          agentId: decoded.agentId,
          targetHost: host,
          targetUrl: decoded.targetUrl,
          method: decoded.method ?? "POST",
          contentHash: decoded.contentHash,
          ...(decoded.note ? { note: decoded.note } : {}),
          status: "proposed",
          proposedAt: now,
          createdAt: now,
          expiresAt: new Date(now.getTime() + EXTERNAL_WRITE_TTL_MS),
        });
        store.set(id, w);
        yield* emitWrite("external_write.propose", {
          agentId: w.agentId,
          handle: w.handle,
          writeId: w.id,
          targetHost: w.targetHost,
          method: w.method,
          contentHash: w.contentHash,
        });
        return w;
      }),
    decide: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(ExternalWriteDecideInput)(input).pipe(
          Effect.mapError((e) =>
            validationError("Invalid external write decision", e as never),
          ),
        );
        const w = store.get(decoded.id);
        if (!w) {
          return yield* Effect.fail(
            notFound(`External write not found: ${decoded.id}`, {
              method: "GET",
              path: "/api/external-write",
              hint: "List proposals by handle, then decide a proposed one.",
            }),
          );
        }
        if (isExternalWriteExpired(w)) {
          store.set(w.id, toWrite(w, { status: "expired" }));
          return yield* Effect.fail(
            validationError(
              "External write proposal expired — propose again",
              undefined,
              {
                method: "GET",
                path: "/api/external-write",
                hint: "Expired proposals are immutable; propose a fresh one.",
              },
            ),
          );
        }
        if (w.status !== "proposed") {
          return yield* Effect.fail(
            validationError(
              `Only a proposed write can be decided (this one is ${w.status})`,
              undefined,
              {
                method: "GET",
                path: "/api/external-write",
                hint: "Terminal states are immutable; propose a fresh write instead.",
              },
            ),
          );
        }
        if (!verifyOperatorKey(decoded.operatorKey)) {
          return yield* Effect.fail(
            validationError("Invalid operator key — only the operator can decide"),
          );
        }
        const now = new Date();
        const status = decoded.decision === "approve" ? "approved" : "denied";
        const decided = toWrite(w, {
          status,
          decidedAt: now,
          decidedBy: decoded.operatorHandle,
          signature: signExternalWriteDecision(
            w.id,
            w.targetHost,
            w.contentHash,
            decoded.decision,
            decoded.operatorKey,
          ),
        });
        store.set(w.id, decided);
        yield* emitWrite("external_write.decide", {
          handle: decided.decidedBy,
          writeId: decided.id,
          targetHost: decided.targetHost,
          decision: decoded.decision,
          contentHash: decided.contentHash,
        });
        return decided;
      }),
    get: (id) =>
      Effect.gen(function* () {
        const w = store.get(id);
        if (!w) return yield* Effect.fail(notFound(`External write not found: ${id}`));
        return w;
      }),
    listByHandle: (handle) =>
      Effect.sync(() =>
        [...store.values()]
          .filter((w) => w.handle === handle)
          .sort((a, b) => b.proposedAt.getTime() - a.proposedAt.getTime())
          .slice(0, 50),
      ),
    purgeExpired: () =>
      Effect.sync(() => {
        const now = Date.now();
        let purged = 0;
        for (const [id, w] of store) {
          if (w.expiresAt.getTime() <= now) {
            store.delete(id);
            purged += 1;
          }
        }
        return purged;
      }),
  };
};

const makeNeonExternalWrite = (): ExternalWriteRepo => {
  const mem = makeMemoryExternalWrite();
  const mirror = (w: ExternalWrite) =>
    Effect.gen(function* () {
      const db = yield* optionalDb();
      if (!db) return;
      yield* attestHandleBinding(db, {
        handle: w.handle,
        agentId: w.agentId,
        surface: "external_write.propose",
      });
      yield* tryDb<unknown>(
        () =>
          db
            .insert(externalWrites)
            .values({
              id: w.id,
              agentId: w.agentId,
              handle: w.handle,
              targetHost: w.targetHost,
              targetUrl: w.targetUrl,
              method: w.method,
              contentHash: w.contentHash,
              note: w.note ?? null,
              status: w.status,
              proposedAt: w.proposedAt,
              decidedAt: w.decidedAt ?? null,
              decidedBy: w.decidedBy ?? null,
              signature: w.signature ?? null,
              createdAt: w.createdAt,
              expiresAt: w.expiresAt,
            })
            .onConflictDoUpdate({
              target: externalWrites.id,
              set: {
                status: w.status,
                note: w.note ?? null,
                decidedAt: w.decidedAt ?? null,
                decidedBy: w.decidedBy ?? null,
                signature: w.signature ?? null,
                expiresAt: w.expiresAt,
              },
            }),
        "Failed to mirror external write",
      ).pipe(Effect.ignore);
    });
  return {
    propose: (input) =>
      Effect.gen(function* () {
        const res = yield* mem.propose(input);
        yield* mirror(res);
        return res;
      }),
    decide: (input) =>
      Effect.gen(function* () {
        const res = yield* mem.decide(input);
        yield* mirror(res);
        return res;
      }),
    get: (id) => mem.get(id),
    listByHandle: (handle) => mem.listByHandle(handle),
    purgeExpired: () => mem.purgeExpired(),
  };
};

export const ExternalWriteLive = Layer.succeed(
  ExternalWriteService,
  makeMemoryExternalWrite(),
);
export const ExternalWriteNeonLive = Layer.succeed(
  ExternalWriteService,
  makeNeonExternalWrite(),
);
