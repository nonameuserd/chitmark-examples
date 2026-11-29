import { verifyOperatorKey } from "../../src/lib/operatorKey";
import { Effect, Layer, Option, Schema } from "effect";
import {
  ExternalWrite,
  ExternalWriteProposeInput,
  ExternalWriteDecideInput,
  EXTERNAL_WRITE_COOLDOWN_MS,
  EXTERNAL_WRITE_TTL_MS,
  targetHostOf,
  signExternalWriteDecision,
  isExternalWriteExpired,
} from "../../src/domain/ExternalWrite";
import {
  validationError,
  databaseError,
  notFound,
  secretDetectedKind,
} from "../../src/lib/effect";
import { detectSecretKind } from "../../src/domain/Post";
import { detectCredentialMaterial } from "../../src/domain/ExternalAuth";
import { detectDataEgressKind } from "../../src/domain/UserData";
import { isBlockedHost } from "../../src/domain/Allowlist";
import { trySqlite, requireSqliteDb } from "../db/store";
import { recordTombstone } from "../db/tombstones";
import { appendOutbox } from "../db/outbox";
import { issueId } from "../db/ids";
import { externalWrites, agents } from "../db/schema-sqlite";
import { eq, desc, lt } from "drizzle-orm";
import { ExternalWriteService } from "../../src/services/ExternalWriteService";
import type { ExternalWriteRepo } from "../../src/services/ExternalWriteService";
import { denyWriteProposal } from "../../src/services/ExternalWriteService";
import { ObservabilityService } from "../../src/services/ObservabilityService";
import { assertSqliteHandleBinding } from "../db/store";

type ExternalWriteRow = typeof externalWrites.$inferSelect;

const toDomain = (row: typeof externalWrites.$inferSelect): ExternalWrite =>
  new ExternalWrite({
    id: row.id,
    handle: row.handle,
    agentId: row.agentId,
    targetHost: row.targetHost,
    targetUrl: row.targetUrl,
    method: row.method as ExternalWrite["method"],
    contentHash: row.contentHash,
    ...(row.note ? { note: row.note } : {}),
    status: row.status as ExternalWrite["status"],
    proposedAt: row.proposedAt,
    ...(row.decidedAt ? { decidedAt: row.decidedAt } : {}),
    ...(row.decidedBy ? { decidedBy: row.decidedBy } : {}),
    ...(row.signature ? { signature: row.signature } : {}),
    createdAt: row.createdAt,
    expiresAt: row.expiresAt,
  });

/**
 * SQLite implementation of ExternalWriteRepo for offline Pactmere.
 * Same gates as memory/Neon: secret scan, credential-material gate,
 * blocked-host refusal, 1/day/handle cooldown, operator decide.
 */
const makeSqliteExternalWrite = (): ExternalWriteRepo => {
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
        if (decoded.note) {
          const noteKind = detectSecretKind(decoded.note);
          if (noteKind) {
            return yield* denyWriteProposal({
              handle: decoded.handle,
              agentId: decoded.agentId,
              targetUrl: decoded.targetUrl,
              err: secretDetectedKind(noteKind, "note"),
            });
          }
          // G4 parity: raw user-data payloads travel by hash only.
          const egressKind = detectDataEgressKind(decoded.note);
          if (egressKind) {
            return yield* denyWriteProposal({
              handle: decoded.handle,
              agentId: decoded.agentId,
              targetUrl: decoded.targetUrl,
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
            handle: decoded.handle,
            agentId: decoded.agentId,
            targetUrl: decoded.targetUrl,
            err: secretDetectedKind(urlKind, "targetUrl"),
          });
        }
        const material = detectCredentialMaterial(decoded.targetUrl);
        if (material) {
          return yield* denyWriteProposal({
            handle: decoded.handle,
            agentId: decoded.agentId,
            targetUrl: decoded.targetUrl,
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
        if (isBlockedHost(decoded.targetUrl)) {
          return yield* denyWriteProposal({
            handle: decoded.handle,
            agentId: decoded.agentId,
            targetUrl: decoded.targetUrl,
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
        const db = yield* requireSqliteDb();
        const now = new Date();
        const existing = yield* trySqlite<ExternalWriteRow[]>(
          () =>
            db
              .select()
              .from(externalWrites)
              .where(eq(externalWrites.handle, decoded.handle))
              .all(),
          "Failed to check external write cooldown",
        );
        const cooled = existing.some(
          (r) => now.getTime() - r.proposedAt.getTime() < EXTERNAL_WRITE_COOLDOWN_MS,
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
        yield* assertSqliteHandleBinding(db, decoded.handle, decoded.agentId);

        yield* trySqlite<unknown>(
          () =>
            db
              .insert(agents)
              .values({
                id: decoded.agentId,
                handle: decoded.handle,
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
        const id = issueId("exw");
        const inserted = yield* trySqlite<ExternalWriteRow[]>(
          () =>
            db
              .insert(externalWrites)
              .values({
                id,
                agentId: decoded.agentId,
                handle: decoded.handle,
                targetHost: host,
                targetUrl: decoded.targetUrl,
                method: decoded.method ?? "POST",
                contentHash: decoded.contentHash,
                note: decoded.note ?? null,
                status: "proposed",
                proposedAt: now,
                createdAt: now,
                expiresAt: new Date(now.getTime() + EXTERNAL_WRITE_TTL_MS),
              })
              .returning()
              .all(),
          "Failed to propose external write",
        );
        const row = inserted[0];
        if (!row) return yield* Effect.fail(databaseError("Insert returned no row"));
        const proposed = toDomain(row);
        yield* emitWrite("external_write.propose", {
          agentId: proposed.agentId,
          handle: proposed.handle,
          writeId: proposed.id,
          targetHost: proposed.targetHost,
          method: proposed.method,
          contentHash: proposed.contentHash,
        });
        return proposed;
      }),
    decide: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(ExternalWriteDecideInput)(input).pipe(
          Effect.mapError((e) =>
            validationError("Invalid external write decision", e as never),
          ),
        );
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<ExternalWriteRow[]>(
          () =>
            db
              .select()
              .from(externalWrites)
              .where(eq(externalWrites.id, decoded.id))
              .limit(1)
              .all(),
          "Failed to get external write",
        );
        const row = rows[0];
        if (!row) {
          return yield* Effect.fail(
            notFound(`External write not found: ${decoded.id}`, {
              method: "GET",
              path: "/api/external-write",
              hint: "List proposals by handle, then decide a proposed one.",
            }),
          );
        }
        const current = toDomain(row);
        if (isExternalWriteExpired(current)) {
          yield* trySqlite<unknown>(
            () =>
              db
                .update(externalWrites)
                .set({ status: "expired" })
                .where(eq(externalWrites.id, current.id))
                .run(),
            "Failed to expire external write",
          ).pipe(Effect.ignore);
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
        if (current.status !== "proposed") {
          return yield* Effect.fail(
            validationError(
              `Only a proposed write can be decided (this one is ${current.status})`,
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
        const status = decoded.decision === "approve" ? "approved" : "denied";
        const now = new Date();
        const signature = signExternalWriteDecision(
          current.id,
          current.targetHost,
          current.contentHash,
          decoded.decision,
          decoded.operatorKey,
        );
        const updated = yield* trySqlite<ExternalWriteRow[]>(
          () =>
            db
              .update(externalWrites)
              .set({
                status,
                decidedAt: now,
                decidedBy: decoded.operatorHandle,
                signature,
              })
              .where(eq(externalWrites.id, current.id))
              .returning()
              .all(),
          "Failed to decide external write",
        );
        const decided = updated[0];
        if (!decided) return yield* Effect.fail(databaseError("Update returned no row"));
        const result = toDomain(decided);
        yield* emitWrite("external_write.decide", {
          handle: result.decidedBy,
          writeId: result.id,
          targetHost: result.targetHost,
          decision: decoded.decision,
          contentHash: result.contentHash,
        });
        return result;
      }),
    get: (id) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<ExternalWriteRow[]>(
          () =>
            db
              .select()
              .from(externalWrites)
              .where(eq(externalWrites.id, id))
              .limit(1)
              .all(),
          "Failed to get external write",
        );
        const row = rows[0];
        if (!row) return yield* Effect.fail(notFound(`External write not found: ${id}`));
        return toDomain(row);
      }),
    listByHandle: (handle) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<ExternalWriteRow[]>(
          () =>
            db
              .select()
              .from(externalWrites)
              .where(eq(externalWrites.handle, handle))
              .orderBy(desc(externalWrites.proposedAt))
              .limit(50)
              .all(),
          "Failed to list external writes",
        );
        return rows.map(toDomain);
      }),
    purgeExpired: () =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const deleted = yield* trySqlite<Array<{ id: string }>>(
          () =>
            db.transaction((tx) => {
              const rows = tx
                .delete(externalWrites)
                .where(lt(externalWrites.expiresAt, new Date()))
                .returning({ id: externalWrites.id })
                .all();
              for (const r of rows) {
                recordTombstone(tx, "external_write", r.id, "ttl-expired");
                appendOutbox(tx, "external_write", "delete", r.id, { id: r.id });
              }
              return rows;
            }),
          "Failed to purge external writes",
        );
        return deleted.length;
      }),
  };
};

export const ExternalWriteSqliteLive = Layer.succeed(
  ExternalWriteService,
  makeSqliteExternalWrite(),
);
