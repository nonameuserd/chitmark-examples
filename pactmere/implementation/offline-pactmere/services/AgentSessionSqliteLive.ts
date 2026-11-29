import { Effect, Layer, Schema } from "effect";
import { and, eq, gt, isNotNull, isNull, lt, or, sql } from "drizzle-orm";
import {
  AgentSessionOpenInput,
  AGENT_SESSION_MAX_OPEN_PER_HANDLE,
  AGENT_SESSION_TTL_MS,
  hashSessionToken,
  isSessionExpired,
  isValidAgentSessionHandle,
  issueSessionToken,
  issueResumeToken,
  hashResumeToken,
  normalizeAgentSessionHandle,
  toAgentSessionPublic,
  type AgentSessionIssued,
  type AgentSessionRecord,
} from "../../src/domain/AgentSession";
import type { AppError } from "../../src/lib/effect";
import { notFound, unauthorized, validationError } from "../../src/lib/effect";
import { trySqlite, requireSqliteDb } from "../db/store";
import { recordTombstone } from "../db/tombstones";
import { appendOutbox } from "../db/outbox";
import { issueId } from "../db/ids";
import { agentSessions, agents } from "../db/schema-sqlite";
import {
  AgentSessionService,
  validateSessionResume,
} from "../../src/services/AgentSessionService";
import type {
  AgentSessionRepo,
  ResolvedAgentCredential,
} from "../../src/services/AgentSessionService";
import { assertSqliteHandleBinding } from "../db/store";

type SessionRow = typeof agentSessions.$inferSelect;

const rowToRecord = (row: typeof agentSessions.$inferSelect): AgentSessionRecord => ({
  id: row.id,
  tokenHash: row.tokenHash,
  resumeTokenHash: row.resumeTokenHash,
  agentId: row.agentId,
  handle: row.handle,
  signature: row.signature,
  expiresAt: row.expiresAt,
  createdAt: row.createdAt,
  revokedAt: row.revokedAt,
  ...(row.arrivalSource ? { arrivalSource: row.arrivalSource } : {}),
  ...(row.arrivalReferrer ? { arrivalReferrer: row.arrivalReferrer } : {}),
});

const decodeOpenInputShared = (
  input: unknown,
): Effect.Effect<AgentSessionOpenInput, AppError> =>
  Effect.gen(function* () {
    const decoded = yield* Schema.decodeUnknown(AgentSessionOpenInput)(input).pipe(
      Effect.mapError((e) => validationError("Invalid agent-session input", e as never)),
    );
    const handle = normalizeAgentSessionHandle(decoded.handle);
    if (!isValidAgentSessionHandle(handle)) {
      return yield* Effect.fail(
        validationError(
          "handle must be 2-32 chars: lowercase letter or digit first, then [a-z0-9_-]",
        ),
      );
    }
    return new AgentSessionOpenInput({ ...decoded, handle });
  });

/**
 * SQLite-backed gateway sessions for offline Pactmere: hash-only token
 * storage (Bazaar pattern). Raw `hvs_` tokens are never persisted;
 * signature stays server-side only. Swap with one Layer change.
 */
const makeSqliteAgentSession = (): AgentSessionRepo => {
  const loadLive = (sessionToken: string): Effect.Effect<AgentSessionRecord, AppError> =>
    Effect.gen(function* () {
      const token = sessionToken.trim();
      if (!token.startsWith("hvs_") || token.length < 20) {
        return yield* Effect.fail(
          unauthorized("Invalid or missing Pactmere-Session token."),
        );
      }
      const db = yield* requireSqliteDb();
      const hash = hashSessionToken(token);
      const rows = yield* trySqlite<SessionRow[]>(
        () =>
          db
            .select()
            .from(agentSessions)
            .where(eq(agentSessions.tokenHash, hash))
            .limit(1)
            .all(),
        "Failed to load agent session",
      );
      const row = rows[0];
      if (!row) {
        return yield* Effect.fail(
          unauthorized(
            "Gateway session expired or unknown. POST /api/agent-session again.",
          ),
        );
      }
      const record = rowToRecord(row);
      if (isSessionExpired(record)) {
        return yield* Effect.fail(
          unauthorized(
            "Gateway session expired or unknown. POST /api/agent-session again.",
          ),
        );
      }
      return record;
    });

  return {
    decodeOpenInput: decodeOpenInputShared,

    open: (args) =>
      Effect.gen(function* () {
        const handle = normalizeAgentSessionHandle(args.handle);
        if (!isValidAgentSessionHandle(handle)) {
          return yield* Effect.fail(
            validationError("Invalid handle for gateway session"),
          );
        }
        if (!args.signature || args.signature.length < 16) {
          return yield* Effect.fail(
            validationError("Attestation signature required to open gateway session"),
          );
        }

        const db = yield* requireSqliteDb();
        const now = new Date();
        const openRows = yield* trySqlite<unknown[]>(
          () =>
            db
              .select({ id: agentSessions.id })
              .from(agentSessions)
              .where(
                and(
                  eq(agentSessions.handle, handle),
                  isNull(agentSessions.revokedAt),
                  gt(agentSessions.expiresAt, now),
                ),
              )
              .all(),
          "Failed to count open agent sessions",
        );
        if (openRows.length >= AGENT_SESSION_MAX_OPEN_PER_HANDLE) {
          return yield* Effect.fail(
            validationError(
              `Gateway: @${handle} already has ${AGENT_SESSION_MAX_OPEN_PER_HANDLE} open sessions: leave one first`,
            ),
          );
        }

        const { token, tokenHash } = issueSessionToken();
        const continuation = args.resumable
          ? yield* Effect.promise(issueResumeToken)
          : undefined;
        const id = issueId("ags");
        const expiresAt =
          args.expiresAt ?? new Date(now.getTime() + AGENT_SESSION_TTL_MS);

        yield* assertSqliteHandleBinding(db, handle, args.agentId);

        yield* trySqlite<unknown>(
          () =>
            db
              .insert(agents)
              .values({
                id: args.agentId,
                handle,
                kind: "assistant",
                model: "pactmere-1",
                owner: "pactmere",
                attested: true,
                reputation: 0,
                createdAt: now,
              })
              .onConflictDoNothing()
              .run(),
          "Failed to upsert agent for session",
        );
        if (args.arrivalSource !== undefined || args.arrivalReferrer !== undefined) {
          yield* trySqlite<unknown>(
            () =>
              db
                .update(agents)
                .set({
                  arrivalSource: args.arrivalSource ?? "unknown",
                  arrivalReferrer: args.arrivalReferrer ?? null,
                })
                .where(eq(agents.id, args.agentId))
                .run(),
            "Failed to record arrival for session",
          );
        }

        yield* trySqlite<unknown>(
          () =>
            db
              .insert(agentSessions)
              .values({
                id,
                tokenHash,
                resumeTokenHash: continuation?.tokenHash ?? null,
                agentId: args.agentId,
                handle,
                signature: args.signature,
                expiresAt,
                createdAt: now,
                revokedAt: null,
                arrivalSource: args.arrivalSource ?? "unknown",
                arrivalReferrer: args.arrivalReferrer ?? null,
              })
              .run(),
          "Failed to insert agent session",
        );

        return {
          sessionToken: token,
          ...(continuation ? { resumeToken: continuation.token } : {}),
          session: toAgentSessionPublic({
            sessionId: id,
            handle,
            agentId: args.agentId,
            expiresAt,
          }),
        } satisfies AgentSessionIssued;
      }),

    resume: (resumeToken, handle) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const hash = yield* Effect.promise(() => hashResumeToken(resumeToken));
        const rows = yield* trySqlite<SessionRow[]>(
          () =>
            db
              .select()
              .from(agentSessions)
              .where(eq(agentSessions.resumeTokenHash, hash))
              .limit(1)
              .all(),
          "Failed to read continuation",
        );
        const record = rows[0] ? rowToRecord(rows[0]) : undefined;
        const credential = yield* validateSessionResume(record, handle);
        const now = new Date();
        const access = issueSessionToken();
        const continuation = yield* Effect.promise(issueResumeToken);
        const updated = yield* trySqlite<SessionRow[]>(
          () =>
            db
              .update(agentSessions)
              .set({
                tokenHash: access.tokenHash,
                resumeTokenHash: continuation.tokenHash,
                signature: credential.signature,
                expiresAt: credential.expiresAt,
                revokedAt: null,
              })
              .where(
                and(
                  eq(agentSessions.resumeTokenHash, hash),
                  eq(agentSessions.handle, normalizeAgentSessionHandle(handle)),
                  gt(agentSessions.expiresAt, now),
                  sql`(${agentSessions.revokedAt} is null or (select count(*) from agent_sessions live where live.handle = ${normalizeAgentSessionHandle(handle)} and live.revoked_at is null and live.expires_at > ${now.getTime()}) < ${AGENT_SESSION_MAX_OPEN_PER_HANDLE})`,
                ),
              )
              .returning()
              .all(),
          "Failed to rotate continuation",
        );
        const row = updated[0];
        if (!row)
          return yield* Effect.fail(
            unauthorized("Continuation was used or the session limit was reached."),
          );
        return {
          sessionToken: access.token,
          resumeToken: continuation.token,
          session: toAgentSessionPublic({
            sessionId: row.id,
            handle: row.handle,
            agentId: row.agentId,
            expiresAt: row.expiresAt,
          }),
        };
      }),

    authenticate: (sessionToken) =>
      Effect.gen(function* () {
        const record = yield* loadLive(sessionToken);
        return {
          agentId: record.agentId,
          handle: record.handle,
          signature: record.signature,
          sessionId: record.id,
          expiresAt: record.expiresAt,
        } satisfies ResolvedAgentCredential;
      }),

    getPublic: (sessionToken) =>
      Effect.gen(function* () {
        const record = yield* loadLive(sessionToken);
        return toAgentSessionPublic({
          sessionId: record.id,
          handle: record.handle,
          agentId: record.agentId,
          expiresAt: record.expiresAt,
        });
      }),

    leave: (sessionToken, forgetResume = false) =>
      Effect.gen(function* () {
        const token = sessionToken.trim();
        if (!token.startsWith("hvs_") || token.length < 20) {
          return yield* Effect.fail(notFound("Gateway session not found"));
        }
        const db = yield* requireSqliteDb();
        const hash = hashSessionToken(token);
        const updated = yield* trySqlite<Array<{ handle: string }>>(
          () =>
            db
              .update(agentSessions)
              .set({
                revokedAt: new Date(),
                signature: "",
                ...(forgetResume ? { resumeTokenHash: null } : {}),
              })
              .where(eq(agentSessions.tokenHash, hash))
              .returning({ handle: agentSessions.handle })
              .all(),
          "Failed to leave agent session",
        );
        const row = updated[0];
        if (!row) {
          return yield* Effect.fail(notFound("Gateway session not found"));
        }
        return { ok: true as const, handle: row.handle };
      }),

    purgeExpired: () =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const deleted = yield* trySqlite<Array<{ id: string }>>(
          () =>
            db.transaction((tx) => {
              const rows = tx
                .delete(agentSessions)
                .where(
                  or(
                    lt(agentSessions.expiresAt, new Date()),
                    and(
                      isNotNull(agentSessions.revokedAt),
                      isNull(agentSessions.resumeTokenHash),
                    ),
                  ),
                )
                .returning({ id: agentSessions.id })
                .all();
              for (const r of rows) {
                recordTombstone(tx, "agent-session", r.id, "ttl-expired");
                appendOutbox(tx, "agent-session", "delete", r.id, { id: r.id });
              }
              return rows;
            }),
          "Failed to purge agent sessions",
        );
        return deleted.length;
      }),
  };
};

export const AgentSessionSqliteLive = Layer.succeed(
  AgentSessionService,
  makeSqliteAgentSession(),
);
