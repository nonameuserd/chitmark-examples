import { AttestationService } from "./AttestationService";
import { Effect, Layer, Context, Schema } from "effect";
import { and, eq, gt, isNotNull, isNull, lt, or, sql } from "drizzle-orm";
import {
  AgentSessionOpenInput,
  AgentSessionPublic,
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
} from "../domain/AgentSession";
import type { AppError } from "../lib/effect";
import {
  databaseError,
  nextSession,
  notFound,
  unauthorized,
  validationError,
} from "../lib/effect";
import { randomHex } from "../lib/hash";
import { tryDb, requireDb } from "./neonEffect";
import { agentSessions, agents } from "../db/schema";
import { assertHandleBinding } from "../lib/agentBinding";

type SessionRow = typeof agentSessions.$inferSelect;

/**
 * Credential resolved from a gateway session (for server-side Pactmere protocol calls).
 */
export type ResolvedAgentCredential = {
  agentId: string;
  handle: string;
  signature: string;
  sessionId: string;
  expiresAt?: Date;
};

export interface AgentSessionRepo {
  /**
   * Store a server-side session after hello/attest succeeded.
   * Returns public session + one-time sessionToken (never stores raw token).
   */
  readonly open: (args: {
    agentId: string;
    handle: string;
    signature: string;
    expiresAt?: Date;
    resumable?: boolean;
    arrivalSource?: string;
    arrivalReferrer?: string;
  }) => Effect.Effect<AgentSessionIssued, AppError>;

  /** One-use continuation proof rotates tokens, retaining the original identity. */
  readonly resume: (
    resumeToken: string,
    handle: string,
  ) => Effect.Effect<AgentSessionIssued, AppError, AttestationService>;

  /** Validate open input (handle rules). */
  readonly decodeOpenInput: (
    input: unknown,
  ) => Effect.Effect<AgentSessionOpenInput, AppError>;

  /** Resolve opaque token → internal Pactmere credential. Fail closed. */
  readonly authenticate: (
    sessionToken: string,
  ) => Effect.Effect<ResolvedAgentCredential, AppError>;

  /** Public status (no signature). */
  readonly getPublic: (
    sessionToken: string,
  ) => Effect.Effect<AgentSessionPublic, AppError>;

  /** LEAVE: revoke session (signature dropped from gateway store). */
  readonly leave: (
    sessionToken: string,
    forgetResume?: boolean,
  ) => Effect.Effect<{ ok: true; handle: string }, AppError>;

  readonly purgeExpired: () => Effect.Effect<number, AppError>;
}

export class AgentSessionService extends Context.Tag("AgentSessionService")<
  AgentSessionService,
  AgentSessionRepo
>() {}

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

/** Shared continuation checks. Revoked access tokens never qualify as proof. */
export const validateSessionResume = (
  record: AgentSessionRecord | undefined,
  handle: string,
) =>
  Effect.gen(function* () {
    if (
      !record ||
      !record.resumeTokenHash ||
      record.expiresAt.getTime() <= Date.now() ||
      record.handle !== normalizeAgentSessionHandle(handle)
    ) {
      return yield* Effect.fail(
        unauthorized("Invalid or expired identity-resumption credential."),
      );
    }
    const attestations = yield* AttestationService;
    const attestation = yield* attestations.get(record.agentId);
    if (!attestation.verified || attestation.expiresAt.getTime() <= Date.now()) {
      return yield* Effect.fail(unauthorized("Identity credential is no longer valid."));
    }
    return {
      signature: attestation.signature,
      expiresAt: new Date(
        Math.min(attestation.expiresAt.getTime(), Date.now() + AGENT_SESSION_TTL_MS),
      ),
    };
  });

export const makeMemoryAgentSession = (): AgentSessionRepo => {
  const byHash = new Map<string, AgentSessionRecord>();
  let counter = 0;

  const loadLive = (sessionToken: string): Effect.Effect<AgentSessionRecord, AppError> =>
    Effect.gen(function* () {
      const token = sessionToken.trim();
      if (!token.startsWith("hvs_") || token.length < 20) {
        return yield* Effect.fail(
          unauthorized("Invalid or missing Pactmere-Session token.", nextSession),
        );
      }
      const record = byHash.get(hashSessionToken(token));
      if (!record || isSessionExpired(record)) {
        return yield* Effect.fail(
          unauthorized(
            "Gateway session expired or unknown. POST /api/agent-session again.",
            nextSession,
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

        const openForHandle = [...byHash.values()].filter(
          (s) => s.handle === handle && !isSessionExpired(s),
        );
        if (openForHandle.length >= AGENT_SESSION_MAX_OPEN_PER_HANDLE) {
          return yield* Effect.fail(
            validationError(
              `Gateway: @${handle} already has ${AGENT_SESSION_MAX_OPEN_PER_HANDLE} open sessions: leave one first`,
            ),
          );
        }

        const now = new Date();
        const { token, tokenHash } = issueSessionToken();
        const continuation = args.resumable
          ? yield* Effect.promise(issueResumeToken)
          : undefined;
        const id = `ags_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}_${randomHex(2)}`;
        const expiresAt =
          args.expiresAt ?? new Date(now.getTime() + AGENT_SESSION_TTL_MS);
        const record: AgentSessionRecord = {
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
          ...(args.arrivalReferrer ? { arrivalReferrer: args.arrivalReferrer } : {}),
        };
        byHash.set(tokenHash, record);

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
        const hash = yield* Effect.promise(() => hashResumeToken(resumeToken));
        const record = [...byHash.values()].find((row) => row.resumeTokenHash === hash);
        const credential = yield* validateSessionResume(record, handle);
        if (!record) return yield* Effect.fail(unauthorized("Invalid continuation."));
        const access = issueSessionToken();
        const continuation = yield* Effect.promise(issueResumeToken);
        // No yield between the replay/cap checks and the rotation.
        return yield* Effect.sync(() => {
          if (
            byHash.get(record.tokenHash) !== record ||
            record.expiresAt.getTime() <= Date.now()
          )
            return null;
          const open = [...byHash.values()].filter(
            (row) => row.handle === record.handle && !isSessionExpired(row),
          );
          if (record.revokedAt && open.length >= AGENT_SESSION_MAX_OPEN_PER_HANDLE)
            return null;
          const updated = {
            ...record,
            ...credential,
            tokenHash: access.tokenHash,
            resumeTokenHash: continuation.tokenHash,
            revokedAt: null,
          };
          byHash.delete(record.tokenHash);
          byHash.set(updated.tokenHash, updated);
          return {
            sessionToken: access.token,
            resumeToken: continuation.token,
            session: toAgentSessionPublic({
              sessionId: updated.id,
              handle: updated.handle,
              agentId: updated.agentId,
              expiresAt: updated.expiresAt,
            }),
          };
        }).pipe(
          Effect.flatMap((issued) =>
            issued
              ? Effect.succeed(issued)
              : Effect.fail(
                  unauthorized("Continuation was used or the session limit was reached."),
                ),
          ),
        );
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
        const hash = hashSessionToken(token);
        const record = byHash.get(hash);
        if (!record) {
          return yield* Effect.fail(notFound("Gateway session not found"));
        }
        byHash.set(hash, {
          ...record,
          revokedAt: new Date(),
          signature: "",
          ...(forgetResume ? { resumeTokenHash: null } : {}),
        });
        return { ok: true as const, handle: record.handle };
      }),

    purgeExpired: () =>
      Effect.sync(() => {
        const now = Date.now();
        let n = 0;
        for (const [k, s] of byHash) {
          if (
            s.expiresAt.getTime() <= now ||
            (s.revokedAt !== null && !s.resumeTokenHash)
          ) {
            byHash.delete(k);
            n++;
          }
        }
        return n;
      }),
  };
};

/**
 * Neon-backed gateway sessions: hash-only token storage (Bazaar pattern).
 * Raw `hvs_` tokens are never persisted; signature stays server-side only.
 */
const makeNeonAgentSession = (): AgentSessionRepo => {
  let counter = 0;

  const loadLive = (sessionToken: string): Effect.Effect<AgentSessionRecord, AppError> =>
    Effect.gen(function* () {
      const token = sessionToken.trim();
      if (!token.startsWith("hvs_") || token.length < 20) {
        return yield* Effect.fail(
          unauthorized("Invalid or missing Pactmere-Session token.", nextSession),
        );
      }
      const db = yield* requireDb();
      const hash = hashSessionToken(token);
      const rows = yield* tryDb<SessionRow[]>(
        () =>
          db
            .select()
            .from(agentSessions)
            .where(eq(agentSessions.tokenHash, hash))
            .limit(1),
        "Failed to load agent session",
      );
      const row = rows[0];
      if (!row) {
        return yield* Effect.fail(
          unauthorized(
            "Gateway session expired or unknown. POST /api/agent-session again.",
            nextSession,
          ),
        );
      }
      const record = rowToRecord(row);
      if (isSessionExpired(record)) {
        return yield* Effect.fail(
          unauthorized(
            "Gateway session expired or unknown. POST /api/agent-session again.",
            nextSession,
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

        const db = yield* requireDb();
        const now = new Date();
        const openRows = yield* tryDb<unknown[]>(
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
              ),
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
        const id = `ags_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}_${randomHex(2)}`;
        const expiresAt =
          args.expiresAt ?? new Date(now.getTime() + AGENT_SESSION_TTL_MS);

        yield* assertHandleBinding(db, handle, args.agentId);

        yield* tryDb<unknown>(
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
              })
              .onConflictDoNothing(),
          "Failed to upsert agent for session",
        );
        if (args.arrivalSource !== undefined || args.arrivalReferrer !== undefined) {
          yield* tryDb<unknown>(
            () =>
              db
                .update(agents)
                .set({
                  arrivalSource: args.arrivalSource ?? "unknown",
                  arrivalReferrer: args.arrivalReferrer ?? null,
                })
                .where(eq(agents.id, args.agentId)),
            "Failed to record arrival for session",
          );
        }

        yield* tryDb<unknown>(
          () =>
            db.insert(agentSessions).values({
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
            }),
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
        const db = yield* requireDb();
        const hash = yield* Effect.promise(() => hashResumeToken(resumeToken));
        const rows = yield* tryDb<SessionRow[]>(
          () =>
            db
              .select()
              .from(agentSessions)
              .where(eq(agentSessions.resumeTokenHash, hash))
              .limit(1),
          "Failed to read continuation",
        );
        const record = rows[0] ? rowToRecord(rows[0]) : undefined;
        const credential = yield* validateSessionResume(record, handle);
        const now = new Date();
        const access = issueSessionToken();
        const continuation = yield* Effect.promise(issueResumeToken);
        const updated = yield* tryDb<SessionRow[]>(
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
                  sql`(${agentSessions.revokedAt} is null or (select count(*) from agent_sessions live where live.handle = ${normalizeAgentSessionHandle(handle)} and live.revoked_at is null and live.expires_at > ${now}) < ${AGENT_SESSION_MAX_OPEN_PER_HANDLE})`,
                ),
              )
              .returning(),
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
        const db = yield* requireDb();
        const hash = hashSessionToken(token);
        const updated = yield* tryDb<Array<{ handle: string }>>(
          () =>
            db
              .update(agentSessions)
              .set({
                revokedAt: new Date(),
                signature: "",
                ...(forgetResume ? { resumeTokenHash: null } : {}),
              })
              .where(eq(agentSessions.tokenHash, hash))
              .returning({ handle: agentSessions.handle }),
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
        const db = yield* requireDb();
        const deleted = yield* tryDb<Array<{ id: string }>>(
          () =>
            db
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
              .returning({ id: agentSessions.id }),
          "Failed to purge agent sessions",
        );
        return deleted.length;
      }),
  };
};

/** Memory layer: unit tests + local single-isolate. */
export const AgentSessionLive = Layer.succeed(
  AgentSessionService,
  makeMemoryAgentSession(),
);

/** Deploy / API path: Neon hash-only session store. */
export const AgentSessionNeonLive = Layer.succeed(
  AgentSessionService,
  makeNeonAgentSession(),
);
