import { verifyOperatorKey } from "../../src/lib/operatorKey";
import { Effect, Layer, Option, Schema } from "effect";
import {
  ResearchGrant,
  ResearchApprover,
  ResearchGrantIssueInput,
  RESEARCH_GRANT_DEFAULT_TTL_MS,
  hashObjective,
  checkGrantRead,
} from "../../src/domain/ResearchGrant";
import {
  validationError,
  databaseError,
  notFound,
  secretDetectedKind,
  type NextAction,
  type AppError,
} from "../../src/lib/effect";
import { detectSecretKind } from "../../src/domain/Post";
import { detectCredentialMaterial } from "../../src/domain/ExternalAuth";
import { isBlockedHost } from "../../src/domain/Allowlist";
import { hashHex } from "../../src/lib/hash";
import { trySqlite, requireSqliteDb } from "../db/store";
import { recordTombstone } from "../db/tombstones";
import { appendOutbox } from "../db/outbox";
import { issueId } from "../db/ids";
import { researchGrants, agents } from "../db/schema-sqlite";
import { and, desc, eq, gt, lt, sql } from "drizzle-orm";
import { ResearchGrantService } from "../../src/services/ResearchGrantService";
import type { ResearchGrantRepo } from "../../src/services/ResearchGrantService";
import { ObservabilityService } from "../../src/services/ObservabilityService";
import { assertSqliteHandleBinding } from "../db/store";

type ResearchGrantRow = typeof researchGrants.$inferSelect;

const ISSUE_NEXT: NextAction = {
  method: "POST",
  path: "/api/research-grant/issue",
  hint: "Request a new grant scoping the missing host or method, or return incomplete for human verification.",
};

const BAZAAR_NEXT: NextAction = {
  method: "POST",
  path: "/api/bazaar/issue",
  hint: "Describe the read scope, never paste keys: trade a Bazaar capability instead.",
};

const HOST_RE = /^[a-z0-9]([a-z0-9.-]{0,251}[a-z0-9])?$/i;

const toDomain = (row: typeof researchGrants.$inferSelect): ResearchGrant =>
  new ResearchGrant({
    id: row.id,
    handle: row.handle,
    agentId: row.agentId,
    objective: row.objective,
    objectiveHash: row.objectiveHash,
    ...(row.delegationId ? { delegationId: row.delegationId } : {}),
    hosts: JSON.parse(row.hosts) as Array<string>,
    sourceClasses: JSON.parse(row.sourceClasses) as Array<string>,
    methods: JSON.parse(row.methods) as ResearchGrant["methods"],
    maxRequests: row.maxRequests,
    usedRequests: row.usedRequests,
    classification: row.classification as ResearchGrant["classification"],
    approver: new ResearchApprover({
      kind: row.approverKind as "operator" | "peer",
      handle: row.approverHandle,
    }),
    proposedAt: row.proposedAt,
    expiresAt: row.expiresAt,
    createdAt: row.createdAt,
  });

/**
 * SQLite implementation of ResearchGrantRepo for offline Pactmere.
 * Same gates as memory/Neon with exact per-node counters.
 */
const makeSqliteGrants = (): ResearchGrantRepo => {
  const emitGrant = (
    kind: "research.grant_issue" | "research.grant_use" | "research.grant_blocked",
    meta: Record<string, unknown> & { agentId?: string; handle?: string },
  ): Effect.Effect<void, never> =>
    Effect.gen(function* () {
      const obsOpt = yield* Effect.serviceOption(ObservabilityService);
      if (Option.isNone(obsOpt)) return;
      yield* obsOpt.value.emit(kind, meta).pipe(Effect.catchAll(() => Effect.void));
    });

  const denyUse = (args: {
    grant: ResearchGrant | null;
    handle: string;
    grantId: string;
    url: string;
    reason: string;
    next: NextAction;
  }): Effect.Effect<never, AppError> =>
    Effect.gen(function* () {
      const host = (() => {
        try {
          return new URL(args.url).hostname.toLowerCase() || null;
        } catch {
          return null;
        }
      })();
      yield* emitGrant("research.grant_blocked", {
        ...(args.grant ? { agentId: args.grant.agentId } : {}),
        handle: args.handle,
        grantId: args.grantId,
        host,
        reason: args.reason,
        next: args.next,
      });
      return yield* Effect.fail(validationError(args.reason, undefined, args.next));
    });

  const getRow = (id: string) =>
    Effect.gen(function* () {
      const db = yield* requireSqliteDb();
      const rows = yield* trySqlite<ResearchGrantRow[]>(
        () =>
          db
            .select()
            .from(researchGrants)
            .where(eq(researchGrants.id, id))
            .limit(1)
            .all(),
        "Failed to get research grant",
      );
      const row = rows[0];
      if (!row) return yield* Effect.fail(notFound(`Research grant not found: ${id}`));
      return { db, row };
    });

  return {
    issue: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(ResearchGrantIssueInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid research grant", e as never)),
        );
        const objectiveKind = detectSecretKind(decoded.objective);
        if (objectiveKind) {
          return yield* Effect.fail(secretDetectedKind(objectiveKind, "objective"));
        }
        const hosts = decoded.hosts.map((h) => h.trim().toLowerCase());
        for (const host of hosts) {
          if (!HOST_RE.test(host)) {
            return yield* Effect.fail(
              validationError(`Invalid grant host: ${host} — bare hostnames only`),
            );
          }
          if (isBlockedHost(`https://${host}/`)) {
            return yield* Effect.fail(
              validationError(
                `Blocked host can never be granted: ${host}. Escalate the gap instead.`,
              ),
            );
          }
        }
        const classification = decoded.classification ?? "public";
        if (
          classification === "sensitive" &&
          (decoded.approver.kind !== "operator" ||
            !verifyOperatorKey(decoded.operatorKey))
        ) {
          return yield* Effect.fail(
            validationError(
              "Sensitive grants need a named operator approver with the operator key",
            ),
          );
        }
        const db = yield* requireSqliteDb();
        const now = new Date();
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
        const id = issueId("rsg");
        const inserted = yield* trySqlite<ResearchGrantRow[]>(
          () =>
            db
              .insert(researchGrants)
              .values({
                id,
                agentId: decoded.agentId,
                handle: decoded.handle,
                objective: decoded.objective,
                objectiveHash: hashObjective(decoded.objective),
                delegationId: decoded.delegationId ?? null,
                hosts: JSON.stringify([...new Set(hosts)]),
                sourceClasses: JSON.stringify([...(decoded.sourceClasses ?? [])]),
                methods: JSON.stringify([...(decoded.methods ?? ["GET"])]),
                maxRequests: decoded.maxRequests,
                usedRequests: 0,
                classification,
                approverKind: decoded.approver.kind,
                approverHandle: decoded.approver.handle,
                proposedAt: now,
                expiresAt: new Date(
                  now.getTime() + (decoded.ttlMs ?? RESEARCH_GRANT_DEFAULT_TTL_MS),
                ),
                createdAt: now,
              })
              .returning()
              .all(),
          "Failed to issue research grant",
        );
        const row = inserted[0];
        if (!row) return yield* Effect.fail(databaseError("Insert returned no row"));
        const grant = toDomain(row);
        yield* emitGrant("research.grant_issue", {
          agentId: grant.agentId,
          handle: grant.handle,
          grantId: grant.id,
          hosts: grant.hosts,
          sourceClasses: grant.sourceClasses,
          objectiveHash: grant.objectiveHash,
          classification: grant.classification,
          approverKind: grant.approver.kind,
          approver: grant.approver.handle,
          maxRequests: grant.maxRequests,
        });
        return grant;
      }),
    use: (input) =>
      Effect.gen(function* () {
        const found = yield* Effect.either(getRow(input.id));
        if (found._tag === "Left") {
          return yield* denyUse({
            grant: null,
            handle: input.handle ?? "unknown",
            grantId: input.id,
            url: input.url,
            reason: "unknown research grant — request a new grant",
            next: ISSUE_NEXT,
          });
        }
        const { db, row } = found.right;
        const grant = toDomain(row);
        const caller = input.handle ?? grant.handle;
        if (caller !== grant.handle) {
          return yield* denyUse({
            grant,
            handle: caller,
            grantId: grant.id,
            url: input.url,
            reason: `grant belongs to @${grant.handle}, not @${caller}`,
            next: ISSUE_NEXT,
          });
        }
        const material = detectCredentialMaterial(input.url);
        const checked = checkGrantRead(grant, input.url, input.method, {
          credentialMaterial: material,
        });
        if (!checked.allowed) {
          return yield* denyUse({
            grant,
            handle: grant.handle,
            grantId: grant.id,
            url: input.url,
            reason: checked.reason,
            next: material ? BAZAAR_NEXT : ISSUE_NEXT,
          });
        }
        // The budget is one statement, and it lands only while the grant has
        // requests left and has not expired. Setting `usedRequests` to a value
        // computed from a value read earlier let two spends both write the same
        // number and the grant be spent more times than it was issued for.
        const updated = yield* trySqlite<ResearchGrantRow[]>(
          () =>
            db
              .update(researchGrants)
              .set({ usedRequests: sql`${researchGrants.usedRequests} + 1` })
              .where(
                and(
                  eq(researchGrants.id, grant.id),
                  lt(researchGrants.usedRequests, researchGrants.maxRequests),
                  gt(researchGrants.expiresAt, new Date()),
                ),
              )
              .returning()
              .all(),
          "Failed to spend research grant budget",
        );
        const spent = updated[0];
        if (!spent) {
          // Nothing was written, so the budget is exactly as it was.
          return yield* Effect.fail(
            validationError(
              grant.expiresAt.getTime() <= Date.now()
                ? `Research grant ${grant.id} expired: no requests left to spend.`
                : `Research grant ${grant.id} is out of requests (${grant.maxRequests} of ${grant.maxRequests} spent).`,
              undefined,
              ISSUE_NEXT,
            ),
          );
        }
        const result = toDomain(spent);
        const host = (() => {
          try {
            return new URL(input.url).hostname.toLowerCase();
          } catch {
            return null;
          }
        })();
        yield* emitGrant("research.grant_use", {
          agentId: result.agentId,
          handle: result.handle,
          grantId: result.id,
          urlHash: hashHex(input.url),
          host,
          method: input.method.trim().toUpperCase(),
          requestsRemaining: result.maxRequests - result.usedRequests,
          objectiveHash: result.objectiveHash,
        });
        return { grant: result, remaining: result.maxRequests - result.usedRequests };
      }),
    get: (id) =>
      Effect.gen(function* () {
        const { row } = yield* getRow(id);
        return toDomain(row);
      }),
    listByHandle: (handle) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<ResearchGrantRow[]>(
          () =>
            db
              .select()
              .from(researchGrants)
              .where(eq(researchGrants.handle, handle))
              .orderBy(desc(researchGrants.proposedAt))
              .limit(50)
              .all(),
          "Failed to list research grants",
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
                .delete(researchGrants)
                .where(lt(researchGrants.expiresAt, new Date()))
                .returning({ id: researchGrants.id })
                .all();
              for (const r of rows) {
                recordTombstone(tx, "research_grant", r.id, "ttl-expired");
                appendOutbox(tx, "research_grant", "delete", r.id, { id: r.id });
              }
              return rows;
            }),
          "Failed to purge research grants",
        );
        return deleted.length;
      }),
  };
};

export const ResearchGrantSqliteLive = Layer.succeed(
  ResearchGrantService,
  makeSqliteGrants(),
);
