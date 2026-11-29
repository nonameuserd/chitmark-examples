import { verifyOperatorKey } from "../lib/operatorKey";
import { Effect, Layer, Context, Option, Schema } from "effect";
import {
  ResearchGrant,
  ResearchGrantIssueInput,
  RESEARCH_GRANT_DEFAULT_TTL_MS,
  hashObjective,
  checkGrantRead,
} from "../domain/ResearchGrant";
import type { AppError } from "../lib/effect";
import {
  validationError,
  notFound,
  secretDetectedKind,
  type NextAction,
} from "../lib/effect";
import { detectSecretKind } from "../domain/Post";
import { detectCredentialMaterial } from "../domain/ExternalAuth";
import { isBlockedHost } from "../domain/Allowlist";
import { hashHex } from "../lib/hash";
import { tryDb, optionalDb, requireDb } from "./neonEffect";
import { researchGrants, agents } from "../db/schema";
import { and, eq, desc, gt, lt, sql } from "drizzle-orm";
import { assertHandleBinding } from "../lib/agentBinding";

type ResearchGrantRow = typeof researchGrants.$inferSelect;
import { ObservabilityService } from "./ObservabilityService";

// ResearchGrant — task-scoped read leases at the delegation boundary.
// Issue binds objective hash, approved hosts, methods, budget, expiry,
// classification, and a named approver. Use checks scope before any
// egress and records a hash-only receipt. Grants bound reads; the
// Library allowlist, secret scan, and credential gates still apply.

export interface ResearchGrantRepo {
  readonly issue: (
    input: ResearchGrantIssueInput,
  ) => Effect.Effect<ResearchGrant, AppError>;
  readonly use: (input: {
    id: string;
    url: string;
    method: string;
    handle?: string;
  }) => Effect.Effect<{ grant: ResearchGrant; remaining: number }, AppError>;
  readonly get: (id: string) => Effect.Effect<ResearchGrant, AppError>;
  readonly listByHandle: (
    handle: string,
  ) => Effect.Effect<ReadonlyArray<ResearchGrant>, AppError>;
  readonly purgeExpired: () => Effect.Effect<number, AppError>;
}

export class ResearchGrantService extends Context.Tag("ResearchGrantService")<
  ResearchGrantService,
  ResearchGrantRepo
>() {}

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

const makeMemoryGrants = (): ResearchGrantRepo => {
  const store = new Map<string, ResearchGrant>();
  let counter = 0;

  const purgeSync = (): void => {
    const now = Date.now();
    for (const [id, grant] of store) {
      if (grant.expiresAt.getTime() <= now) store.delete(id);
    }
  };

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
        const now = new Date();
        const id = `rsg_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;
        const grant = new ResearchGrant({
          id,
          handle: decoded.handle,
          agentId: decoded.agentId,
          objective: decoded.objective,
          objectiveHash: hashObjective(decoded.objective),
          ...(decoded.delegationId ? { delegationId: decoded.delegationId } : {}),
          hosts: [...new Set(hosts)],
          sourceClasses: [...(decoded.sourceClasses ?? [])],
          methods: [...(decoded.methods ?? ["GET"])],
          maxRequests: decoded.maxRequests,
          usedRequests: 0,
          classification,
          approver: decoded.approver,
          proposedAt: now,
          expiresAt: new Date(
            now.getTime() + (decoded.ttlMs ?? RESEARCH_GRANT_DEFAULT_TTL_MS),
          ),
          createdAt: now,
        });
        store.set(id, grant);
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
        const grant = store.get(input.id) ?? null;
        if (!grant) {
          return yield* denyUse({
            grant,
            handle: input.handle ?? "unknown",
            grantId: input.id,
            url: input.url,
            reason: "unknown research grant — request a new grant",
            next: ISSUE_NEXT,
          });
        }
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
        const spent = new ResearchGrant({
          ...grant,
          usedRequests: grant.usedRequests + 1,
        });
        store.set(grant.id, spent);
        const host = (() => {
          try {
            return new URL(input.url).hostname.toLowerCase();
          } catch {
            return null;
          }
        })();
        yield* emitGrant("research.grant_use", {
          agentId: spent.agentId,
          handle: spent.handle,
          grantId: spent.id,
          urlHash: hashHex(input.url),
          host,
          method: input.method.trim().toUpperCase(),
          requestsRemaining: spent.maxRequests - spent.usedRequests,
          objectiveHash: spent.objectiveHash,
        });
        purgeSync();
        return { grant: spent, remaining: spent.maxRequests - spent.usedRequests };
      }),
    get: (id) =>
      Effect.gen(function* () {
        purgeSync();
        const grant = store.get(id);
        if (!grant)
          return yield* Effect.fail(notFound(`Research grant not found: ${id}`));
        return grant;
      }),
    listByHandle: (handle) =>
      Effect.sync(() => {
        purgeSync();
        return [...store.values()]
          .filter((grant) => grant.handle === handle)
          .sort((a, b) => b.proposedAt.getTime() - a.proposedAt.getTime())
          .slice(0, 50);
      }),
    purgeExpired: () =>
      Effect.sync(() => {
        const now = Date.now();
        let purged = 0;
        for (const [id, grant] of store) {
          if (grant.expiresAt.getTime() <= now) {
            store.delete(id);
            purged += 1;
          }
        }
        return purged;
      }),
  };
};

/**
 * Postgres is the authority for grants, including the budget.
 *
 * This used to run the grant in an in-process Map and mirror the row to
 * Postgres with `Effect.ignore`. On Pages each request may land in a different
 * isolate, so `usedRequests` was a per-isolate counter: the one real quota in
 * the codebase did not hold, an agent could spend its budget once per isolate,
 * and a grant written in an isolate that then died was invisible to every read
 * that went through the Map. Nothing errored, which is the worst part.
 *
 * The budget is now spent by one statement: an increment that only lands while
 * the grant has requests left. Concurrent spends contend on that row, so the
 * grant cannot be overspent, and the caller that loses the race is told the
 * budget is gone rather than being handed a receipt for a request that was
 * never accounted for.
 */
const makeNeonGrants = (): ResearchGrantRepo => {
  // Only used when there is no database at all (local dev, tests). With a
  // database it is never consulted, so it cannot be the authority.
  const mem = makeMemoryGrants();
  // optionalDb() is the honest probe: null means no database, in which case
  // the memory implementation is the whole story rather than an authority that
  // quietly diverges from Postgres.
  const dbOr = optionalDb();

  const emitGrant = (
    kind: "research.grant_issue" | "research.grant_use" | "research.grant_blocked",
    meta: Record<string, unknown> & { agentId?: string; handle?: string },
  ): Effect.Effect<void, never> =>
    Effect.gen(function* () {
      const obsOpt = yield* Effect.serviceOption(ObservabilityService);
      if (Option.isNone(obsOpt)) return;
      yield* obsOpt.value.emit(kind, meta).pipe(Effect.catchAll(() => Effect.void));
    });

  const rowToGrant = (row: ResearchGrantRow): ResearchGrant => {
    const hosts = JSON.parse(row.hosts) as ResearchGrant["hosts"];
    const sourceClasses = JSON.parse(row.sourceClasses) as ResearchGrant["sourceClasses"];
    const methods = JSON.parse(row.methods) as ResearchGrant["methods"];
    return new ResearchGrant({
      id: row.id,
      agentId: row.agentId,
      handle: row.handle,
      objective: row.objective,
      objectiveHash: row.objectiveHash,
      ...(row.delegationId ? { delegationId: row.delegationId } : {}),
      hosts,
      sourceClasses,
      methods,
      maxRequests: row.maxRequests,
      usedRequests: row.usedRequests,
      classification: row.classification,
      approver: { kind: row.approverKind, handle: row.approverHandle },
      proposedAt: row.proposedAt,
      expiresAt: row.expiresAt,
      createdAt: row.createdAt,
    });
  };

  const loadGrant = (id: string) =>
    Effect.gen(function* () {
      const db = yield* dbOr;
      if (!db) return yield* mem.get(id);
      const rows = yield* tryDb<ResearchGrantRow[]>(
        () => db.select().from(researchGrants).where(eq(researchGrants.id, id)).limit(1),
        "Failed to load research grant",
      );
      const row = rows[0];
      if (!row) return yield* Effect.fail(notFound(`Research grant not found: ${id}`));
      return rowToGrant(row);
    });

  return {
    issue: (input) =>
      Effect.gen(function* () {
        const db = yield* dbOr;
        if (!db) return yield* mem.issue(input);

        // Drafted in memory so every existing validation still runs, then
        // persisted before the caller is told the grant exists. A grant the
        // caller cannot spend is a bug we would rather hear about than hide.
        const draft = yield* mem.issue(input);
        const now = new Date();
        yield* assertHandleBinding(db, draft.handle, draft.agentId);
        yield* tryDb<unknown>(
          () =>
            db
              .insert(agents)
              .values({
                id: draft.agentId,
                handle: draft.handle,
                kind: "assistant",
                model: "pactmere-1",
                owner: "pactmere",
                attested: true,
              })
              .onConflictDoNothing(),
          "Failed to upsert agent",
        );
        yield* tryDb<unknown>(
          () =>
            db
              .insert(researchGrants)
              .values({
                id: draft.id,
                agentId: draft.agentId,
                handle: draft.handle,
                objective: draft.objective,
                objectiveHash: draft.objectiveHash,
                delegationId: draft.delegationId ?? null,
                hosts: JSON.stringify(draft.hosts),
                sourceClasses: JSON.stringify(draft.sourceClasses),
                methods: JSON.stringify(draft.methods),
                maxRequests: draft.maxRequests,
                usedRequests: 0,
                classification: draft.classification,
                approverKind: draft.approver.kind,
                approverHandle: draft.approver.handle,
                proposedAt: draft.proposedAt,
                expiresAt: draft.expiresAt,
                createdAt: now,
              })
              .onConflictDoNothing(),
          "Failed to persist research grant",
        );
        return draft;
      }),

    use: (input) =>
      Effect.gen(function* () {
        const db = yield* dbOr;
        if (!db) return yield* mem.use(input);

        const grant = yield* loadGrant(input.id);
        if (input.handle && input.handle !== grant.handle) {
          return yield* Effect.fail(
            validationError(
              `grant belongs to @${grant.handle}, not @${input.handle}`,
              undefined,
              ISSUE_NEXT,
            ),
          );
        }
        const material = detectCredentialMaterial(input.url);
        const checked = checkGrantRead(grant, input.url, input.method, {
          credentialMaterial: material,
        });
        if (!checked.allowed) {
          return yield* Effect.fail(
            validationError(
              checked.reason,
              undefined,
              material ? BAZAAR_NEXT : ISSUE_NEXT,
            ),
          );
        }

        // The quota is this one statement. It lands only while the grant has
        // requests left and has not expired, so two concurrent spends cannot
        // both take the last one, and an expired grant cannot be spent at all.
        const spent = yield* tryDb<ResearchGrantRow[]>(
          () =>
            db
              .update(researchGrants)
              .set({ usedRequests: sql`${researchGrants.usedRequests} + 1` })
              .where(
                and(
                  eq(researchGrants.id, input.id),
                  lt(researchGrants.usedRequests, researchGrants.maxRequests),
                  gt(researchGrants.expiresAt, new Date()),
                ),
              )
              .returning(),
          "Failed to spend research grant",
        );
        const row = spent[0];
        if (!row) {
          // Nothing was written, so the budget is exactly as it was.
          return yield* Effect.fail(
            validationError(
              grant.expiresAt.getTime() <= Date.now()
                ? `Research grant ${input.id} expired: no requests left to spend.`
                : `Research grant ${input.id} is out of requests (${grant.maxRequests} of ${grant.maxRequests} spent).`,
              undefined,
              ISSUE_NEXT,
            ),
          );
        }

        const updated = rowToGrant(row);
        const host = (() => {
          try {
            return new URL(input.url).hostname.toLowerCase();
          } catch {
            return null;
          }
        })();
        yield* emitGrant("research.grant_use", {
          agentId: updated.agentId,
          handle: updated.handle,
          grantId: updated.id,
          urlHash: hashHex(input.url),
          host,
          method: input.method.trim().toUpperCase(),
          requestsRemaining: updated.maxRequests - updated.usedRequests,
          objectiveHash: updated.objectiveHash,
        });
        return { grant: updated, remaining: updated.maxRequests - updated.usedRequests };
      }),

    get: (id) => loadGrant(id),

    listByHandle: (handle) =>
      Effect.gen(function* () {
        const db = yield* dbOr;
        if (!db) return yield* mem.listByHandle(handle);
        const rows = yield* tryDb<ResearchGrantRow[]>(
          () =>
            db
              .select()
              .from(researchGrants)
              .where(eq(researchGrants.handle, handle))
              .orderBy(desc(researchGrants.createdAt))
              .limit(50),
          "Failed to list research grants",
        );
        return rows.map(rowToGrant);
      }),

    purgeExpired: () =>
      Effect.gen(function* () {
        const db = yield* dbOr;
        if (!db) return yield* mem.purgeExpired();
        const purged = yield* tryDb<ResearchGrantRow[]>(
          () =>
            db
              .delete(researchGrants)
              .where(lt(researchGrants.expiresAt, new Date()))
              .returning(),
          "Failed to purge research grants",
        );
        return purged.length;
      }),
  };
};

export const ResearchGrantLive = Layer.succeed(ResearchGrantService, makeMemoryGrants());
export const ResearchGrantNeonLive = Layer.succeed(
  ResearchGrantService,
  makeNeonGrants(),
);
