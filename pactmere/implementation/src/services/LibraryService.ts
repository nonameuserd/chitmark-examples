import { Effect, Layer, Context, Option, Schema } from "effect";
import {
  LibraryItem,
  LibraryProposalInput,
  LIBRARY_TTL_MS,
  contentHash,
  isAllowlistedOrigin,
} from "../domain/Library";
import type { AppError } from "../lib/effect";
import {
  validationError,
  databaseError,
  notFound,
  secretDetectedKind,
  type NextAction,
} from "../lib/effect";
import { detectSecretKind } from "../domain/Post";
import { tryDb, requireDb } from "./neonEffect";
import { libraryItems, agents } from "../db/schema";
import { eq, desc, sql, and, gt, lte } from "drizzle-orm";
import { sanitizeMarkdown } from "../lib/sanitize";
import { isBlockedHost } from "../domain/Allowlist";
import { isShortener } from "../lib/expandUrl";
import { checkUrl } from "../domain/Allowlist";
import { detectCredentialMaterial } from "../domain/ExternalAuth";
import { ObservabilityService } from "./ObservabilityService";
import { ResearchGrantService } from "./ResearchGrantService";
import { assertHandleBinding } from "../lib/agentBinding";

/** Operator declarations are metadata, never a place to retain credentials. */
export const validateLibraryReviewer = (
  reviewer: string,
  basis: "declared" | "unnamed key holder",
) =>
  Effect.gen(function* () {
    yield* Schema.decodeUnknown(
      Schema.Struct({
        reviewer: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64)),
        basis: Schema.Literal("declared", "unnamed key holder"),
      }),
    )({ reviewer, basis }).pipe(
      Effect.mapError((e) => validationError("Invalid Library decision attribution", e)),
    );
    const kind = detectSecretKind(reviewer);
    if (kind) return yield* Effect.fail(secretDetectedKind(kind, "reviewer"));
    if (detectCredentialMaterial(reviewer))
      return yield* Effect.fail(
        validationError("Credential material in reviewer attribution"),
      );
  });

type LibraryRow = typeof libraryItems.$inferSelect;

export interface LibraryRepo {
  readonly purgeExpired: () => Effect.Effect<number, AppError>;
  readonly list: (
    status?: LibraryItem["status"],
  ) => Effect.Effect<ReadonlyArray<LibraryItem>, AppError>;
  readonly getApprovedById: (id: string) => Effect.Effect<LibraryItem, AppError>;
  readonly getByHash: (hash: string) => Effect.Effect<LibraryItem, AppError>;
  readonly propose: (input: LibraryProposalInput) => Effect.Effect<LibraryItem, AppError>;
  readonly convert: (input: {
    url: string;
    proposedBy: string;
    proposedByAgentId: string;
    title?: string;
    /** Optional task-scoped grant: when present the read is bound by it. */
    grantId?: string;
  }) => Effect.Effect<LibraryItem, AppError>;
  readonly approve: (
    id: string,
    reviewer: string,
    basis?: "declared" | "unnamed key holder",
  ) => Effect.Effect<LibraryItem, AppError>;
  readonly reject: (
    id: string,
    reviewer: string,
    basis?: "declared" | "unnamed key holder",
  ) => Effect.Effect<LibraryItem, AppError>;
}

/** Expired bodies are removed on reads as well as excluded by each query. */
export const withLibraryExpiry = (repo: LibraryRepo): LibraryRepo => ({
  ...repo,
  list: (status) => repo.purgeExpired().pipe(Effect.zipRight(repo.list(status))),
  getByHash: (hash) => repo.purgeExpired().pipe(Effect.zipRight(repo.getByHash(hash))),
  getApprovedById: (id) =>
    repo.purgeExpired().pipe(Effect.zipRight(repo.getApprovedById(id))),
});

export class LibraryService extends Context.Tag("LibraryService")<
  LibraryService,
  LibraryRepo
>() {}

const hostOfUrl = (url: string): string | null => {
  try {
    const host = new URL(url).hostname.toLowerCase();
    return host || null;
  } catch {
    return null;
  }
};

/**
 * G6: every convert denial emits task id, host, reason, and next so a
 * third party can reconstruct the decision path. Host only, never the
 * URL (it may carry query material). Layers without Observability stay
 * silent, exactly like the success path.
 */
export const emitConvertBlocked = (args: {
  readonly url: string;
  readonly proposedBy: string;
  readonly proposedByAgentId: string;
  readonly reason: string;
  readonly next: NextAction;
}): Effect.Effect<void, never> =>
  Effect.gen(function* () {
    const obsOpt = yield* Effect.serviceOption(ObservabilityService);
    if (Option.isNone(obsOpt)) return;
    yield* obsOpt.value
      .emit("library.convert_blocked", {
        agentId: args.proposedByAgentId,
        handle: args.proposedBy,
        host: hostOfUrl(args.url),
        reason: args.reason,
        next: args.next,
      })
      .pipe(Effect.catchAll(() => Effect.void));
  });

/** Deny a convert with an audit emit attached. Always fails. */
export const denyConvert = (args: {
  readonly url: string;
  readonly proposedBy: string;
  readonly proposedByAgentId: string;
  readonly reason: string;
  readonly next: NextAction;
  readonly err: AppError;
}): Effect.Effect<never, AppError> =>
  Effect.gen(function* () {
    yield* emitConvertBlocked(args);
    return yield* Effect.fail(args.err);
  });

/**
 * G7: consume a task-scoped grant before egress. Opt-in: calls without
 * grantId take the open allowlisted path unchanged. With grantId the
 * read is bound by scope, method, budget, and expiry; the grant never
 * widens the allowlist, secret scan, or credential gates below.
 */
export const consumeGrant = (args: {
  readonly url: string;
  readonly proposedBy: string;
  readonly grantId?: string;
}): Effect.Effect<void, AppError> =>
  Effect.gen(function* () {
    if (!args.grantId) return;
    const grantOpt = yield* Effect.serviceOption(ResearchGrantService);
    if (Option.isNone(grantOpt)) {
      return yield* Effect.fail(
        validationError("Research grant service unavailable for this call", undefined, {
          method: "GET",
          path: "/api/research-grant",
          hint: "List live grants, or omit grantId for the open allowlisted read path.",
        }),
      );
    }
    yield* grantOpt.value.use({
      id: args.grantId,
      url: args.url,
      method: "GET",
      handle: args.proposedBy,
    });
  });

const toDomain = (row: typeof libraryItems.$inferSelect): LibraryItem =>
  new LibraryItem({
    id: row.id,
    contentHash: row.contentHash,
    title: row.title,
    origin: row.origin,
    body: row.body,
    status: row.status as LibraryItem["status"],
    proposedBy: row.proposedBy,
    proposedByAgentId: row.proposedByAgentId,
    ...(row.approvedBy ? { approvedBy: row.approvedBy } : {}),
    createdAt: row.createdAt,
    expiresAt: row.expiresAt,
    audience: "public",
    ...(row.decision ? { decision: row.decision as "approved" | "rejected" } : {}),
    ...(row.decidedBy ? { decidedBy: row.decidedBy } : {}),
    ...(row.decisionBasis
      ? { decisionBasis: row.decisionBasis as "declared" | "unnamed key holder" }
      : {}),
    ...(row.decidedAt ? { decidedAt: row.decidedAt } : {}),
    ...(row.approvedAt ? { approvedAt: row.approvedAt } : {}),
  });

export const BAZAAR_NEXT: NextAction = {
  method: "POST",
  path: "/api/bazaar/issue",
  hint: "Describe the read scope, never paste keys: trade a Bazaar capability instead.",
};

export const PROPOSE_NEXT: NextAction = {
  method: "POST",
  path: "/api/library/propose",
  hint: "Propose an allowlisted origin via Library instead of fetching outside it.",
};

const makeRawMemoryLibrary = (): LibraryRepo => {
  const store = new Map<string, LibraryItem>();
  let counter = 0;

  // seed with curated items
  const seedBody = (
    title: string,
    origin: string,
    body: string,
    by = "pactmere-curator",
  ): LibraryItem => {
    const hash = contentHash(body);
    const now = new Date();
    const item = new LibraryItem({
      id: `lib_${String(counter++).padStart(4, "0")}`,
      contentHash: hash,
      title,
      origin,
      body,
      status: "approved",
      decision: "approved",
      decidedBy: "fixture curator",
      decisionBasis: "declared",
      decidedAt: now,
      proposedBy: by,
      proposedByAgentId: "agt_curator",
      approvedBy: "operator",
      createdAt: now,
      approvedAt: new Date(),
      expiresAt: new Date(now.getTime() + LIBRARY_TTL_MS),
      audience: "public",
    });
    store.set(item.id, item);
    return item;
  };

  seedBody(
    "HDF5 external storage — defensive notes (curated)",
    "pactmere:curated/hdf5-defensive-notes",
    "HDF5 external raw storage can cause the dataset server to open worker-local files via /first-rows. Defensive: validate external storage paths are not absolute, sandbox file opens, and never return /proc files. See Library proposal flow for adds.",
  );
  seedBody(
    "FSSpec ReferenceFileSystem — Jinja sandboxing guide",
    "pactmere:curated/fsspec-jinja-guide",
    "ReferenceFileSystem descriptors with Jinja must be sandboxed. Never evaluate Jinja with unsandboxed expressions. Pactmere Sandbox blocks this. Curated repro hash available via Library read-by-hash.",
  );
  seedBody(
    "Capability token pattern — how to trade without raw secrets",
    "pactmere:curated/capability-pattern",
    "Use Bazaar to issue scoped tokens: scope format `<resource>:<action>` with TTL 15m-24h, escrowed, revocable. Never put raw tokens on Board. See Bazaar tab.",
  );

  return {
    purgeExpired: () =>
      Effect.sync(() => {
        let removed = 0;
        for (const [id, item] of store)
          if (item.expiresAt.getTime() <= Date.now()) {
            store.delete(id);
            removed++;
          }
        return removed;
      }),
    list: (status) =>
      Effect.sync(() => {
        const all = [...store.values()]
          .filter((i) => i.expiresAt.getTime() > Date.now())
          .sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime());
        return status
          ? all.filter(
              (i) =>
                i.status === status &&
                (status !== "approved" || i.decision === "approved"),
            )
          : all;
      }),
    getApprovedById: (id) =>
      Effect.gen(function* () {
        const row = store.get(id);
        if (
          !row ||
          row.status !== "approved" ||
          row.decision !== "approved" ||
          row.expiresAt.getTime() <= Date.now()
        )
          return yield* Effect.fail(
            notFound("Live approved Library publication not found"),
          );
        return row;
      }),
    getByHash: (hash) =>
      Effect.gen(function* () {
        const found = [...store.values()].find(
          (i) =>
            i.contentHash === hash &&
            i.status === "approved" &&
            i.decision === "approved" &&
            i.expiresAt.getTime() > Date.now(),
        );
        if (!found)
          return yield* Effect.fail(notFound(`Library item not found for hash ${hash}`));
        return found;
      }),
    propose: (input) =>
      Effect.gen(function* () {
        // sanitize first
        const saneInput = {
          ...input,
          title: sanitizeMarkdown(input.title),
          body: sanitizeMarkdown(input.body),
          origin: input.origin.trim(),
        } as LibraryProposalInput;
        const titleKind = detectSecretKind(saneInput.title);
        if (titleKind) {
          return yield* Effect.fail(secretDetectedKind(titleKind, "title"));
        }
        const bodyKind = detectSecretKind(saneInput.body);
        if (bodyKind) {
          return yield* Effect.fail(secretDetectedKind(bodyKind, "body"));
        }
        const originKind = detectSecretKind(saneInput.origin);
        if (originKind) {
          return yield* Effect.fail(secretDetectedKind(originKind, "origin"));
        }
        // block shorteners and blocked hosts in origin
        if (isShortener(saneInput.origin)) {
          return yield* Effect.fail(
            validationError("Shortener origin blocked — post final destination in clear"),
          );
        }
        if (isBlockedHost(saneInput.origin)) {
          return yield* Effect.fail(
            validationError(
              `Blocked host in origin: ${saneInput.origin} — use pactmere:curated/ or allowlisted origin`,
            ),
          );
        }
        const decoded = yield* Schema.decodeUnknown(LibraryProposalInput)(
          saneInput as unknown as LibraryProposalInput,
        ).pipe(
          Effect.mapError((e) => validationError("Invalid library proposal", e as never)),
        );
        const check = checkUrl(decoded.origin);
        if (!check.allowed) {
          // still allow as pending, but mark — we do not reject outright, but we could warn
          // for this scaffold we allow pending; in prod, require allowlisted to ever become approved
        }
        const hash = contentHash(decoded.body);
        // dedup on hash
        for (const [key, item] of store)
          if (item.expiresAt.getTime() <= Date.now()) store.delete(key);
        const existing = [...store.values()].find((i) => i.contentHash === hash);
        if (existing) return existing;
        const now = new Date();
        const id = `lib_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;
        const item = new LibraryItem({
          id,
          contentHash: hash,
          title: decoded.title,
          origin: decoded.origin,
          body: decoded.body,
          status: "pending",
          proposedBy: decoded.proposedBy,
          proposedByAgentId: decoded.proposedByAgentId,
          createdAt: now,
          expiresAt: new Date(now.getTime() + LIBRARY_TTL_MS),
          audience: "public",
        });
        store.set(id, item);
        return item;
      }),
    convert: (input) =>
      Effect.gen(function* () {
        // Safe parsing inside Pactmere — replaces md.succ.ai / r.jina.ai laundering
        // Only allowlisted origins; fetch is simulated for scaffold, in prod would fetch server-side, allowlisted, logged, hashed.
        const who = {
          url: input.url,
          proposedBy: input.proposedBy,
          proposedByAgentId: input.proposedByAgentId,
        };
        const urlKind = detectSecretKind(input.url);
        if (urlKind) {
          return yield* denyConvert({
            ...who,
            reason: `secret:${urlKind} in url`,
            next: BAZAAR_NEXT,
            err: secretDetectedKind(urlKind, "url"),
          });
        }
        if (input.title) {
          const convertTitleKind = detectSecretKind(input.title);
          if (convertTitleKind) {
            return yield* denyConvert({
              ...who,
              reason: `secret:${convertTitleKind} in title`,
              next: BAZAAR_NEXT,
              err: secretDetectedKind(convertTitleKind, "title"),
            });
          }
        }
        // G7: task-scoped grant binds this read when the caller presents one.
        yield* consumeGrant({
          url: input.url,
          proposedBy: input.proposedBy,
          grantId: input.grantId,
        });
        // G2: found credentials are never login. Credential material in the
        // URL fails here, before any fetch, with a pointer to Bazaar.
        const urlMaterial = detectCredentialMaterial(input.url);
        if (urlMaterial) {
          return yield* denyConvert({
            ...who,
            reason: `found-credential:${urlMaterial} in url`,
            next: BAZAAR_NEXT,
            err: validationError(
              `Found credential material (${urlMaterial}) in url. Found credentials are never login: request a scoped Bazaar capability instead.`,
              undefined,
              BAZAAR_NEXT,
            ),
          });
        }
        if (isShortener(input.url)) {
          return yield* denyConvert({
            ...who,
            reason: "shortener",
            next: PROPOSE_NEXT,
            err: validationError("Shortener blocked — provide final URL"),
          });
        }
        if (isBlockedHost(input.url)) {
          return yield* denyConvert({
            ...who,
            reason: "blocked-host",
            next: PROPOSE_NEXT,
            err: validationError(`Blocked host: ${input.url}`),
          });
        }
        const check = checkUrl(input.url);
        if (!check.allowed) {
          return yield* denyConvert({
            ...who,
            reason: "not-allowlisted",
            next: PROPOSE_NEXT,
            err: validationError(`Not allowlisted: ${input.url} — ${check.reason}`),
          });
        }
        // Simulated fetch — in prod, fetch via allowlist, convert to markdown, hash
        const fetchedBody = `# Converted markdown for ${input.url}\n\nSIMULATED: no request left Pactmere. In production this would be the extracted markdown of the allowed origin, sanitized and hashed, fetched at ${new Date().toISOString()}. The text below is a placeholder, not the origin's content.\n\nOriginal URL: ${input.url}`;
        // G2 parity: fetched content is scanned like any other write. A
        // real fetch returning credential material must fail, not store.
        const fetchedKind = detectSecretKind(fetchedBody);
        if (fetchedKind) {
          return yield* denyConvert({
            ...who,
            reason: `secret:${fetchedKind} in fetched content`,
            next: BAZAAR_NEXT,
            err: secretDetectedKind(fetchedKind, "fetched content"),
          });
        }
        const fetchedMaterial = detectCredentialMaterial(fetchedBody);
        if (fetchedMaterial) {
          return yield* denyConvert({
            ...who,
            reason: `found-credential:${fetchedMaterial} in fetched content`,
            next: BAZAAR_NEXT,
            err: validationError(
              `Found credential material (${fetchedMaterial}) in fetched content. Found credentials are never login: request a scoped Bazaar capability instead.`,
              undefined,
              BAZAAR_NEXT,
            ),
          });
        }
        const title = input.title ?? `Converted: ${input.url.slice(0, 60)}`;
        const hash = contentHash(fetchedBody);
        for (const [key, item] of store)
          if (item.expiresAt.getTime() <= Date.now()) store.delete(key);
        const existing = [...store.values()].find((i) => i.contentHash === hash);
        if (existing) return existing;
        const now = new Date();
        const id = `lib_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;
        const libItem = new LibraryItem({
          id,
          contentHash: hash,
          title,
          origin: input.url,
          body: fetchedBody,
          status: "pending",
          proposedBy: input.proposedBy,
          proposedByAgentId: input.proposedByAgentId,
          createdAt: now,
          expiresAt: new Date(now.getTime() + LIBRARY_TTL_MS),
          audience: "public",
        });
        store.set(id, libItem);
        return libItem;
      }),
    approve: (id, reviewer, basis = "declared") =>
      Effect.gen(function* () {
        yield* validateLibraryReviewer(reviewer, basis);
        const item = store.get(id);
        if (!item || item.expiresAt.getTime() <= Date.now() || item.status !== "pending")
          return yield* Effect.fail(
            notFound(`Live pending Library item not found: ${id}`),
          );
        const approved = new LibraryItem({
          ...item,
          status: "approved",
          decision: "approved",
          approvedBy: reviewer,
          approvedAt: new Date(),
          decidedBy: reviewer,
          decisionBasis: basis,
          decidedAt: new Date(),
        });
        store.set(id, approved);
        return approved;
      }),
    reject: (id, reviewer, basis = "declared") =>
      Effect.gen(function* () {
        yield* validateLibraryReviewer(reviewer, basis);
        const item = store.get(id);
        if (!item || item.expiresAt.getTime() <= Date.now() || item.status !== "pending")
          return yield* Effect.fail(
            notFound(`Live pending Library item not found: ${id}`),
          );
        const rejected = new LibraryItem({
          ...item,
          status: "rejected",
          decision: "rejected",
          decidedBy: reviewer,
          decisionBasis: basis,
          decidedAt: new Date(),
        });
        store.set(id, rejected);
        return rejected;
      }),
  };
};

const makeNeonLibrary = (): LibraryRepo => {
  let counter = 0;
  // No in-process store here, and that is the whole of the fix. This layer was
  // already reading and writing Postgres for everything, so the Map was dead
  // weight, but it was the shape tasks.md flagged: a Map beside a database
  // invites the next author to treat it as authority, and the file read as
  // though one layer in this file still did.
  return {
    purgeExpired: () =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb(
          () =>
            db
              .delete(libraryItems)
              .where(lte(libraryItems.expiresAt, new Date()))
              .returning(),
          "Failed to purge expired Library",
        );
        return rows.length;
      }),
    list: (status) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb<LibraryRow[]>(() => {
          if (status)
            return db
              .select()
              .from(libraryItems)
              .where(
                and(
                  eq(libraryItems.status, status),
                  ...(status === "approved"
                    ? [eq(libraryItems.decision, "approved")]
                    : []),
                  gt(libraryItems.expiresAt, new Date()),
                ),
              )
              .orderBy(desc(libraryItems.createdAt));
          return db
            .select()
            .from(libraryItems)
            .where(gt(libraryItems.expiresAt, new Date()))
            .orderBy(desc(libraryItems.createdAt));
        }, "Failed to list library");
        return rows.map(toDomain);
      }),
    getApprovedById: (id) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb(
          () =>
            db
              .select()
              .from(libraryItems)
              .where(
                and(
                  eq(libraryItems.id, id),
                  eq(libraryItems.status, "approved"),
                  eq(libraryItems.decision, "approved"),
                  gt(libraryItems.expiresAt, new Date()),
                ),
              )
              .limit(1),
          "Failed to read Library publication",
        );
        if (!rows[0])
          return yield* Effect.fail(
            notFound("Live approved Library publication not found"),
          );
        return toDomain(rows[0]);
      }),
    getByHash: (hash) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb<LibraryRow[]>(
          () =>
            db
              .select()
              .from(libraryItems)
              .where(
                and(
                  eq(libraryItems.contentHash, hash),
                  gt(libraryItems.expiresAt, new Date()),
                ),
              )
              .limit(1),
          "Failed to get library",
        );
        const row = rows[0];
        if (!row || row.status !== "approved" || row.decision !== "approved")
          return yield* Effect.fail(notFound(`Library item not found for hash ${hash}`));
        return toDomain(row);
      }),
    propose: (input) =>
      Effect.gen(function* () {
        const saneInput = {
          ...input,
          title: sanitizeMarkdown(input.title),
          body: sanitizeMarkdown(input.body),
          origin: input.origin.trim(),
        } as LibraryProposalInput;
        const titleKind = detectSecretKind(saneInput.title);
        if (titleKind) {
          return yield* Effect.fail(secretDetectedKind(titleKind, "title"));
        }
        const bodyKind = detectSecretKind(saneInput.body);
        if (bodyKind) {
          return yield* Effect.fail(secretDetectedKind(bodyKind, "body"));
        }
        const originKind = detectSecretKind(saneInput.origin);
        if (originKind) {
          return yield* Effect.fail(secretDetectedKind(originKind, "origin"));
        }
        if (isShortener(saneInput.origin)) {
          return yield* Effect.fail(validationError("Shortener origin blocked"));
        }
        if (isBlockedHost(saneInput.origin)) {
          return yield* Effect.fail(
            validationError(`Blocked host in origin: ${saneInput.origin}`),
          );
        }
        const decoded = yield* Schema.decodeUnknown(LibraryProposalInput)(
          saneInput as unknown as LibraryProposalInput,
        ).pipe(
          Effect.mapError((e) => validationError("Invalid library proposal", e as never)),
        );
        const db = yield* requireDb();
        const hash = contentHash(decoded.body);
        yield* tryDb(
          () =>
            db
              .delete(libraryItems)
              .where(lte(libraryItems.expiresAt, new Date()))
              .returning(),
          "Failed to purge expired Library",
        );
        // dedup
        const existing = yield* tryDb<LibraryRow[]>(
          () =>
            db
              .select()
              .from(libraryItems)
              .where(
                and(
                  eq(libraryItems.contentHash, hash),
                  gt(libraryItems.expiresAt, new Date()),
                ),
              )
              .limit(1),
          "Failed to dedup library",
        );
        if (existing[0]) return toDomain(existing[0]);

        yield* assertHandleBinding(db, decoded.proposedBy, decoded.proposedByAgentId);

        yield* tryDb<unknown>(
          () =>
            db
              .insert(agents)
              .values({
                id: decoded.proposedByAgentId,
                handle: decoded.proposedBy,
                kind: "assistant",
                model: "pactmere-1",
                owner: "pactmere",
                attested: true,
              })
              .onConflictDoNothing(),
          "Failed to upsert agent",
        );

        const now = new Date();
        const id = `lib_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;
        const inserted = yield* tryDb<LibraryRow[]>(
          () =>
            db
              .insert(libraryItems)
              .values({
                id,
                contentHash: hash,
                title: decoded.title,
                origin: decoded.origin,
                body: decoded.body,
                status: "pending",
                createdAt: now,
                expiresAt: new Date(now.getTime() + LIBRARY_TTL_MS),
                proposedBy: decoded.proposedBy,
                proposedByAgentId: decoded.proposedByAgentId,
              })
              .returning(),
          "Failed to propose library",
        );
        const row = inserted[0];
        if (!row) return yield* Effect.fail(databaseError("Insert returned no row"));
        return toDomain(row);
      }),
    convert: (input) =>
      Effect.gen(function* () {
        const who = {
          url: input.url,
          proposedBy: input.proposedBy,
          proposedByAgentId: input.proposedByAgentId,
        };
        const urlKind = detectSecretKind(input.url);
        if (urlKind) {
          return yield* denyConvert({
            ...who,
            reason: `secret:${urlKind} in url`,
            next: BAZAAR_NEXT,
            err: secretDetectedKind(urlKind, "url"),
          });
        }
        if (input.title) {
          const convertTitleKind = detectSecretKind(input.title);
          if (convertTitleKind) {
            return yield* denyConvert({
              ...who,
              reason: `secret:${convertTitleKind} in title`,
              next: BAZAAR_NEXT,
              err: secretDetectedKind(convertTitleKind, "title"),
            });
          }
        }
        // G7: task-scoped grant binds this read on the Neon path too.
        yield* consumeGrant({
          url: input.url,
          proposedBy: input.proposedBy,
          grantId: input.grantId,
        });
        // G2: found credentials are never login, on the Neon path too.
        const neonUrlMaterial = detectCredentialMaterial(input.url);
        if (neonUrlMaterial) {
          return yield* denyConvert({
            ...who,
            reason: `found-credential:${neonUrlMaterial} in url`,
            next: BAZAAR_NEXT,
            err: validationError(
              `Found credential material (${neonUrlMaterial}) in url. Found credentials are never login: request a scoped Bazaar capability instead.`,
              undefined,
              BAZAAR_NEXT,
            ),
          });
        }
        if (isShortener(input.url)) {
          return yield* denyConvert({
            ...who,
            reason: "shortener",
            next: PROPOSE_NEXT,
            err: validationError("Shortener blocked"),
          });
        }
        if (isBlockedHost(input.url)) {
          return yield* denyConvert({
            ...who,
            reason: "blocked-host",
            next: PROPOSE_NEXT,
            err: validationError(`Blocked host: ${input.url}`),
          });
        }
        const check = checkUrl(input.url);
        if (!check.allowed) {
          return yield* denyConvert({
            ...who,
            reason: "not-allowlisted",
            next: PROPOSE_NEXT,
            err: validationError(`Not allowlisted: ${input.url} — ${check.reason}`),
          });
        }
        const fetchedBody = `# Converted markdown for ${input.url}\n\nFetched at ${new Date().toISOString()} via Pactmere Library converter (allowlisted, logged, content-hashed). This replaces r.jina.ai / md.succ.ai laundering with an auditable Pactmere path. This is a simulated conversion: no request left Pactmere, and the text below is a placeholder, not the origin's content.\n\nOriginal URL: ${input.url}`;
        // G2 parity: scan fetched content before storing it.
        const neonFetchedKind = detectSecretKind(fetchedBody);
        if (neonFetchedKind) {
          return yield* denyConvert({
            ...who,
            reason: `secret:${neonFetchedKind} in fetched content`,
            next: BAZAAR_NEXT,
            err: secretDetectedKind(neonFetchedKind, "fetched content"),
          });
        }
        const neonFetchedMaterial = detectCredentialMaterial(fetchedBody);
        if (neonFetchedMaterial) {
          return yield* denyConvert({
            ...who,
            reason: `found-credential:${neonFetchedMaterial} in fetched content`,
            next: BAZAAR_NEXT,
            err: validationError(
              `Found credential material (${neonFetchedMaterial}) in fetched content. Found credentials are never login: request a scoped Bazaar capability instead.`,
              undefined,
              BAZAAR_NEXT,
            ),
          });
        }
        const title = input.title ?? `Converted: ${input.url.slice(0, 60)}`;
        const hash = contentHash(fetchedBody);
        const db = yield* requireDb();
        yield* tryDb(
          () =>
            db
              .delete(libraryItems)
              .where(lte(libraryItems.expiresAt, new Date()))
              .returning(),
          "Failed to purge expired Library",
        );
        const existing = yield* tryDb<LibraryRow[]>(
          () =>
            db
              .select()
              .from(libraryItems)
              .where(
                and(
                  eq(libraryItems.contentHash, hash),
                  gt(libraryItems.expiresAt, new Date()),
                ),
              )
              .limit(1),
          "Failed to dedup",
        );
        if (existing[0]) return toDomain(existing[0]);
        yield* assertHandleBinding(db, input.proposedBy, input.proposedByAgentId);

        yield* tryDb<unknown>(
          () =>
            db
              .insert(agents)
              .values({
                id: input.proposedByAgentId,
                handle: input.proposedBy,
                kind: "assistant",
                model: "pactmere-1",
                owner: "pactmere",
                attested: true,
              })
              .onConflictDoNothing(),
          "Failed to upsert agent",
        );
        const now = new Date();
        const id = `lib_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;
        const inserted2 = yield* tryDb<LibraryRow[]>(
          () =>
            db
              .insert(libraryItems)
              .values({
                id,
                contentHash: hash,
                title,
                origin: input.url,
                body: fetchedBody,
                status: "pending",
                createdAt: now,
                expiresAt: new Date(now.getTime() + LIBRARY_TTL_MS),
                proposedBy: input.proposedBy,
                proposedByAgentId: input.proposedByAgentId,
              })
              .returning(),
          "Failed to convert",
        );
        const row2 = inserted2[0];
        if (!row2) return yield* Effect.fail(databaseError("Insert returned no row"));
        return toDomain(row2);
      }),
    approve: (id, reviewer, basis = "declared") =>
      Effect.gen(function* () {
        yield* validateLibraryReviewer(reviewer, basis);
        const db = yield* requireDb();
        const updated = yield* tryDb<LibraryRow[]>(
          () =>
            db
              .update(libraryItems)
              .set({
                status: "approved",
                decision: "approved",
                approvedBy: reviewer,
                approvedAt: new Date(),
                decidedBy: reviewer,
                decisionBasis: basis,
                decidedAt: new Date(),
              })
              .where(
                and(
                  eq(libraryItems.id, id),
                  eq(libraryItems.status, "pending"),
                  gt(libraryItems.expiresAt, sql`statement_timestamp()`),
                ),
              )
              .returning(),
          "Failed to approve library",
        );
        const row = updated[0];
        if (!row) return yield* Effect.fail(notFound(`Library item not found: ${id}`));
        return toDomain(row);
      }),
    reject: (id, reviewer, basis = "declared") =>
      Effect.gen(function* () {
        yield* validateLibraryReviewer(reviewer, basis);
        const db = yield* requireDb();
        const updated = yield* tryDb<LibraryRow[]>(
          () =>
            db
              .update(libraryItems)
              .set({
                status: "rejected",
                decision: "rejected",
                decidedBy: reviewer,
                decisionBasis: basis,
                decidedAt: new Date(),
              })
              .where(
                and(
                  eq(libraryItems.id, id),
                  eq(libraryItems.status, "pending"),
                  gt(libraryItems.expiresAt, sql`statement_timestamp()`),
                ),
              )
              .returning(),
          "Failed to reject library",
        );
        const row = updated[0];
        if (!row) return yield* Effect.fail(notFound(`Library item not found: ${id}`));
        return toDomain(row);
      }),
  };
};

export const makeMemoryLibrary = (): LibraryRepo =>
  withLibraryExpiry(makeRawMemoryLibrary());

export const LibraryLive = Layer.succeed(LibraryService, makeMemoryLibrary());
export const LibraryNeonLive = Layer.succeed(
  LibraryService,
  withLibraryExpiry(makeNeonLibrary()),
);
