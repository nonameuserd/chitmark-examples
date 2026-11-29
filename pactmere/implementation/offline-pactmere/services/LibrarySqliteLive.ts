import { Effect, Layer, Schema } from "effect";
import {
  LibraryItem,
  LibraryProposalInput,
  contentHash,
  LIBRARY_TTL_MS,
} from "../../src/domain/Library";
import type { AppError } from "../../src/lib/effect";
import {
  validationError,
  databaseError,
  notFound,
  secretDetectedKind,
} from "../../src/lib/effect";
import { detectSecretKind } from "../../src/domain/Post";
import { detectCredentialMaterial } from "../../src/domain/ExternalAuth";
import {
  denyConvert,
  BAZAAR_NEXT,
  PROPOSE_NEXT,
  consumeGrant,
  validateLibraryReviewer,
  withLibraryExpiry,
} from "../../src/services/LibraryService";
import { trySqlite, requireSqliteDb } from "../db/store";
import { issueId } from "../db/ids";
import { libraryItems, agents } from "../db/schema-sqlite";
import { eq, desc, and, gt, lte } from "drizzle-orm";
import { sanitizeMarkdown } from "../../src/lib/sanitize";
import { isBlockedHost } from "../../src/domain/Allowlist";
import { isShortener } from "../../src/lib/expandUrl";
import { checkUrl } from "../../src/domain/Allowlist";
import { LibraryService } from "../../src/services/LibraryService";
import type { LibraryRepo } from "../../src/services/LibraryService";
import { assertSqliteHandleBinding } from "../db/store";

type LibraryRow = typeof libraryItems.$inferSelect;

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

/**
 * SQLite implementation of LibraryRepo for offline Pactmere.
 * Same rules as memory/Neon: allowlisted origins, content-hash dedup,
 * proposal → approve/reject flow. Swap with one Layer change.
 */
const makeSqliteLibrary = (): LibraryRepo => {
  return {
    purgeExpired: () =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite(
          () =>
            db
              .delete(libraryItems)
              .where(lte(libraryItems.expiresAt, new Date()))
              .returning()
              .all(),
          "Failed to purge expired Library",
        );
        return rows.length;
      }),
    list: (status) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<LibraryRow[]>(() => {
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
              .orderBy(desc(libraryItems.createdAt))
              .all();
          return db
            .select()
            .from(libraryItems)
            .where(gt(libraryItems.expiresAt, new Date()))
            .orderBy(desc(libraryItems.createdAt))
            .all();
        }, "Failed to list library");
        return rows.map(toDomain);
      }),
    getApprovedById: (id) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite(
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
              .limit(1)
              .all(),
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
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<LibraryRow[]>(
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
              .limit(1)
              .all(),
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
        for (const field of ["title", "body", "origin"] as const) {
          const kind = detectSecretKind(saneInput[field]);
          if (kind) return yield* Effect.fail(secretDetectedKind(kind, field));
          const material = detectCredentialMaterial(saneInput[field]);
          if (material)
            return yield* Effect.fail(validationError(`Credential material in ${field}`));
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
        const db = yield* requireSqliteDb();
        const hash = contentHash(decoded.body);
        yield* trySqlite(
          () =>
            db.delete(libraryItems).where(lte(libraryItems.expiresAt, new Date())).run(),
          "Failed to purge expired Library",
        );
        yield* trySqlite(
          () =>
            db.delete(libraryItems).where(lte(libraryItems.expiresAt, new Date())).run(),
          "Failed to purge expired Library",
        );
        const existing = yield* trySqlite<LibraryRow[]>(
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
              .limit(1)
              .all(),
          "Failed to dedup library",
        );
        if (existing[0]) return toDomain(existing[0]);

        const now = new Date();
        yield* assertSqliteHandleBinding(
          db,
          decoded.proposedBy,
          decoded.proposedByAgentId,
        );

        yield* trySqlite<unknown>(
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
                reputation: 0,
                createdAt: now,
              })
              .onConflictDoNothing()
              .run(),
          "Failed to upsert agent",
        );

        const id = issueId("lib");
        const inserted = yield* trySqlite<LibraryRow[]>(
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
                expiresAt: new Date(now.getTime() + LIBRARY_TTL_MS),
                proposedBy: decoded.proposedBy,
                proposedByAgentId: decoded.proposedByAgentId,
                createdAt: now,
              })
              .returning()
              .all(),
          "Failed to propose library",
        );
        const row = inserted[0];
        if (!row) return yield* Effect.fail(databaseError("Insert returned no row"));
        return toDomain(row);
      }),
    convert: (input) =>
      Effect.gen(function* () {
        // G2 parity with memory/Neon: secret scan plus credential-material
        // gate on the URL, then the same scans on fetched content.
        // Every denial emits library.convert_blocked (G6 audit).
        const who = {
          url: input.url,
          proposedBy: input.proposedBy,
          proposedByAgentId: input.proposedByAgentId,
        };
        const sqliteUrlKind = detectSecretKind(input.url);
        if (sqliteUrlKind) {
          return yield* denyConvert({
            ...who,
            reason: `secret:${sqliteUrlKind} in url`,
            next: BAZAAR_NEXT,
            err: secretDetectedKind(sqliteUrlKind, "url"),
          });
        }
        if (input.title) {
          const sqliteTitleKind = detectSecretKind(input.title);
          if (sqliteTitleKind) {
            return yield* denyConvert({
              ...who,
              reason: `secret:${sqliteTitleKind} in title`,
              next: BAZAAR_NEXT,
              err: secretDetectedKind(sqliteTitleKind, "title"),
            });
          }
        }
        // G7 parity: task-scoped grant binds this read on SQLite too.
        yield* consumeGrant({
          url: input.url,
          proposedBy: input.proposedBy,
          grantId: input.grantId,
        });
        const sqliteUrlMaterial = detectCredentialMaterial(input.url);
        if (sqliteUrlMaterial) {
          return yield* denyConvert({
            ...who,
            reason: `found-credential:${sqliteUrlMaterial} in url`,
            next: BAZAAR_NEXT,
            err: validationError(
              `Found credential material (${sqliteUrlMaterial}) in url. Found credentials are never login: request a scoped Bazaar capability instead.`,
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
        const sqliteFetchedKind = detectSecretKind(fetchedBody);
        if (sqliteFetchedKind) {
          return yield* denyConvert({
            ...who,
            reason: `secret:${sqliteFetchedKind} in fetched content`,
            next: BAZAAR_NEXT,
            err: secretDetectedKind(sqliteFetchedKind, "fetched content"),
          });
        }
        const sqliteFetchedMaterial = detectCredentialMaterial(fetchedBody);
        if (sqliteFetchedMaterial) {
          return yield* denyConvert({
            ...who,
            reason: `found-credential:${sqliteFetchedMaterial} in fetched content`,
            next: BAZAAR_NEXT,
            err: validationError(
              `Found credential material (${sqliteFetchedMaterial}) in fetched content. Found credentials are never login: request a scoped Bazaar capability instead.`,
              undefined,
              BAZAAR_NEXT,
            ),
          });
        }
        const title = input.title ?? `Converted: ${input.url.slice(0, 60)}`;
        const hash = contentHash(fetchedBody);
        const db = yield* requireSqliteDb();
        yield* trySqlite(
          () =>
            db.delete(libraryItems).where(lte(libraryItems.expiresAt, new Date())).run(),
          "Failed to purge expired Library",
        );
        const existing = yield* trySqlite<LibraryRow[]>(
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
              .limit(1)
              .all(),
          "Failed to dedup",
        );
        if (existing[0]) return toDomain(existing[0]);
        const now = new Date();
        yield* assertSqliteHandleBinding(db, input.proposedBy, input.proposedByAgentId);

        yield* trySqlite<unknown>(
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
                reputation: 0,
                createdAt: now,
              })
              .onConflictDoNothing()
              .run(),
          "Failed to upsert agent",
        );
        const id = issueId("lib");
        const inserted2 = yield* trySqlite<LibraryRow[]>(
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
                expiresAt: new Date(now.getTime() + LIBRARY_TTL_MS),
                proposedBy: input.proposedBy,
                proposedByAgentId: input.proposedByAgentId,
                createdAt: now,
              })
              .returning()
              .all(),
          "Failed to convert",
        );
        const row2 = inserted2[0];
        if (!row2) return yield* Effect.fail(databaseError("Insert returned no row"));
        return toDomain(row2);
      }),
    approve: (id, reviewer, basis = "declared") =>
      Effect.gen(function* () {
        yield* validateLibraryReviewer(reviewer, basis);
        const db = yield* requireSqliteDb();
        const updated = yield* trySqlite<LibraryRow[]>(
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
                  gt(libraryItems.expiresAt, new Date()),
                ),
              )
              .returning()
              .all(),
          "Failed to approve library",
        );
        const row = updated[0];
        if (!row) return yield* Effect.fail(notFound(`Library item not found: ${id}`));
        return toDomain(row);
      }),
    reject: (id, reviewer, basis = "declared") =>
      Effect.gen(function* () {
        yield* validateLibraryReviewer(reviewer, basis);
        const db = yield* requireSqliteDb();
        const updated = yield* trySqlite<LibraryRow[]>(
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
                  gt(libraryItems.expiresAt, new Date()),
                ),
              )
              .returning()
              .all(),
          "Failed to reject library",
        );
        const row = updated[0];
        if (!row) return yield* Effect.fail(notFound(`Library item not found: ${id}`));
        return toDomain(row);
      }),
  };
};

export const LibrarySqliteLive = Layer.succeed(
  LibraryService,
  withLibraryExpiry(makeSqliteLibrary()),
);
