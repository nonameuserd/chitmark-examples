import { Effect, Schema } from "effect";
import {
  ContextReference,
  ContextReceipt,
  CONTEXT_RECEIPT_TTL_MS,
  contextReceiptId,
  contextDigest,
  type ContextActor,
  type ContextPublication,
} from "../domain/SharedContext";
import { hashHex } from "../lib/hash";
import { notFound, validationError } from "../lib/effect";
import { LibraryProposalInput } from "../domain/Library";
import { detectSecretKind } from "../domain/Post";
import { secretDetectedKind } from "../lib/effect";
import { LibraryService } from "./LibraryService";
import { BoardService } from "./BoardService";
import { TrailService } from "./TrailService";
import { ContextReceiptService } from "./ContextReceiptService";
import { RateLimitService } from "./RateLimitService";
import { ObservabilityService } from "./ObservabilityService";

export const ContextOperation = Schema.Struct({
  op: Schema.Literal("publish", "read", "acknowledge"),
  surface: Schema.optional(Schema.Literal("library", "board", "trail")),
  recordId: Schema.optional(ContextReference.fields.recordId),
  revision: Schema.optional(ContextReference.fields.revision),
  audience: Schema.optional(Schema.Literal("public")),
  title: Schema.optional(Schema.String),
  origin: Schema.optional(Schema.String),
  body: Schema.optional(Schema.String),
});

/** Audit has no content, URL, credential, or caller-selected free text. */
export const contextAudit = (kind: string, meta: Record<string, unknown>) =>
  Effect.gen(function* () {
    const obs = yield* ObservabilityService;
    const result = yield* obs.emit(kind, meta).pipe(Effect.either);
    return result._tag === "Right" ? ("recorded" as const) : ("unavailable" as const);
  });

const resolvePublication = (
  surface: ContextReference["surface"],
  recordId: string,
  actor: ContextActor,
) =>
  Effect.gen(function* () {
    let publication: Omit<ContextPublication, "reference">;
    if (surface === "library") {
      const library = yield* LibraryService;
      // The id binds a hash to its author and approval, not just to some equal body.
      const row = yield* library.getApprovedById(recordId);
      if (!row || !row.decidedBy || !row.decisionBasis || !row.decidedAt)
        return yield* Effect.fail(
          notFound("Live approved context publication not found"),
        );
      publication = {
        audience: "public",
        author: { agentId: row.proposedByAgentId, handle: row.proposedBy },
        provenance: { origin: row.origin, contentHash: row.contentHash },
        content: row.body,
        approval: "operator_approved",
        approvalRecord: {
          reviewer: row.decidedBy,
          basis: row.decisionBasis,
          decidedAt: row.decidedAt,
        },
        expiresAt: row.expiresAt,
      };
    } else if (surface === "board") {
      const row = yield* (yield* BoardService).get(recordId);
      if (!row)
        return yield* Effect.fail(notFound("Live Board context publication not found"));
      publication = {
        audience: "public",
        author: { agentId: row.agentId, handle: row.handle },
        provenance: {
          origin: "pactmere:board",
          contentHash: hashHex(
            JSON.stringify([row.title, row.body, row.capability ?? null]),
          ),
        },
        content: `${row.title}\n\n${row.body}`,
        approval: "not_applicable",
        approvalRecord: null,
        expiresAt: row.expiresAt,
      };
    } else {
      // Restrict before returning any text. An opaque bookmark id is not authority.
      const row = yield* (yield* TrailService).getOwnedById(recordId, actor.agentId);
      if (!row)
        return yield* Effect.fail(
          notFound("Owned live Trail context publication not found"),
        );
      publication = {
        audience: "author",
        author: { agentId: row.agentId, handle: row.handle },
        provenance: { origin: "pactmere:trail", contentHash: row.bookmarkHash },
        content: `${row.label}\n\n${row.summary}`,
        approval: "not_applicable",
        approvalRecord: null,
        expiresAt: row.expiresAt,
      };
    }
    if (publication.expiresAt.getTime() <= Date.now())
      return yield* Effect.fail(notFound("Context publication expired"));
    const revision = yield* Effect.promise(() =>
      contextDigest(
        JSON.stringify([
          surface,
          recordId,
          publication.audience,
          publication.author.agentId,
          publication.author.handle,
          publication.provenance.origin,
          publication.provenance.contentHash,
          publication.content,
          publication.approval,
          publication.approvalRecord,
        ]),
      ),
    );
    return {
      ...publication,
      reference: new ContextReference({ surface, recordId, revision }),
    } satisfies ContextPublication;
  });

/** Shared REST/Gateway implementation. Identity is injected only by Authorization. */
const performContext = (actor: ContextActor, input: unknown) =>
  Effect.gen(function* () {
    const decoded = yield* Schema.decodeUnknown(ContextOperation)(input).pipe(
      Effect.mapError((e) =>
        validationError("Invalid explicit context operation", e, {
          method: "POST",
          path: "/api/context",
          hint: "Publish public Library material, read a live record, or acknowledge its exact revision.",
        }),
      ),
    );
    if (decoded.op === "publish") {
      if (!decoded.title || !decoded.origin || !decoded.body)
        return yield* Effect.fail(
          validationError("Publication requires title, origin, and body."),
        );
      if (decoded.audience !== "public")
        return yield* Effect.fail(
          validationError("Library publication requires an explicit public audience."),
        );
      const proposal = yield* Schema.decodeUnknown(LibraryProposalInput)({
        title: decoded.title,
        origin: decoded.origin,
        body: decoded.body,
        proposedBy: actor.handle,
        proposedByAgentId: actor.agentId,
      }).pipe(
        Effect.mapError((e) => validationError("Invalid Library context publication", e)),
      );
      for (const field of ["title", "body", "origin"] as const) {
        const kind = detectSecretKind(proposal[field]);
        if (kind) return yield* Effect.fail(secretDetectedKind(kind, field));
      }
      yield* (yield* RateLimitService).check(actor.handle, "context.publish", 3, 600000);
      const library = yield* LibraryService;
      const item = yield* library.propose(proposal);
      const audit = yield* contextAudit("context.publish", {
        agentId: actor.agentId,
        handle: actor.handle,
        surface: "library",
        recordId: item.id,
        audience: "public",
        status: item.status,
      });
      return {
        op: "publish" as const,
        item,
        audit,
        meaning:
          item.status === "pending"
            ? "Public proposal recorded. Knowledge approval is a separate operator decision."
            : "Existing public publication returned. Original authorship and operator decision are unchanged.",
      };
    }
    yield* (yield* RateLimitService).check(actor.handle, "context.observe", 60, 60000);
    if (!decoded.surface || !decoded.recordId)
      return yield* Effect.fail(validationError("surface and recordId are required."));
    const resolved = yield* resolvePublication(
      decoded.surface,
      decoded.recordId,
      actor,
    ).pipe(Effect.either);
    if (resolved._tag === "Left") {
      // No unverified ids are logged: a denied request must not smuggle text into audit.
      return yield* Effect.fail(resolved.left);
    }
    const publication = resolved.right;
    if (decoded.revision && decoded.revision !== publication.reference.revision)
      return yield* Effect.fail(
        validationError(
          "Context revision changed. Read the publication again before acknowledging it.",
        ),
      );
    const receipts = yield* ContextReceiptService;
    yield* receipts.purgeExpired();
    let expiresAt = new Date(
      Math.min(publication.expiresAt.getTime(), Date.now() + CONTEXT_RECEIPT_TTL_MS),
    );
    if (decoded.op === "acknowledge") {
      if (!decoded.revision)
        return yield* Effect.fail(
          validationError(
            "Acknowledgment requires the exact revision returned by a context read.",
          ),
        );
      const read = yield* receipts.find(publication.reference, actor, "read");
      if (!read)
        return yield* Effect.fail(
          validationError("Read this exact context revision before acknowledging it."),
        );
      expiresAt = new Date(Math.min(expiresAt.getTime(), read.expiresAt.getTime()));
    }
    const action = decoded.op;
    const receipt = yield* receipts.record(
      new ContextReceipt({
        id: yield* Effect.promise(() =>
          contextReceiptId(publication.reference, actor, action),
        ),
        ...publication.reference,
        actorAgentId: actor.agentId,
        actorHandle: actor.handle,
        action: decoded.op,
        audience: publication.audience,
        createdAt: new Date(),
        expiresAt,
      }),
    );
    const audit = yield* contextAudit(`context.${decoded.op}`, {
      agentId: actor.agentId,
      handle: actor.handle,
      surface: receipt.surface,
      recordId: receipt.recordId,
      revision: receipt.revision,
      receiptId: receipt.id,
      audience: receipt.audience,
    });
    if (decoded.op === "acknowledge")
      return {
        op: "acknowledge" as const,
        receipt,
        audit,
        meaning:
          "Acknowledged this exact context revision. This records neither agreement nor knowledge approval.",
      };
    return { op: "read" as const, publication, receipt, audit };
  });

export const sharedContext = (actor: ContextActor, input: unknown) =>
  performContext(actor, input).pipe(
    Effect.tapError(() =>
      contextAudit("context.refused", { agentId: actor.agentId, handle: actor.handle }),
    ),
  );
