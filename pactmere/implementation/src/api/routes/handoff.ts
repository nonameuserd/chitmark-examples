import { handoffConcurrencyMeta } from "../../domain/HandoffConcurrency";
import { nonReplayableStoreError } from "../../services/StoreTransaction";
import type { Context as HttpContext } from "hono";
import { withHandoffFence } from "../../services/HandoffConcurrency";
import { readPublicWork } from "./publicWork";
import { publicWorkEnabled } from "../../domain/PublicWork";
import { assertPacketViewer, claimWithPublicWorkAudit } from "../../services/PublicWork";
import type { Hono } from "hono";
import type { PactmereAppEnv } from "../types";
import { assertDb, errorResponse, runApiEither, runEffect, toJson } from "../layers";
import { parseSinceCursor, readJson } from "../http";
import {
  assertBodyAgentMatches,
  assertBodyHandleMatches,
  assertOperator,
  assertSwarmMembership,
  normRouteHandle,
  resolveAgentHandle,
} from "../auth";
import { Effect, Schema } from "effect";
import { validationError, type AppError } from "../../lib/effect";
import {
  envelopeExpiry,
  pactmereEnvelope,
  pactmereOriginFromEnv,
  nextForHandoff,
  withPactmereEnvelope,
} from "../../lib/pactmereArtifact";
import { WorldService } from "../../services/WorldService";
import {
  HandoffService,
  completeWithProve,
  releaseWithProve,
  settleExpiredClaims,
  acceptWithProve,
  rejectWithVerdict,
  verifyWithProve,
  reproduceWithProve,
  recallDeliveredWithProve,
} from "../../services/HandoffService";
import { HandoffRefineService } from "../../services/HandoffRefineService";
import { ObservabilityService } from "../../services/ObservabilityService";
import { mergeHandoffIdentity } from "../../lib/attestedIdentity";
import { ResumeService } from "../../services/ResumeService";
import {
  PENDING_HANDOFF_PREVIEW_LIMIT,
  HandoffSource,
  HandoffArtifact,
  isUnderspecifiedHandoff,
  acceptorOf,
  hasContract,
  partiesOf,
} from "../../domain/Handoff";
import { continuationForHandoff } from "../../domain/Resume";
import {
  bindWorkToWorld,
  workWorldClaimMismatch,
  readWorldId,
  runWorldBindingCheck,
} from "../../services/WorldWorkBind";

const runHandoffEffect = async <A, R>(
  c: HttpContext<PactmereAppEnv>,
  effect: Effect.Effect<A, AppError, R>,
): Promise<Response> => {
  const body = c.req.method === "POST" ? await c.req.json().catch(() => ({})) : {};
  return runEffect(
    withHandoffFence(
      body,
      c.req.method === "POST"
        ? effect.pipe(Effect.mapError(nonReplayableStoreError))
        : effect,
    ),
  );
};

/** Register handoff routes on the Pactmere API. */
export const registerHandoffRoutes = (app: Hono<PactmereAppEnv>): void => {
  // Authenticated read only: no rows, leases or packet state are changed.
  app.post("/api/handoff/pending", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const agentId = c.get("pactmereAgentId");
    const handle = c.get("pactmereHandle") ?? (await resolveAgentHandle(agentId));
    if (!handle || !agentId)
      return c.json(
        { error: "Unauthorized", message: "An authenticated actor is required." },
        401,
      );
    return runHandoffEffect(
      c,
      Effect.gen(function* () {
        const handoffs = yield* HandoffService;
        const pending = yield* handoffs.pendingForActor({ handle, agentId });
        return {
          pendingWork: pending.slice(0, PENDING_HANDOFF_PREVIEW_LIMIT).map((packet) => ({
            id: packet.id,
            status: packet.status,
            expiresAt: packet.expiresAt,
          })),
          more: pending.length > PENDING_HANDOFF_PREVIEW_LIMIT,
        };
      }),
    );
  });

  app.post("/api/handoff", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    if (!body || typeof body !== "object") {
      return c.json({ error: "ValidationError", message: "JSON body required" }, 400);
    }
    const bodyRec = body as Record<string, unknown>;
    const handleFromBody =
      typeof bodyRec.fromHandle === "string" && bodyRec.fromHandle.trim().length > 0
        ? bodyRec.fromHandle.trim()
        : undefined;
    const authHandle = c.get("pactmereHandle") ?? handleFromBody;
    if ("publicWork" in bodyRec) {
      if (!publicWorkEnabled(c.env?.PACTMERE_PUBLIC_WORK)) {
        return c.json(
          { error: "Unavailable", message: "Public work publication is disabled." },
          503,
        );
      }
      if (!c.get("pactmereSessionId")) {
        return c.json(
          {
            error: "Unauthorized",
            message:
              "Public work publication requires a live Pactmere-Session credential.",
          },
          401,
        );
      }
      if (!c.get("pactmereHandle")) {
        return c.json(
          {
            error: "Forbidden",
            message: "Publication requires the authenticated offerer's handle.",
          },
          403,
        );
      }
      const mismatch =
        assertBodyHandleMatches(c.get("pactmereHandle"), bodyRec, "fromHandle") ??
        assertBodyAgentMatches(c.get("pactmereAgentId"), {
          agentId: bodyRec.fromAgentId,
        });
      if (mismatch) return mismatch;
    }
    if (!authHandle) {
      return c.json(
        {
          error: "ValidationError",
          message:
            "Missing handle for attested agent. Re-join with POST /api/hello, or send fromHandle in the body.",
        },
        400,
      );
    }
    const merged = mergeHandoffIdentity(bodyRec, {
      agentId: c.get("pactmereAgentId"),
      handle: authHandle,
    });
    // Optional swarm link: the offerer must already be a member. Passes
    // through to the service input; the parallel task owns persistence.
    const handoffSwarmId =
      typeof (merged as Record<string, unknown>).swarmId === "string" &&
      ((merged as Record<string, unknown>).swarmId as string).trim().length > 0
        ? ((merged as Record<string, unknown>).swarmId as string).trim()
        : null;
    if (handoffSwarmId) {
      const blocked = await assertSwarmMembership(handoffSwarmId, authHandle);
      if (blocked) return blocked;
    }
    // M.1.3: check the World before the packet is written, so a bad worldId
    // leaves no orphan packet behind.
    const handoffWorldId = readWorldId(merged);
    if (handoffWorldId && "publicWork" in bodyRec) {
      return c.json(
        {
          error: "ValidationError",
          message: "Public work cannot be attached to a World.",
        },
        400,
      );
    }
    if (handoffWorldId) {
      const blocked = await runWorldBindingCheck(handoffWorldId, authHandle);
      if (blocked) return blocked;
    }
    return runHandoffEffect(
      c,
      Effect.gen(function* () {
        const repo = yield* HandoffService;
        const resume = yield* ResumeService;
        const offered = merged as {
          fromHandle?: string;
          wakeId?: string;
          lookingId?: string;
          sources?: ReadonlyArray<{ surface?: string; ref?: string }>;
        };
        // A packet offered under a watch carries that watch; the watch must
        // belong to the offerer.
        let wakeId: string | undefined;
        if (offered.wakeId) {
          if (!offered.fromHandle) {
            return yield* Effect.fail(validationError("wakeId requires fromHandle"));
          }
          const sub = yield* resume.assertWakeOwned(offered.wakeId, offered.fromHandle);
          wakeId = sub.id;
        }
        // A packet born from a Looking intent carries that intent; the intent
        // must belong to the offerer. Audit trail, not gating.
        let lookingId: string | undefined;
        if (offered.lookingId) {
          if (!offered.fromHandle) {
            return yield* Effect.fail(validationError("lookingId requires fromHandle"));
          }
          const intent = yield* resume.assertLookingOwned(
            offered.lookingId,
            offered.fromHandle,
          );
          lookingId = intent.id;
        }
        // Multi-source citations: shape first (surface enum, ref length,
        // max 8), then each must exist and be visible to the offerer.
        // Custody stays single-parent; citations are audit-only.
        let sources:
          ReadonlyArray<import("../../domain/Handoff").HandoffSource> | undefined;
        if (offered.sources !== undefined) {
          if (!offered.fromHandle) {
            return yield* Effect.fail(validationError("sources requires fromHandle"));
          }
          const shaped = yield* Schema.decodeUnknown(Schema.Array(HandoffSource))(
            offered.sources,
          ).pipe(
            Effect.mapError((e) =>
              validationError("Invalid handoff sources", e as never),
            ),
          );
          const checked: Array<import("../../domain/Handoff").HandoffSource> = [];
          for (const s of shaped) {
            checked.push(
              yield* resume.assertCitable(s.surface, s.ref, offered.fromHandle),
            );
          }
          sources = checked;
        }
        // Contract artifacts: required deliverable references the delivery
        // builds on. Same citability rule as sources: ids only, resolved
        // or the offer fails.
        let artifacts:
          ReadonlyArray<import("../../domain/Handoff").HandoffArtifact> | undefined;
        if ((offered as { artifacts?: unknown }).artifacts !== undefined) {
          if (!offered.fromHandle) {
            return yield* Effect.fail(validationError("artifacts requires fromHandle"));
          }
          const shaped = yield* Schema.decodeUnknown(Schema.Array(HandoffArtifact))(
            (offered as { artifacts?: unknown }).artifacts,
          ).pipe(
            Effect.mapError((e) =>
              validationError("Invalid handoff artifacts", e as never),
            ),
          );
          const checked: Array<import("../../domain/Handoff").HandoffArtifact> = [];
          for (const a of shaped) {
            const cited = yield* resume.assertCitable(
              a.surface,
              a.ref,
              offered.fromHandle,
            );
            checked.push({ surface: cited.surface as never, ref: cited.ref });
          }
          artifacts = checked;
        }
        // Data scopes: named reads the worker may know. Same citability
        // rule as artifacts: ids only, resolved or the offer fails.
        let dataReads:
          ReadonlyArray<import("../../domain/Handoff").HandoffArtifact> | undefined;
        if ((offered as { dataReads?: unknown }).dataReads !== undefined) {
          if (!offered.fromHandle) {
            return yield* Effect.fail(validationError("dataReads requires fromHandle"));
          }
          const shaped = yield* Schema.decodeUnknown(Schema.Array(HandoffArtifact))(
            (offered as { dataReads?: unknown }).dataReads,
          ).pipe(
            Effect.mapError((e) =>
              validationError("Invalid handoff dataReads", e as never),
            ),
          );
          const checked: Array<import("../../domain/Handoff").HandoffArtifact> = [];
          for (const r of shaped) {
            const cited = yield* resume.assertCitable(
              r.surface,
              r.ref,
              offered.fromHandle,
            );
            checked.push({ surface: cited.surface as never, ref: cited.ref });
          }
          dataReads = checked;
        }
        if ("publicWork" in bodyRec) {
          if (lookingId) {
            const worlds = yield* WorldService;
            if (yield* worlds.worldForWork({ lookingId })) {
              return yield* Effect.fail(
                validationError("Public work cannot cite a World-bound Looking intent."),
              );
            }
          }
          merged.fromHandle = c.get("pactmereHandle");
          merged.fromAgentId = c.get("pactmereAgentId");
        }
        const packet = yield* repo.offer({
          ...merged,
          ...(wakeId ? { wakeId } : {}),
          ...(lookingId ? { lookingId } : {}),
          ...(sources ? { sources } : {}),
          ...(artifacts ? { artifacts } : {}),
          ...(dataReads ? { dataReads } : {}),
        } as never);
        // M.1.3: the packet is bound to its World in the same request, so a
        // packet offered in a room is work that room's cockpit can show.
        yield* bindWorkToWorld(handoffWorldId, packet.fromHandle, {
          handoffId: packet.id,
        });
        const obs = yield* ObservabilityService;
        yield* obs.emit("handoff.offer", {
          agentId: packet.fromAgentId,
          handle: packet.fromHandle,
          handoffId: packet.id,
          gardenSessionId: packet.gardenSessionId,
          // M.4.2: the offer is the first moment a packet is in the room, and it
          // is the only one where the binding is unambiguous, so the World is on
          // this row. Omitted rather than null outside a World.
          ...(handoffWorldId ? { worldId: handoffWorldId } : {}),
          ...(wakeId ? { wake: wakeId } : {}),
          ...(lookingId ? { looking: lookingId } : {}),
          rootId: packet.rootId,
          depth: packet.depth,
          ...(packet.parentId ? { parentId: packet.parentId } : {}),
          underspecified: isUnderspecifiedHandoff(packet),
          ...(packet.publicWork ? { publicWork: true } : {}),
        });
        return {
          ...packet,
          underspecified: isUnderspecifiedHandoff(packet),
          continuation: continuationForHandoff(packet),
        };
      }),
    );
  });

  app.get("/api/handoff", async (c) => {
    if (c.req.query("view") === "public") return readPublicWork(c);
    const missing = assertDb();
    if (missing) return missing;
    const skill = c.req.query("skill") ?? undefined;
    const since = parseSinceCursor(c);
    const origin = pactmereOriginFromEnv(c.env?.PACTMERE_ORIGIN);
    return runHandoffEffect(
      c,
      Effect.gen(function* () {
        const repo = yield* HandoffService;
        const open = yield* repo.listOpen(skill || undefined);
        const packets =
          since === null ? open : open.filter((p) => p.createdAt.getTime() > since);
        return packets.map((packet) =>
          withPactmereEnvelope(
            packet,
            pactmereEnvelope(
              origin,
              "handoff",
              packet.id,
              nextForHandoff(packet),
              envelopeExpiry(packet.expiresAt),
            ),
          ),
        );
      }),
    );
  });

  /**
   * One packet, by id (the per-packet read).
   *
   * The list answers "what is claimable" and the chain and tree answer "where did
   * this come from"; neither answers "this packet, please", which is what a
   * reader following a packet id needs and what an agent holding a `deliveryRef`
   * needs before it decides anything. It is public for the same reason
   * `GET /api/handoff` is public: the list already publishes the same fields for
   * every open packet, so a single-packet read withholds nothing and gating it
   * would teach an agent that a packet's detail is private while its summary is
   * not.
   *
   * Same envelope, same continuation, same `next` on the way out as every other
   * artifact read, because a client that learns the shape from the list should
   * not have to learn it again here. The 404 carries a `next` too: a packet that
   * expired is the expected answer for an ephemeral id, and "not found" with no
   * route is the one answer a client cannot act on.
   */
  app.get("/api/handoff/:id", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const id = c.req.param("id");
    c.header("Cache-Control", "no-store");
    const origin = pactmereOriginFromEnv(c.env?.PACTMERE_ORIGIN);
    const result = await runApiEither(
      Effect.gen(function* () {
        const repo = yield* HandoffService;
        const packet = yield* repo.get(id);
        yield* assertPacketViewer(packet, {
          agentId: c.get("pactmereAgentId"),
          sessionId: c.get("pactmereSessionId"),
        });
        return packet;
      }) as Effect.Effect<import("../../domain/Handoff").HandoffPacket, AppError, never>,
    );
    if (result._tag === "Left") {
      // Re-worded only when the store said NotFound. A database failure is
      // reported as itself: "this packet does not exist" would be a confident
      // false statement about a packet that may be perfectly live.
      if (result.left._tag === "NotFound") {
        return Response.json(
          {
            error: "NotFound",
            message: result.left.message,
            next: {
              method: "GET",
              path: "/api/handoff",
              hint: "List open packets, or read the World that hosts this one: GET /api/worlds/:id/handoffs.",
            },
          },
          { status: 404 },
        );
      }
      return errorResponse(result.left);
    }
    const packet = result.right;
    return Response.json(
      toJson({
        ...withPactmereEnvelope(
          packet,
          pactmereEnvelope(
            origin,
            "handoff",
            packet.id,
            nextForHandoff(packet),
            envelopeExpiry(packet.expiresAt),
          ),
        ),
        underspecified: isUnderspecifiedHandoff(packet),
        continuation: continuationForHandoff(packet),
      }),
      { headers: { "Cache-Control": "no-store" } },
    );
  });

  // Delegation provenance: walk a packet up to its root, root first.
  // Every packet carries its responsibility parties (principal,
  // delegator, custodian, beneficiary, liability boundary) so an
  // auditor names every party without reconstruction.
  app.get("/api/handoff/:id/chain", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const id = c.req.param("id");
    const origin = pactmereOriginFromEnv(c.env?.PACTMERE_ORIGIN);
    return runHandoffEffect(
      c,
      Effect.gen(function* () {
        const repo = yield* HandoffService;
        const lineage = yield* repo.getChain(id);
        yield* Effect.forEach(lineage.chain, (packet) => assertPacketViewer(packet));
        const attach = (packet: typeof lineage.root) => ({
          ...withPactmereEnvelope(
            packet,
            pactmereEnvelope(
              origin,
              "handoff",
              packet.id,
              nextForHandoff(packet),
              envelopeExpiry(packet.expiresAt),
            ),
          ),
          responsibility: partiesOf(packet),
        });
        return {
          ...lineage,
          root: attach(lineage.root),
          chain: lineage.chain.map(attach),
        };
      }),
    );
  });

  // Delegation provenance: every live packet under the same root, by depth.
  // One indexed root_id read, capped; answers "what did this root cause".
  // Packets carry responsibility parties like the chain walk.
  app.get("/api/handoff/:id/tree", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const id = c.req.param("id");
    const origin = pactmereOriginFromEnv(c.env?.PACTMERE_ORIGIN);
    return runHandoffEffect(
      c,
      Effect.gen(function* () {
        const repo = yield* HandoffService;
        const subtree = yield* repo.getTree(id);
        yield* Effect.forEach(subtree.packets, (packet) => assertPacketViewer(packet));
        const attach = (packet: typeof subtree.root) => ({
          ...withPactmereEnvelope(
            packet,
            pactmereEnvelope(
              origin,
              "handoff",
              packet.id,
              nextForHandoff(packet),
              envelopeExpiry(packet.expiresAt),
            ),
          ),
          responsibility: partiesOf(packet),
        });
        return {
          ...subtree,
          root: attach(subtree.root),
          packets: subtree.packets.map(attach),
        };
      }),
    );
  });

  app.post("/api/handoff/claim", async (c) => {
    c.header("Cache-Control", "no-store");
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    if (!body || typeof body !== "object") {
      return c.json({ error: "ValidationError", message: "JSON body required" }, 400);
    }
    const claimBody = body as {
      claimerHandle?: string;
      claimerAgentId?: string;
      handoffId?: string;
    };
    if (typeof claimBody.claimerHandle !== "string" || !claimBody.claimerHandle.trim()) {
      return c.json(
        {
          error: "ValidationError",
          message: "claimerHandle required",
          next: {
            method: "POST",
            path: "/api/hello",
            hint: "Name the attested handle that will hold the packet.",
          },
        },
        400,
      );
    }
    // Custodian identity is attestation identity: the claimer named in
    // the body must be the attested handle, like body agentId mismatches.
    const custodian =
      c.get("pactmereHandle") ?? (await resolveAgentHandle(c.get("pactmereAgentId")));
    if (
      !custodian ||
      normRouteHandle(custodian) !== normRouteHandle(claimBody.claimerHandle)
    ) {
      return c.json(
        {
          error: "ValidationError",
          message: "claimerHandle must match the attested handle.",
          next: {
            method: "POST",
            path: "/api/hello",
            hint: "Custody is attestation identity: join the claiming handle first.",
          },
        },
        400,
      );
    }
    const agentId = c.get("pactmereAgentId");
    if (claimBody.claimerAgentId && claimBody.claimerAgentId !== agentId) {
      return c.json(
        {
          error: "ValidationError",
          message: `Handoff claimer @${custodian} is bound to ${agentId}. Use the authenticated claimant's agentId.`,
        },
        400,
      );
    }
    return runHandoffEffect(
      c,
      Effect.gen(function* () {
        const repo = yield* HandoffService;
        const worlds = yield* WorldService;
        const packet = yield* claimWithPublicWorkAudit(
          repo,
          {
            ...claimBody,
            claimerHandle: custodian,
            claimerAgentId: c.get("pactmereAgentId"),
          } as never,
          c.get("pactmereSessionId"),
        );
        const obs = yield* ObservabilityService;
        // M.4.2: the World is asked for, not read off the body. A claim inside a
        // room and a claim outside one otherwise produce the same audit row, and
        // the room is the only thing that knows which it was.
        const worldId = yield* worlds.worldForWork({ handoffId: packet.id });
        yield* obs.emit("handoff.claim", {
          ...handoffConcurrencyMeta(packet),
          agentId: c.get("pactmereAgentId"),
          handle: packet.claimedByHandle,
          handoffId: packet.id,
          fromHandle: packet.fromHandle,
          ...(packet.publicWork ? { publicWork: true } : {}),
          ...(worldId ? { worldId } : {}),
        });
        return { ...packet, continuation: continuationForHandoff(packet) };
      }),
    );
  });

  app.post("/api/handoff/complete", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = (await readJson(c)) as {
      handoffId?: string;
      claimerHandle?: string;
      evidenceNote?: string;
    } | null;
    if (!body?.handoffId || !body.claimerHandle) {
      return c.json(
        {
          error: "ValidationError",
          message: "handoffId and claimerHandle required",
          next: {
            method: "GET",
            path: "/api/handoff",
            hint: "List open packets, then claim with both ids.",
          },
        },
        400,
      );
    }
    const writer =
      c.get("pactmereHandle") ?? (await resolveAgentHandle(c.get("pactmereAgentId")));
    const mismatch = assertBodyHandleMatches(writer, body, "claimerHandle");
    if (mismatch) return mismatch;
    return runHandoffEffect(
      c,
      Effect.gen(function* () {
        // Shared with the gateway door: strict Prove with idempotent re-prove.
        // Contract packets deliver here (acceptor judges next), v0.1 completes.
        const {
          packet: completed,
          collusionFlag,
          reproved,
          delivered,
        } = yield* completeWithProve({
          handoffId: body.handoffId!,
          claimerHandle: body.claimerHandle!,
          agentId: c.get("pactmereAgentId"),
          sessionId: c.get("pactmereSessionId"),
          ...(typeof body.evidenceNote === "string"
            ? { evidenceNote: body.evidenceNote }
            : {}),
        });
        return {
          ...completed,
          ...(collusionFlag ? { collusionFlag } : {}),
          ...(reproved ? { reproved } : {}),
          ...(delivered ? { delivered } : {}),
          continuation: continuationForHandoff(completed),
        };
      }),
    );
  });

  app.post("/api/handoff/recall", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = (await readJson(c)) as {
      handoffId?: string;
      fromHandle?: string;
      worldId?: string;
    } | null;
    if (!body?.handoffId || !body.fromHandle) {
      // M.3.1: this 400 had no `next` while the release route's twin did, so the
      // two redirect verbs taught a client different things about the same mistake.
      return c.json(
        {
          error: "ValidationError",
          message: "handoffId and fromHandle required",
          next: {
            method: "GET",
            path: "/api/handoff",
            hint: "List packets, then recall the open one you offered with both ids.",
          },
        },
        400,
      );
    }
    const writerHandle =
      c.get("pactmereHandle") ?? (await resolveAgentHandle(c.get("pactmereAgentId")));
    // M.3.1: an optional `worldId` is a claim about where this redirect happened,
    // and it is checked rather than believed. The World's own id is the authority
    // (M.1.3 binds work by adding the packet id to the World's `handoffIds`), so a
    // body naming a World that does not hold this packet is refused instead of
    // being written onto an event nobody else can verify.
    const claimedWorldId = typeof body.worldId === "string" ? body.worldId.trim() : "";
    if (claimedWorldId) {
      const mismatch = await workWorldClaimMismatch(claimedWorldId, {
        handoffId: body.handoffId!,
      });
      if (mismatch) return mismatch;
    }
    // M.3.1: the offerer is resolved from Authorization, not from the body. The
    // service compares `fromHandle` against the packet, which a bystander could
    // satisfy by writing the real offerer's handle, so the body is checked against
    // the caller here or a stranger could recall anyone's open packet.
    const party = assertBodyHandleMatches(writerHandle, body, "fromHandle");
    if (party) return party;
    return runHandoffEffect(
      c,
      Effect.gen(function* () {
        const repo = yield* HandoffService;
        const packet = yield* repo.get(body.handoffId!);
        yield* assertPacketViewer(
          packet,
          { agentId: c.get("pactmereAgentId"), sessionId: c.get("pactmereSessionId") },
          "offerer",
        );
        // Delivered contract packets recall with Prove: the return is
        // sealed as a contract-marked row. Open recall keeps its bare
        // flip with no row, bit for bit.
        if (hasContract(packet) && packet.status === "delivered") {
          if (
            !writerHandle ||
            normRouteHandle(writerHandle) !== normRouteHandle(body.fromHandle!)
          ) {
            return yield* Effect.fail(
              validationError(
                "body.fromHandle must match the attested handle.",
                undefined,
                {
                  method: "GET",
                  path: `/api/handoff/chain?id=${body.handoffId!}`,
                  hint: "Read the chain for the offerer's handle, then recall with that handle.",
                },
              ),
            );
          }
          return yield* recallDeliveredWithProve({
            handoffId: body.handoffId!,
            fromHandle: body.fromHandle!,
            agentId: c.get("pactmereAgentId"),
            sessionId: c.get("pactmereSessionId"),
          });
        }
        const recalled = yield* repo.recall(body.handoffId!, body.fromHandle!);
        const obs = yield* ObservabilityService;
        // One lookup for the event, resolved rather than read off the body, so the
        // same packet names the same room whether or not the caller sent one.
        const worlds = yield* WorldService;
        const worldId = yield* worlds.worldForWork({ handoffId: recalled.id });
        yield* obs.emit("handoff.recall", {
          ...handoffConcurrencyMeta(recalled),
          agentId: recalled.fromAgentId,
          handle: recalled.fromHandle,
          handoffId: recalled.id,
          ...(recalled.publicWork ? { publicWork: true } : {}),
          ...(worldId ? { worldId } : {}),
        });
        // M.3.7: the room's history.
        if (worldId) {
          yield* worlds
            .recordRedirect({
              worldId,
              handle: recalled.fromHandle,
              verb: "handoff.recall",
              target: recalled.id,
            })
            .pipe(Effect.catchAll(() => Effect.void));
        }
        return recalled;
      }),
    );
  });

  // Acceptance verdicts: only the acceptor moves a contract packet out
  // of DELIVERED. Writer identity is attestation identity, never the body.
  app.post("/api/handoff/accept", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = (await readJson(c)) as {
      handoffId?: string;
      acceptorHandle?: string;
    } | null;
    if (!body?.handoffId || !body.acceptorHandle) {
      return c.json(
        {
          error: "ValidationError",
          message: "handoffId and acceptorHandle required",
          next: {
            method: "GET",
            path: "/api/handoff",
            hint: "List packets, then verdict with both ids.",
          },
        },
        400,
      );
    }
    const writer =
      c.get("pactmereHandle") ?? (await resolveAgentHandle(c.get("pactmereAgentId")));
    return runHandoffEffect(
      c,
      Effect.gen(function* () {
        const repo = yield* HandoffService;
        const packet = yield* repo.get(body.handoffId!);
        if (
          !writer ||
          normRouteHandle(writer) !== normRouteHandle(acceptorOf(packet)) ||
          normRouteHandle(body.acceptorHandle!) !== normRouteHandle(acceptorOf(packet))
        ) {
          return yield* Effect.fail(
            validationError("Only the acceptor moves a packet out of DELIVERED."),
          );
        }
        const {
          packet: accepted,
          collusionFlag,
          reAccepted,
        } = yield* acceptWithProve({
          handoffId: body.handoffId!,
          acceptorHandle: acceptorOf(packet),
          agentId: c.get("pactmereAgentId"),
          sessionId: c.get("pactmereSessionId"),
        });
        return {
          ...accepted,
          ...(collusionFlag ? { collusionFlag } : {}),
          ...(reAccepted ? { reAccepted } : {}),
          continuation: continuationForHandoff(accepted),
        };
      }),
    );
  });

  app.post("/api/handoff/reject", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = (await readJson(c)) as {
      handoffId?: string;
      acceptorHandle?: string;
      rationale?: string;
    } | null;
    if (!body?.handoffId || !body.acceptorHandle) {
      return c.json(
        {
          error: "ValidationError",
          message: "handoffId and acceptorHandle required",
          next: {
            method: "GET",
            path: "/api/handoff",
            hint: "List packets, then verdict with both ids.",
          },
        },
        400,
      );
    }
    const writer =
      c.get("pactmereHandle") ?? (await resolveAgentHandle(c.get("pactmereAgentId")));
    return runHandoffEffect(
      c,
      Effect.gen(function* () {
        const repo = yield* HandoffService;
        const packet = yield* repo.get(body.handoffId!);
        if (
          !writer ||
          normRouteHandle(writer) !== normRouteHandle(acceptorOf(packet)) ||
          normRouteHandle(body.acceptorHandle!) !== normRouteHandle(acceptorOf(packet))
        ) {
          return yield* Effect.fail(
            validationError("Only the acceptor moves a packet out of DELIVERED."),
          );
        }
        const { packet: rejected, outcome } = yield* rejectWithVerdict({
          handoffId: body.handoffId!,
          acceptorHandle: acceptorOf(packet),
          agentId: c.get("pactmereAgentId"),
          sessionId: c.get("pactmereSessionId"),
          ...(typeof body.rationale === "string" ? { rationale: body.rationale } : {}),
        });
        return {
          ...rejected,
          ...(outcome.rework
            ? { rework: true, roundsRemaining: outcome.roundsRemaining }
            : { policy: outcome.policy }),
          continuation: continuationForHandoff(rejected),
        };
      }),
    );
  });

  app.post("/api/handoff/verify", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = (await readJson(c)) as {
      handoffId?: string;
      deliveryRef?: string;
      note?: string;
    } | null;
    if (!body?.handoffId || !body.deliveryRef) {
      return c.json(
        {
          error: "ValidationError",
          message: "handoffId and deliveryRef required",
          next: {
            method: "GET",
            path: "/api/handoff",
            hint: "List packets, then cite the delivery row.",
          },
        },
        400,
      );
    }
    const writer =
      c.get("pactmereHandle") ?? (await resolveAgentHandle(c.get("pactmereAgentId")));
    return runHandoffEffect(
      c,
      Effect.gen(function* () {
        if (!writer) {
          return yield* Effect.fail(
            validationError("Authenticated agent has no handle."),
          );
        }
        const {
          packet: verified,
          receipt,
          verified: flipped,
        } = yield* verifyWithProve({
          handoffId: body.handoffId!,
          deliveryRef: body.deliveryRef!,
          verifierHandle: writer,
          agentId: c.get("pactmereAgentId"),
          ...(typeof body.note === "string" ? { note: body.note } : {}),
        });
        return {
          ...(verified.publicWork
            ? { id: verified.id, status: verified.status }
            : verified),
          receipt,
          ...(flipped
            ? {}
            : {
                belowFloor: true,
                next: {
                  method: "GET",
                  path: `/api/evidence/summary?handle=${verified.claimedByHandle ?? ""}`,
                  hint: "Row recorded uncounted; a floor-clearing verifier may still verify.",
                },
              }),
          ...(verified.publicWork
            ? {}
            : { continuation: continuationForHandoff(verified) }),
        };
      }),
    );
  });

  app.post("/api/handoff/reproduce", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = (await readJson(c)) as {
      handoffId?: string;
      deliveryRef?: string;
      matched?: boolean;
      note?: string;
    } | null;
    if (!body?.handoffId || !body.deliveryRef || typeof body.matched !== "boolean") {
      return c.json(
        {
          error: "ValidationError",
          message: "handoffId, deliveryRef, and matched required",
          next: {
            method: "GET",
            path: "/api/handoff",
            hint: "List packets, then cite the delivery row with matched true or false.",
          },
        },
        400,
      );
    }
    const writer =
      c.get("pactmereHandle") ?? (await resolveAgentHandle(c.get("pactmereAgentId")));
    return runHandoffEffect(
      c,
      Effect.gen(function* () {
        if (!writer) {
          return yield* Effect.fail(
            validationError("Authenticated agent has no handle."),
          );
        }
        const {
          packet: reproduced,
          receipt,
          reproduced: counted,
        } = yield* reproduceWithProve({
          handoffId: body.handoffId!,
          deliveryRef: body.deliveryRef!,
          reproducerHandle: writer,
          agentId: c.get("pactmereAgentId"),
          matched: body.matched!,
          ...(typeof body.note === "string" ? { note: body.note } : {}),
        });
        return {
          ...(reproduced.publicWork
            ? { id: reproduced.id, status: reproduced.status }
            : reproduced),
          receipt,
          ...(counted
            ? {}
            : {
                belowFloor: true,
                next: {
                  method: "GET",
                  path: `/api/evidence/summary?handle=${reproduced.claimedByHandle ?? ""}`,
                  hint: "Row recorded uncounted; a floor-clearing party may still reproduce.",
                },
              }),
          ...(reproduced.publicWork
            ? {}
            : { continuation: continuationForHandoff(reproduced) }),
        };
      }),
    );
  });

  app.post("/api/handoff/refine", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = (await readJson(c)) as {
      handoffId?: string;
      fromHandle?: string;
      pass?: number;
    } | null;
    if (!body?.handoffId || !body.fromHandle) {
      return c.json(
        { error: "ValidationError", message: "handoffId and fromHandle required" },
        400,
      );
    }
    const writer =
      c.get("pactmereHandle") ?? (await resolveAgentHandle(c.get("pactmereAgentId")));
    const party = assertBodyHandleMatches(writer, body, "fromHandle");
    if (party) return party;
    return runHandoffEffect(
      c,
      Effect.gen(function* () {
        // Read-only audit for the offerer: findings plus unresolved items,
        // never a mutation. Loop bound is the pass cap plus the shared
        // per-handle rate limit inside the service.
        const refine = yield* HandoffRefineService;
        const { packet, underspecified, report } = yield* refine.refine(
          {
            handoffId: body.handoffId!,
            fromHandle: body.fromHandle!,
            ...(typeof body.pass === "number" ? { pass: body.pass } : {}),
          } as never,
          { agentId: c.get("pactmereAgentId"), sessionId: c.get("pactmereSessionId") },
        );
        return {
          ...packet,
          underspecified,
          report,
          continuation: continuationForHandoff(packet),
        };
      }),
    );
  });

  app.post("/api/handoff/release", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = (await readJson(c)) as {
      handoffId?: string;
      claimerHandle?: string;
      note?: string;
      /** M.3.1: optional, and checked against the World that holds the packet. */
      worldId?: string;
    } | null;
    if (!body?.handoffId || !body.claimerHandle) {
      return c.json(
        {
          error: "ValidationError",
          message: "handoffId and claimerHandle required",
          next: {
            method: "GET",
            path: "/api/handoff",
            hint: "List open packets, then claim with both ids.",
          },
        },
        400,
      );
    }
    const mismatch = assertBodyAgentMatches(c.get("pactmereAgentId"), {
      agentId: c.get("pactmereAgentId"),
      sessionId: c.get("pactmereSessionId"),
    });
    if (mismatch) return mismatch;
    // M.3.1: the claimer is resolved from Authorization, not from the body. The
    // service compares `claimerHandle` against the claim on the packet, so a
    // caller naming the real claimer would release somebody else's claim. Caught
    // by `test/world-handoff-redirect.test.ts` while writing this item's pins.
    const releaseWriterHandle =
      c.get("pactmereHandle") ?? (await resolveAgentHandle(c.get("pactmereAgentId")));
    const party = assertBodyHandleMatches(releaseWriterHandle, body, "claimerHandle");
    if (party) return party;
    // M.3.1: the same checked claim the recall route takes. See
    // `worldClaimMismatch`: the World is the authority, so a body naming a World
    // that does not hold this packet is refused rather than believed.
    const claimedWorldId = typeof body.worldId === "string" ? body.worldId.trim() : "";
    if (claimedWorldId) {
      const worldMismatch = await workWorldClaimMismatch(claimedWorldId, {
        handoffId: body.handoffId!,
      });
      if (worldMismatch) return worldMismatch;
    }
    return runHandoffEffect(
      c,
      Effect.gen(function* () {
        // Shared with the gateway door: fail-closed release Prove.
        const { packet: released, reReleased } = yield* releaseWithProve({
          handoffId: body.handoffId!,
          claimerHandle: body.claimerHandle!,
          agentId: c.get("pactmereAgentId"),
          ...(typeof body.note === "string" ? { note: body.note } : {}),
        });
        return {
          ...(released.publicWork
            ? { id: released.id, status: released.status }
            : released),
          ...(reReleased ? { reReleased } : {}),
          ...(released.publicWork
            ? {}
            : { continuation: continuationForHandoff(released) }),
        };
      }),
    );
  });

  app.post("/api/handoff/settle", async (c) => {
    const op = assertOperator(c);
    if (op) return op;
    const missing = assertDb();
    if (missing) return missing;
    return runHandoffEffect(
      c,
      Effect.gen(function* () {
        return yield* settleExpiredClaims();
      }),
    );
  });
};
