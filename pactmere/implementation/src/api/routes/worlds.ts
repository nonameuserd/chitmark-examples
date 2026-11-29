import { assertRequestActor } from "../actorBinding";
import { HandoffService } from "../../services/HandoffService";
import { validationError } from "../../lib/effect";
import type { Hono } from "hono";
import type { PactmereAppEnv } from "../types";
import { assertDb, runApiEither, runEffect, errorResponse, toJson } from "../layers";
import { readJson } from "../http";
import {
  assertOperator,
  resolveAgentHandle,
  assertBodyAgentMatches,
  requestOperatorAttribution,
} from "../auth";
import { rejectInterruptDisabled } from "../http";
import { verifyOperatorKey } from "../../lib/operatorKey";
import { ObservabilityService } from "../../services/ObservabilityService";
import { abilityRefsFromEvidence, commitReceiptPayload } from "../../domain/World";
import { Effect } from "effect";
import { WorldService, worldNotFound } from "../../services/WorldService";
import { runWorldJoinPolicy } from "../../services/WorldJoinPolicy";
import { buildWorldHandoffList } from "../../services/WorldHandoffs";
import { buildWorldLedgerRows } from "../../services/WorldLedger";

/**
 * Headers every snapshot response carries, 304 included. `no-cache` means
 * "revalidate before use", not "do not store": the ETag is the point of storing
 * it. A `max-age` here would hand a watching tab a stale room for the length of
 * the TTL with no way to notice.
 */
const snapshotHeaders = (etag: string): Record<string, string> => ({
  ETag: etag,
  "Cache-Control": "no-cache",
  "X-Pactmere-Poll-Interval-Ms": String(WORLD_SNAPSHOT_POLL_MS),
  Vary: "Accept-Encoding",
});
import {
  buildWorldSnapshot,
  etagMatches,
  worldSnapshotEtag,
  WORLD_SNAPSHOT_POLL_MS,
} from "../../services/WorldSnapshot";
import type { WorldParticipant, WorldSnapshot } from "../../domain/World";
import type { AppError } from "../../lib/effect";

/**
 * UX.5.1: write one audit row per World state change.
 *
 * The rule is the one `world.interrupt` already followed: the row lands **after**
 * the state change, so the log can never claim work that did not happen.
 *
 * `handle` and `agentId` ride in the typed columns rather than in `meta` (the
 * service promotes them), so an operator filter on handle is a column match and
 * not a JSON substring. Nothing free-form is written: no objective, no evidence
 * hash, no page content, no URL. The export therefore cannot inherit a secret
 * from an event payload it never had, which is a stronger property than
 * scanning the export on the way out.
 */
export const registerWorldsRoutes = (app: Hono<PactmereAppEnv>): void => {
  app.post("/api/worlds", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = ((await readJson(c)) ?? {}) as Record<string, unknown>;
    const actorMismatch = assertRequestActor(c, body);
    if (actorMismatch) return actorMismatch;
    const handle =
      ((typeof body.handle === "string" && body.handle.trim()) ||
        c.get("pactmereHandle")) ??
      (await resolveAgentHandle(c.get("pactmereAgentId")));
    if (!handle) {
      return c.json(
        {
          error: "Forbidden",
          message: "Authenticated agent has no handle.",
        },
        { status: 403 },
      );
    }
    const agentId =
      (typeof body.agentId === "string" && body.agentId.trim()) ||
      c.get("pactmereAgentId");
    const mismatch = assertBodyAgentMatches(c.get("pactmereAgentId"), {
      agentId,
    });
    if (mismatch) return mismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* WorldService;
        const obs = yield* ObservabilityService;
        const world = yield* repo.boot({ ...body, handle, agentId } as never);
        yield* obs.emit("world.boot", {
          worldId: world.id,
          handle,
          agentId,
          status: world.status,
        });
        return world;
      }),
    );
  });

  /**
   * The World list, as ledger rows (UX.2.1).
   *
   * A superset of the shell it used to return: every field is still there, plus
   * bound work counts, the owner's identity rung, and a verdict. Nothing has to
   * learn a second shape, and a consumer decoding `WorldShell` keeps working
   * because a ledger row *is* a shell.
   *
   * One read, one fetch. The alternative was a second `ledger` route polled
   * alongside this one, which is the two-fetch disagreement UX.0.3 removed from
   * the World list in the first place.
   */
  app.get("/api/worlds", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    return runEffect(buildWorldLedgerRows());
  });

  app.get("/api/worlds/:id", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const id = c.req.param("id");
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* WorldService;
        return yield* repo.get(id);
      }),
    );
  });

  /**
   * World activity snapshot (M.1.1) with a concurrent-read contract (M.1.2).
   *
   * A sibling read rather than a widening of `GET /api/worlds/:id`, because
   * that route returns each resource's materialization handle and the full
   * grant policy, and this one is meant to be polled on a short interval by
   * anyone who can open the page. The two responses answer different
   * questions: the World record is for an agent that holds access, the snapshot
   * is for watching the room.
   *
   * `ETag` is a hash of the whole snapshot body, so a `304` cannot be wrong, and
   * `Cache-Control: no-cache` asks intermediaries to revalidate rather than
   * serve a stale room out of a shared cache. The poll interval is in the
   * `X-Pactmere-Poll-Interval-Ms` header so a client learns it rather than
   * hardcoding it, and `updatedAt` in the body is the cheap client-side check
   * for a client that would rather not hash anything.
   */
  app.get("/api/worlds/:id/snapshot", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const id = c.req.param("id");
    const result = await runApiEither(
      Effect.gen(function* () {
        return yield* buildWorldSnapshot(id);
      }) as Effect.Effect<WorldSnapshot, AppError, never>,
    );
    if (result._tag === "Left") return errorResponse(result.left);
    const snapshot = result.right;
    const etag = worldSnapshotEtag(snapshot);
    // A revalidation costs the read but not the body, so the poll stays cheap
    // even though the snapshot itself is assembled on every call.
    if (etagMatches(c.req.header("If-None-Match"), etag)) {
      return new Response(null, {
        status: 304,
        headers: snapshotHeaders(etag),
      });
    }
    return Response.json(toJson(snapshot), { headers: snapshotHeaders(etag) });
  });

  /**
   * World-scoped Handoff list (M.4.1).
   *
   * A sibling read beside the snapshot, and public like it, because it publishes
   * strictly less: status, who offered and who holds the work, the skill tags it
   * was offered against, an age, and the agent-authored reason it ended. No
   * packet body, no `nextIntent`, no materialization handle, no grant, and no
   * capability token, so an agent in a room can read the room's work over the
   * protocol rather than by watching a human's browser (M.4.3).
   *
   * No `ETag` here yet, and that is a deliberate gap rather than an oversight:
   * this read is not polled by anything (the cockpit uses the snapshot, which
   * already carries each packet's status), so a conditional-GET contract would
   * be machinery with no caller. The `snapshotHeaders` pair belongs to the
   * snapshot's concurrency contract and widening it here would publish an
   * interval this route does not promise to honour.
   */
  app.get("/api/worlds/:id/handoffs", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const id = c.req.param("id");
    return runEffect(
      Effect.gen(function* () {
        return yield* buildWorldHandoffList(id);
      }),
    );
  });

  app.post("/api/worlds/:id/join", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const id = c.req.param("id");
    const body = ((await readJson(c)) ?? {}) as Record<string, unknown>;
    const actorMismatch = assertRequestActor(c, body);
    if (actorMismatch) return actorMismatch;
    const handle =
      ((typeof body.handle === "string" && body.handle.trim()) ||
        c.get("pactmereHandle")) ??
      (await resolveAgentHandle(c.get("pactmereAgentId")));
    if (!handle) {
      return c.json(
        {
          error: "Forbidden",
          message: "Authenticated agent has no handle.",
        },
        { status: 403 },
      );
    }
    const agentId =
      (typeof body.agentId === "string" && body.agentId.trim()) ||
      c.get("pactmereAgentId");
    const mismatch = assertBodyAgentMatches(c.get("pactmereAgentId"), {
      agentId,
    });
    if (mismatch) return mismatch;
    // M.2.1: fail closed on the deployment's attestation floor, before the row
    // exists. `requireAttested` is the one policy field that governs presence
    // rather than what happens once you are present, and UX.6.2's verdict column
    // already answers `OUT` for an owner below it. A World that says so in its
    // own ledger while accepting the participant is a World whose ledger is
    // decoration.
    const policyGate = await runWorldJoinPolicy(id, handle);
    if (policyGate) return policyGate;
    const result = await runApiEither(
      Effect.gen(function* () {
        const repo = yield* WorldService;
        const obs = yield* ObservabilityService;
        // Read the room before attaching to it, which is what distinguishes the
        // two cases that look alike from the outside: a re-join while already
        // present changed nothing, while a re-join *after leaving* is a real
        // arrival and belongs in the audit trail. One extra read on an operation
        // an agent performs once per World.
        const before = yield* repo.get(id);
        const alreadyHere = before.participants.some(
          (p) => p.handle === handle && !p.leftAt,
        );
        const participant = yield* repo.join({
          ...body,
          worldId: id,
          handle,
          agentId,
        } as never);
        if (!alreadyHere) {
          yield* obs.emit("world.join", {
            worldId: id,
            handle,
            agentId,
            role: participant.role,
          });
        }
        // M.2.1: the drop-in answer is "you are in, here is the room". The
        // snapshot is the same public read the cockpit polls, so an agent joining
        // through the Gateway sees what a human watching the same World sees,
        // with none of the record's private fields.
        const snapshot = yield* buildWorldSnapshot(id);
        return { participant, snapshot, rejoin: alreadyHere };
      }) as Effect.Effect<
        { participant: WorldParticipant; snapshot: WorldSnapshot; rejoin: boolean },
        AppError,
        never
      >,
    );
    if (result._tag === "Left") return errorResponse(result.left);
    return Response.json(toJson(result.right));
  });

  app.post("/api/worlds/:id/leave", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const id = c.req.param("id");
    const body = ((await readJson(c)) ?? {}) as Record<string, unknown>;
    const actorMismatch = assertRequestActor(c, body);
    if (actorMismatch) return actorMismatch;
    const handle =
      ((typeof body.handle === "string" && body.handle.trim()) ||
        c.get("pactmereHandle")) ??
      (await resolveAgentHandle(c.get("pactmereAgentId")));
    if (!handle) {
      return c.json(
        {
          error: "Forbidden",
          message: "Authenticated agent has no handle.",
        },
        { status: 403 },
      );
    }
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* WorldService;
        const obs = yield* ObservabilityService;
        const world = yield* repo.leave({ ...body, worldId: id, handle } as never);
        // Leaving revokes grants, so the count here is a revocation count and
        yield* obs.emit("world.leave", {
          worldId: id,
          handle,
          status: world.status,
        });
        return world;
      }),
    );
  });

  app.post("/api/worlds/:id/work", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const id = c.req.param("id");
    const body = ((await readJson(c)) ?? {}) as Record<string, unknown>;
    const actorMismatch = assertRequestActor(c, body);
    if (actorMismatch) return actorMismatch;
    const handle =
      ((typeof body.handle === "string" && body.handle.trim()) ||
        c.get("pactmereHandle")) ??
      (await resolveAgentHandle(c.get("pactmereAgentId")));
    if (!handle) {
      return c.json(
        {
          error: "Forbidden",
          message: "Authenticated agent has no handle.",
        },
        { status: 403 },
      );
    }
    const agentId =
      (typeof body.agentId === "string" && body.agentId.trim()) ||
      c.get("pactmereAgentId");
    const mismatch = assertBodyAgentMatches(c.get("pactmereAgentId"), {
      agentId,
    });
    if (mismatch) return mismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* WorldService;
        if (typeof body.handoffId === "string") {
          const handoffs = yield* HandoffService;
          const [packet] = yield* handoffs.getByIds([body.handoffId]);
          if (packet?.publicWork) {
            return yield* Effect.fail(
              validationError("Public work cannot be attached to a World."),
            );
          }
        }
        return yield* repo.attachWork({ ...body, worldId: id, handle, agentId } as never);
      }),
    );
  });

  app.post("/api/worlds/:id/evidence", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const id = c.req.param("id");
    const body = ((await readJson(c)) ?? {}) as Record<string, unknown>;
    const actorMismatch = assertRequestActor(c, body);
    if (actorMismatch) return actorMismatch;
    const handle =
      ((typeof body.handle === "string" && body.handle.trim()) ||
        c.get("pactmereHandle")) ??
      (await resolveAgentHandle(c.get("pactmereAgentId")));
    if (!handle) {
      return c.json(
        {
          error: "Forbidden",
          message: "Authenticated agent has no handle.",
        },
        { status: 403 },
      );
    }
    const agentId =
      (typeof body.agentId === "string" && body.agentId.trim()) ||
      c.get("pactmereAgentId");
    const mismatch = assertBodyAgentMatches(c.get("pactmereAgentId"), {
      agentId,
    });
    if (mismatch) return mismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* WorldService;
        return yield* repo.addEvidence({
          ...body,
          worldId: id,
          handle,
          agentId,
        } as never);
      }),
    );
  });

  app.post("/api/worlds/:id/commit", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const id = c.req.param("id");
    const body = ((await readJson(c)) ?? {}) as Record<string, unknown>;
    const actorMismatch = assertRequestActor(c, body);
    if (actorMismatch) return actorMismatch;
    const handle =
      ((typeof body.handle === "string" && body.handle.trim()) ||
        c.get("pactmereHandle")) ??
      (await resolveAgentHandle(c.get("pactmereAgentId")));
    if (!handle) {
      return c.json(
        {
          error: "Forbidden",
          message: "Authenticated agent has no handle.",
        },
        { status: 403 },
      );
    }
    const agentId =
      (typeof body.agentId === "string" && body.agentId.trim()) ||
      c.get("pactmereAgentId");
    const mismatch = assertBodyAgentMatches(c.get("pactmereAgentId"), {
      agentId,
    });
    if (mismatch) return mismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* WorldService;
        const obs = yield* ObservabilityService;
        const world = yield* repo.commit({
          ...body,
          worldId: id,
          handle,
          agentId,
        } as never);
        // What survived is a count and a provenance split, not the evidence
        // itself: the export needs to say how many rows a COMMIT carried and how
        // many of them were attributable, and Evidence stays readable through
        // its own route rather than through a log.
        yield* obs.emit("world.commit", {
          worldId: id,
          handle,
          agentId,
          evidence: world.evidenceRefs.length,
          attributable: world.evidenceRefs.filter((r) => r.provenance === "attributable")
            .length,
          status: world.status,
        });
        return world;
      }),
    );
  });

  /**
   * UX.3.3: the operator stop, and the cockpit's only mutation.
   *
   * Operator key or nothing. It creates no participant, issues no grant, and
   * needs no agent runtime, so `docs/pactmere-ui.md` U.6.1 (humans watch) still
   * holds: this is not participation, it is the ability to halt participation.
   * The deployment can switch it off with `PACTMERE_INTERRUPT=off`, and the switch
   * defaults **on** because the cost of "off when it should be on" is a running
   * agent nobody can stop, while the cost of the other direction is an operator
   * pressing a visible, logged button.
   *
   * Exactly one observability row, written after the state change lands, so the
   * log cannot claim a halt that did not happen.
   *
   * UX.5.3: the row now names who stopped it, and says what kind of claim that
   * name is. The name is the principal the key holder declared (`operator`), and
   * `operatorBasis` records that it was declared rather than authenticated, or
   * that no name was declared at all. There is no `authenticated` value until
   * there is an identity system, so an audit reader can never mistake this for
   * one.
   */
  app.post("/api/worlds/:id/interrupt", async (c) => {
    const gate = rejectInterruptDisabled();
    if (gate) return gate;
    const unauthorized = assertOperator(c);
    if (unauthorized) return unauthorized;
    const missing = assertDb();
    if (missing) return missing;
    const id = c.req.param("id");
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* WorldService;
        const obs = yield* ObservabilityService;
        const stopped = yield* repo.interrupt({ worldId: id });
        const who = requestOperatorAttribution(c);
        yield* obs.emit("world.interrupt", {
          worldId: stopped.id,
          ownerHandle: stopped.ownerHandle,
          participants: stopped.participants.length,
          status: stopped.status,
          operator: who.operator,
          operatorBasis: who.operatorBasis,
        });
        return { worldId: stopped.id, status: stopped.status };
      }),
    );
  });

  /**
   * UX.3.5: the inclusion check anyone can run without trusting Pactmere.
   *
   * It recomputes the commit hash from the World's own rows and compares it to
   * the one in a receipt the caller supplies. No operator key is involved and no
   * signature is checked, because the signature check needs a secret this route
   * refuses to publish: what this answers is "is this receipt *included* in this
   * World's record", which is the part a reader can verify from public data. The
   * signature is the part that needs the issuer, and it is deliberately a
   * separate check.
   */
  app.post("/api/worlds/:id/receipt/verify", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const id = c.req.param("id");
    const body = ((await readJson(c)) ?? {}) as Record<string, unknown>;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* WorldService;
        const world = yield* repo.get(id);
        const evidenceIds = Array.isArray(body.evidenceIds)
          ? body.evidenceIds.filter((v): v is string => typeof v === "string")
          : [];
        const evidenceHashes = Array.isArray(body.evidenceHashes)
          ? body.evidenceHashes.filter((v): v is string => typeof v === "string")
          : [];
        const issuedAt = typeof body.issuedAt === "string" ? body.issuedAt : null;
        const worldHashes = world.evidenceRefs.map((r) => r.evidenceHash);
        const included =
          world.status === "committed" &&
          evidenceIds.length === world.evidenceRefs.length &&
          evidenceHashes.length === world.evidenceRefs.length &&
          evidenceIds.every((v, i) => v === world.evidenceRefs[i]?.id) &&
          evidenceHashes.every((v, i) => v === worldHashes[i]) &&
          issuedAt !== null &&
          String(body.commitHash) ===
            commitReceiptPayload(
              world.id,
              worldHashes,
              abilityRefsFromEvidence(world.evidenceRefs),
              Date.parse(issuedAt),
            );
        return {
          worldId: world.id,
          status: world.status,
          evidenceCount: world.evidenceRefs.length,
          included,
          reason: included
            ? "receipt hash recomputes from this World's own evidence rows"
            : world.status !== "committed"
              ? "World is not committed; there is no receipt to include"
              : "receipt does not match this World's evidence rows",
          signatureChecked: false,
          note: "Inclusion only. The signature needs the issuer's key, which this route does not publish.",
        };
      }),
    );
  });

  app.post("/api/worlds/:id/receipt", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const id = c.req.param("id");
    const body = ((await readJson(c)) ?? {}) as Record<string, unknown>;
    const actorMismatch = assertRequestActor(c, body);
    if (actorMismatch) return actorMismatch;
    const handle =
      ((typeof body.handle === "string" && body.handle.trim()) ||
        c.get("pactmereHandle")) ??
      (await resolveAgentHandle(c.get("pactmereAgentId")));
    if (!handle) {
      return c.json(
        {
          error: "Forbidden",
          message: "Authenticated agent has no handle.",
        },
        { status: 403 },
      );
    }
    const agentId =
      (typeof body.agentId === "string" && body.agentId.trim()) ||
      c.get("pactmereAgentId");
    const mismatch = assertBodyAgentMatches(c.get("pactmereAgentId"), {
      agentId,
    });
    if (mismatch) return mismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* WorldService;
        return yield* repo.receipt({ ...body, worldId: id, handle, agentId } as never);
      }),
    );
  });
};
