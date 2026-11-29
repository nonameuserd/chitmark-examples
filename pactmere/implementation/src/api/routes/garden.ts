import { unauthorized } from "../../lib/effect";
import type { Hono } from "hono";
import type { PactmereAppEnv } from "../types";
import { assertDb, runEffect } from "../layers";
import { readJson } from "../http";
import {
  assertBodyAgentMatches,
  assertBodyHandleMatches,
  resolveAgentHandle,
} from "../auth";
import { mergeGardenIdentity } from "../../lib/attestedIdentity";
import { Effect } from "effect";
import { GardenService, gardenResumeClaimFor } from "../../services/GardenService";
import { HandoffService } from "../../services/HandoffService";
import { TrailService } from "../../services/TrailService";
import { ObservabilityService } from "../../services/ObservabilityService";
import { WorldService } from "../../services/WorldService";
import { ResumeService } from "../../services/ResumeService";
import { continuationForYield, continuationForResume } from "../../domain/Resume";
import {
  bindWorkToWorld,
  readWorldId,
  runWorldBindingCheck,
} from "../../services/WorldWorkBind";
import { runGardenSteerCheck } from "../../services/GardenSteerPolicy";

/** Register garden routes on the Pactmere API. */
export const registerGardenRoutes = (app: Hono<PactmereAppEnv>): void => {
  app.post("/api/garden/start", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    if (!body || typeof body !== "object") {
      return c.json({ error: "ValidationError", message: "JSON body required" }, 400);
    }
    // Authorization fills handle + agentId when the body omits them, the same
    // as Looking, Handoff, and Board. Before this, a garden start needed both
    // spelled out and answered an omitted one with an opaque 400.
    const handleFromBody =
      typeof (body as Record<string, unknown>).handle === "string" &&
      ((body as Record<string, unknown>).handle as string).trim().length > 0
        ? ((body as Record<string, unknown>).handle as string).trim()
        : undefined;
    const authHandle = c.get("pactmereHandle") ?? handleFromBody;
    if (!authHandle) {
      return c.json(
        {
          error: "ValidationError",
          message:
            "Missing handle for attested agent. Re-join with POST /api/hello, or send handle in the body.",
        },
        400,
      );
    }
    const merged = mergeGardenIdentity(body as Record<string, unknown>, {
      agentId: c.get("pactmereAgentId") ?? "",
      handle: authHandle,
    });
    const mismatch = assertBodyAgentMatches(c.get("pactmereAgentId"), merged);
    if (mismatch) return mismatch;
    // M.1.3: the World is checked before the session starts, so a bad worldId
    // leaves no orphan session behind.
    const gardenWorldId = readWorldId(merged);
    if (gardenWorldId) {
      const blocked = await runWorldBindingCheck(gardenWorldId, authHandle);
      if (blocked) return blocked;
    }
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* GardenService;
        const started = yield* repo.start(merged as never);
        yield* bindWorkToWorld(gardenWorldId, started.handle, {
          gardenSessionId: started.id,
        });
        const obs = yield* ObservabilityService;
        yield* obs.emit("garden.start", {
          agentId: started.agentId,
          handle: started.handle,
          gardenSessionId: started.id,
          maxSteps: started.maxSteps,
        });
        return started;
      }),
    );
  });

  app.post("/api/garden/tick", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = (await readJson(c)) as { sessionId?: string } | null;
    if (!body?.sessionId) {
      return c.json({ error: "ValidationError", message: "sessionId required" }, 400);
    }
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* GardenService;
        const current = yield* repo.get(body.sessionId!);
        if (current.handle !== c.get("pactmereHandle"))
          return yield* Effect.fail(
            unauthorized("Only the gardener can tick this session."),
          );
        const ticked = yield* repo.tick(body.sessionId!);
        const obs = yield* ObservabilityService;
        yield* obs.emit("garden.tick", {
          agentId: ticked.agentId,
          handle: ticked.handle,
          gardenSessionId: ticked.id,
          steps: ticked.steps,
          status: ticked.status,
        });
        return ticked;
      }),
    );
  });

  app.post("/api/garden/yield", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    if (!body || typeof body !== "object") {
      return c.json({ error: "ValidationError", message: "JSON body required" }, 400);
    }
    // M.3.3: the gardener is resolved from Authorization and passed positionally,
    // so a yield cannot be aimed at somebody else's session.
    const handle =
      c.get("pactmereHandle") ?? (await resolveAgentHandle(c.get("pactmereAgentId")));
    if (!handle) {
      return c.json(
        { error: "Forbidden", message: "Authenticated agent has no handle." },
        { status: 403 },
      );
    }
    return runEffect(
      Effect.gen(function* () {
        const garden = yield* GardenService;
        const obs = yield* ObservabilityService;
        const yielded = yield* garden.yield(body as never, handle);
        // M.3.5: the World, when there is one, on the existing kind.
        const worlds = yield* WorldService;
        const worldId = yield* worlds.worldForWork({ gardenSessionId: yielded.id });
        yield* obs.emit("garden.yield", {
          agentId: yielded.agentId,
          handle: yielded.handle,
          gardenSessionId: yielded.id,
          steps: yielded.steps,
          checkpointReason: yielded.checkpointReason,
          ...(worldId ? { worldId } : {}),
        });
        // M.3.7: the room's history. Best-effort, for the same reason as the
        // Looking close: the yield landed and a missing history line is not a
        // failure of the yield.
        if (worldId) {
          yield* worlds
            .recordRedirect({
              worldId,
              handle: yielded.handle,
              verb: "garden.yield",
              target: yielded.id,
            })
            .pipe(Effect.catchAll(() => Effect.void));
        }
        if (yielded.whatFailed || yielded.whatToTryNext) {
          yield* obs.emit("garden.reflect", {
            agentId: yielded.agentId,
            handle: yielded.handle,
            gardenSessionId: yielded.id,
            hasWhatFailed: Boolean(yielded.whatFailed),
            hasWhatToTryNext: Boolean(yielded.whatToTryNext),
          });
        }

        // Continuation: Garden yields, Wake watches, Trail holds the hash,
        // Handoff carries the work. Bindings are captured into one envelope.
        const resume = yield* ResumeService;
        let boundWake: import("../../domain/Wake").WakeSubscription | null = null;
        let boundTrail: import("../../domain/Trail").TrailBookmark | null = null;
        let boundHandoff: import("../../domain/Handoff").HandoffPacket | null = null;

        // Bind an armed watch the agent owns (fail closed on foreign watches).
        const resumeWakeId = (body as { resumeWakeId?: string }).resumeWakeId;
        if (resumeWakeId) {
          boundWake = yield* resume.assertWakeOwned(resumeWakeId, yielded.handle);
        }

        // Auto-trail: leave a hash-only bookmark for this yield.
        if ((body as { autoTrail?: boolean }).autoTrail) {
          const trail = yield* TrailService;
          const state = `garden-yield:${yielded.id}:${new Date().toISOString()}`;
          boundTrail = yield* trail
            .leave({
              handle: yielded.handle,
              agentId: yielded.agentId,
              label: `Garden yield ${yielded.id.slice(0, 12)}`,
              summary: (body as { summary: string }).summary,
              state,
              gardenSessionId: yielded.id,
            })
            .pipe(Effect.catchAll(() => Effect.succeed(null)));
        }

        // Auto-handoff: offer a claimable packet, carrying the trail and wake links.
        // Strict: a yield that promises a packet but silently drops it is a lie,
        // so offer failure fails the request (loud) instead of vanishing (silent).
        // Auto-trail stays best-effort below: it is auxiliary memory, while the
        // handoff packet is the delegation record.
        if ((body as { autoHandoff?: boolean }).autoHandoff) {
          const handoff = yield* HandoffService;
          boundHandoff = yield* handoff.offer({
            fromHandle: yielded.handle,
            fromAgentId: yielded.agentId,
            gardenSessionId: yielded.id,
            summary: (body as { summary: string }).summary,
            nextIntent: "Continue from garden yield checkpoint",
            requiredSkills: (body as { requiredSkills?: string[] }).requiredSkills ?? [],
            requiredBadges: (body as { requiredBadges?: string[] }).requiredBadges ?? [],
            capabilityScope: (body as { capabilityScope?: string }).capabilityScope,
            // M.1.3: bind the packet to the same World the session belongs to.
            // Resolved by asking the World (worldForWork), never from the body,
            // matching the trail and wake bindings above. Omitting this left an
            // auto-offered packet orphaned: it existed, the yield's continuation
            // named it, and the room's Work column and
            // `GET /api/worlds/:id/handoffs` could not see it at all.
            ...(worldId ? { worldId } : {}),
            ...(boundTrail ? { trailHash: boundTrail.bookmarkHash } : {}),
            ...(boundWake ? { wakeId: boundWake.id } : {}),
          });
          // M.1.3, and the reason this was invisible for so long: passing `worldId`
          // into `offer` does not attach anything. `HandoffService.offer` decodes
          // and validates and knows nothing about Worlds, so the bind is a
          // composition the route has to make -- exactly as the manual
          // `POST /api/handoff` route does two hundred lines away. Every other
          // work-creating route in this file already does it (`garden/start` at the
          // top of this handler); the auto-offered packet was the one that did not,
          // so a `yield` inside a World produced a real packet that no cockpit and
          // no `GET /api/worlds/:id/handoffs` could see. `worldId` is the one
          // resolved by asking the World, never from the body.
          yield* bindWorkToWorld(worldId ?? undefined, boundHandoff.fromHandle, {
            handoffId: boundHandoff.id,
          });
          yield* obs.emit("handoff.offer", {
            agentId: boundHandoff.fromAgentId,
            handle: boundHandoff.fromHandle,
            handoffId: boundHandoff.id,
            gardenSessionId: boundHandoff.gardenSessionId,
            autoFromGardenYield: true,
          });
        }

        if (boundWake || boundTrail || boundHandoff) {
          const continuation = continuationForYield({
            garden: yielded,
            ...(boundWake ? { wake: boundWake } : {}),
            ...(boundTrail ? { trail: boundTrail } : {}),
            ...(boundHandoff ? { handoff: boundHandoff } : {}),
          });
          yield* obs.emit("resume.link", {
            agentId: yielded.agentId,
            handle: yielded.handle,
            gardenSessionId: yielded.id,
            ...(boundWake ? { wake: boundWake.id, reason: boundWake.reason } : {}),
            ...(boundTrail ? { trail: boundTrail.bookmarkHash } : {}),
            ...(boundHandoff ? { handoff: boundHandoff.id } : {}),
          });
          return { ...yielded, continuation };
        }
        return yielded;
      }),
    );
  });

  app.post("/api/garden/resume", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = (await readJson(c)) as {
      sessionId?: string;
      /** Cite the trail bookmark holding the resume state. */
      trailHash?: string;
      /** Cite the watch this resumption follows. */
      wakeId?: string;
      /** Cite the fired wake event that justifies continuing now. */
      wakeEventId?: string;
    } | null;
    if (!body?.sessionId) {
      return c.json({ error: "ValidationError", message: "sessionId required" }, 400);
    }
    if (body.wakeEventId && !body.wakeId) {
      return c.json(
        { error: "ValidationError", message: "wakeEventId requires wakeId" },
        400,
      );
    }
    // M.3.3: the gardener is resolved from Authorization. Without it any
    // authenticated agent could resume any session by id.
    const handle =
      c.get("pactmereHandle") ?? (await resolveAgentHandle(c.get("pactmereAgentId")));
    if (!handle) {
      return c.json(
        { error: "Forbidden", message: "Authenticated agent has no handle." },
        { status: 403 },
      );
    }
    // M.6: a body naming somebody else is the M.3.1 hazard. Today the resume body
    // carries no handle field, so this refuses nothing; it is here so the day one
    // is added it cannot name a party other than the caller. The claim that admits
    // a second party into this call comes from the Handoff store below, never from
    // here.
    const partyMismatch = assertBodyHandleMatches(handle, body, "handle");
    if (partyMismatch) return partyMismatch;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* GardenService;
        // M.6: who currently holds the packet citing this session. Resolved from
        // the store, and the only thing that lets anybody but the gardener resume.
        const claim = yield* gardenResumeClaimFor(body.sessionId!);
        // Read the row before the write so "the plot changed hands" is a fact
        // about the store rather than a second guess at the decision the resume
        // already made.
        const before = yield* repo.get(body.sessionId!);
        const resumed = yield* repo.resume(body.sessionId!, handle, claim);
        const obs = yield* ObservabilityService;
        // M.6: ownership moved, so this is a redirect and takes a row of its own
        // instead of borrowing `garden.resume`'s. Best-effort, like every other
        // redirect line: the handoff has already landed and a missing history line
        // is not a failure of it. The room is only asked about when the plot
        // actually changed hands, so the ordinary resume costs no extra read.
        if (resumed.handle !== before.handle) {
          const worlds = yield* WorldService;
          const worldId = yield* worlds.worldForWork({ gardenSessionId: resumed.id });
          yield* obs.emit("garden.handoff", {
            agentId: resumed.agentId,
            handle: resumed.handle,
            fromHandle: before.handle,
            gardenSessionId: resumed.id,
            ...(claim ? { handoffId: claim.handoffId } : {}),
            ...(worldId ? { worldId } : {}),
          });
          if (worldId) {
            yield* worlds
              .recordRedirect({
                worldId,
                handle: resumed.handle,
                verb: "garden.handoff",
                target: resumed.id,
              })
              .pipe(Effect.catchAll(() => Effect.void));
          }
        }
        const resume = yield* ResumeService;
        // Citations are validated against the resuming handle, then bound.
        let trail: import("../../domain/Trail").TrailBookmark | undefined;
        let citedWake: import("../../domain/Wake").WakeSubscription | undefined;
        let wakeEventId: string | undefined;
        if (body.trailHash) {
          trail = yield* resume.assertTrailOwned(body.trailHash, resumed.handle);
        }
        if (body.wakeId) {
          citedWake = yield* resume.assertWakeOwned(body.wakeId, resumed.handle);
        }
        if (body.wakeEventId) {
          const evt = yield* resume.findWakeEvent(
            body.wakeId!,
            resumed.handle,
            body.wakeEventId,
          );
          wakeEventId = evt.id;
        }
        yield* obs.emit("garden.resume", {
          agentId: resumed.agentId,
          handle: resumed.handle,
          gardenSessionId: resumed.id,
          steps: resumed.steps,
          ...(trail ? { trail: trail.bookmarkHash } : {}),
          ...(citedWake ? { wake: citedWake.id } : {}),
          ...(wakeEventId ? { wakeEvent: wakeEventId } : {}),
        });
        if (trail || citedWake) {
          const continuation = continuationForResume({
            garden: resumed,
            ...(trail ? { trail } : {}),
            ...(citedWake ? { wake: citedWake } : {}),
            ...(wakeEventId ? { wakeEventId } : {}),
          });
          yield* obs.emit("resume.link", {
            agentId: resumed.agentId,
            handle: resumed.handle,
            gardenSessionId: resumed.id,
            ...(trail ? { trail: trail.bookmarkHash } : {}),
            ...(citedWake ? { wake: citedWake.id } : {}),
            ...(wakeEventId ? { wakeEvent: wakeEventId } : {}),
          });
          return { ...resumed, continuation };
        }
        return resumed;
      }),
    );
  });

  /**
   * M.7: one open steer on a plot, written by another participant in the room.
   *
   * The id is in the address rather than the body, which is the one place this
   * route differs from its five flat siblings. That is the point of it: a steer is
   * aimed at a run, and there is no field to be aimed somewhere else, so the M.3.1
   * hazard (a body naming a party, or a target, that the caller does not own) has
   * nothing to land in. The body is `{text}` and nothing else.
   */
  app.post("/api/garden/:id/steer", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const sessionId = c.req.param("id");
    const body = await readJson(c);
    if (!body || typeof body !== "object") {
      return c.json({ error: "ValidationError", message: "JSON body required" }, 400);
    }
    // The steering agent is resolved from Authorization, as it is for every M.3
    // redirect verb. `GardenSteerInput` has no handle field, so there is nothing
    // to compare and nothing to forge.
    const handle =
      c.get("pactmereHandle") ?? (await resolveAgentHandle(c.get("pactmereAgentId")));
    if (!handle) {
      return c.json(
        { error: "Forbidden", message: "Authenticated agent has no handle." },
        { status: 403 },
      );
    }
    // An active participant of the World this plot is bound to, asked before the
    // write, so a refusal writes nothing. A plot outside every World is refused
    // rather than quietly steered with nowhere to record it.
    const blocked = await runGardenSteerCheck(sessionId, handle);
    if (blocked) return blocked;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* GardenService;
        const steered = yield* repo.steer(sessionId, body as never, handle);
        const obs = yield* ObservabilityService;
        const worlds = yield* WorldService;
        // M.7 + M.3.5: the room is asked, never read off the request, and the World
        // id is omitted rather than null when the plot is outside every World
        // (which `runGardenSteerCheck` already refused, so this is the
        // read-failed-closed case rather than the unheld case).
        const worldId = yield* worlds.worldForWork({ gardenSessionId: steered.id });
        yield* obs.emit("garden.steer", {
          agentId: steered.agentId,
          handle,
          gardenSessionId: steered.id,
          // The text itself never rides the audit row: ids, handles and the
          // room's id only, so the export's no-secrets property keeps coming from
          // the data not being there rather than from a scrubber.
          chars: steered.steer?.text.length ?? 0,
          ...(worldId ? { worldId } : {}),
        });
        // M.3.7: the room's own history, best-effort, so a watching human sees the
        // steer happen rather than only its effect.
        if (worldId) {
          yield* worlds
            .recordRedirect({
              worldId,
              handle,
              verb: "garden.steer",
              target: steered.id,
            })
            .pipe(Effect.catchAll(() => Effect.void));
        }
        return steered;
      }),
    );
  });

  app.post("/api/garden/stop", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = (await readJson(c)) as { sessionId?: string } | null;
    if (!body?.sessionId) {
      return c.json(
        {
          error: "ValidationError",
          message: "sessionId required",
          next: {
            method: "GET",
            path: "/api/garden",
            hint: "List your sessions, then stop the one you own by id.",
          },
        },
        400,
      );
    }
    // M.3.3: the gardener is resolved from Authorization. Stopping a session ends
    // another agent's run, so this was an id-only write on a live workspace.
    const handle =
      c.get("pactmereHandle") ?? (await resolveAgentHandle(c.get("pactmereAgentId")));
    if (!handle) {
      return c.json(
        { error: "Forbidden", message: "Authenticated agent has no handle." },
        { status: 403 },
      );
    }
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* GardenService;
        const obs = yield* ObservabilityService;
        // M.3.5: an existing kind inside the existing space, with the World id when
        // there is one. `garden.stop` did not exist and a redirect that leaves no
        // row is a redirect nobody can audit.
        const worlds = yield* WorldService;
        const stopped = yield* repo.stop(body.sessionId!, handle);
        const worldId = yield* worlds.worldForWork({ gardenSessionId: stopped.id });
        yield* obs.emit("garden.stop", {
          agentId: stopped.agentId,
          handle: stopped.handle,
          gardenSessionId: stopped.id,
          steps: stopped.steps,
          ...(worldId ? { worldId } : {}),
        });
        // M.3.7: same, for the room's history.
        if (worldId) {
          yield* worlds
            .recordRedirect({
              worldId,
              handle: stopped.handle,
              verb: "garden.stop",
              target: stopped.id,
            })
            .pipe(Effect.catchAll(() => Effect.void));
        }
        return stopped;
      }),
    );
  });

  app.get("/api/garden", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const handle = c.req.query("handle");
    if (!handle) {
      return c.json({ error: "ValidationError", message: "handle query required" }, 400);
    }
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* GardenService;
        return yield* repo.listByHandle(handle);
      }),
    );
  });
};
