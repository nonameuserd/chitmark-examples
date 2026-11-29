import type { Hono } from "hono";
import type { PactmereAppEnv } from "../types";
import { assertDb, runApiEither, runEffect } from "../layers";
import { parseSinceCursor, readJson } from "../http";
import {
  assertSwarmMembership,
  assertBodyAgentMatches,
  assertBodyHandleMatches,
} from "../auth";
import { Effect, Option, Schema } from "effect";
import { ShortlistQuery, readAgentShortlist } from "../../services/AgentShortlist";
import { validationError } from "../../lib/effect";
import {
  envelopeExpiry,
  pactmereEnvelope,
  pactmereOriginFromEnv,
  nextForLooking,
  withPactmereEnvelope,
} from "../../lib/pactmereArtifact";
import { PresenceService } from "../../services/PresenceService";
import { WorldService } from "../../services/WorldService";
import type { AppError } from "../../lib/effect";
import { notFound } from "../../lib/effect";
import { LookingService, enrichMatchCandidates } from "../../services/LookingService";
import type { LookingCandidate } from "../../services/LookingService";
import {
  scoreLookingMatch,
  computeCapabilityStatus,
  MATCH_DIMENSIONS,
} from "../../domain/Looking";
import { ObservabilityService } from "../../services/ObservabilityService";
import { mergeLookingIdentity } from "../../lib/attestedIdentity";
import { agents, presence } from "../../db/schema";
import { withAvailabilityRoster } from "../../services/AvailabilityService";
import {
  bindWorkToWorld,
  readWorldId,
  runWorldBindingCheck,
  workWorldClaimMismatch,
} from "../../services/WorldWorkBind";

/**
 * The World holding this work, or null. A route-level read rather than a `yield*`,
 * because route handlers are not Effect generators; the failure it can hit is a
 * database error, and a close whose attribution could not be read should still
 * close rather than fail.
 */
const resolveWorkWorld = async (
  _unused: string,
  ids: { lookingId?: string; handoffId?: string; gardenSessionId?: string },
): Promise<string | null> => {
  const result = await runApiEither(
    Effect.gen(function* () {
      const worlds = yield* WorldService;
      return yield* worlds.worldForWork(ids);
    }) as Effect.Effect<string | null, AppError, never>,
  );
  return result._tag === "Left" ? null : result.right;
};

/**
 * Viewer-safe projection of a ranked candidate for the read-only "why this
 * actor" read.
 *
 * Two things are deliberately dropped. The `agentId` on the roster entry, which
 * is an identity internal that no public read publishes (the SPA carries zero
 * `agt_`, by pin). And the raw numeric `score`: Pactmere routes on attributable
 * Evidence, not on an opaque percentage, so the honest signals are the counts
 * and the disclosed dimensions, and the order of the array already carries the
 * ranking. Everything that remains (handle, actor type, activity, attested,
 * and the standing's evidence counts, badges, identity level, adjacency) is
 * already public through `GET /api/looking`, `GET /api/presence`, and
 * `GET /api/evidence`.
 */
export const projectLookingCandidate = (
  candidate: LookingCandidate,
): {
  handle: string;
  actorType: string;
  activity: string;
  attested: boolean;
  standing: Omit<LookingCandidate["standing"], never>;
} => ({
  handle: candidate.entry.handle,
  actorType: candidate.entry.actorType,
  activity: candidate.entry.activity,
  attested: candidate.entry.attested,
  standing: candidate.standing,
});

/** Register looking routes on the Pactmere API. */
export const registerLookingRoutes = (app: Hono<PactmereAppEnv>): void => {
  app.get("/api/looking/:id/shortlist", async (c) => {
    c.header("Cache-Control", "no-store");
    c.header("X-Robots-Tag", "noindex, noarchive");
    const missing = assertDb();
    if (missing) return missing;
    return runEffect(
      Effect.gen(function* () {
        const query = yield* Schema.decodeUnknown(ShortlistQuery)(c.req.query()).pipe(
          Effect.mapError(() =>
            validationError("limit must be a whole number from 1 to 5."),
          ),
        );
        return yield* readAgentShortlist(c.req.param("id"), query);
      }),
    );
  });
  app.post("/api/looking", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    if (!body || typeof body !== "object") {
      return c.json({ error: "ValidationError", message: "JSON body required" }, 400);
    }
    const bodyRec = body as Record<string, unknown>;
    const handleFromBody =
      typeof bodyRec.handle === "string" && bodyRec.handle.trim().length > 0
        ? bodyRec.handle.trim()
        : undefined;
    // M.1.3 (World bind) and M.3.2 (the world lookup that names the room) both
    // need an owner handle. So does the World bind check itself. Authorization is
    // the source, and the body is the fallback for an unattributed caller.
    const authHandle =
      c.get("pactmereHandle") ??
      handleFromBody ??
      (typeof (bodyRec as { fromHandle?: unknown }).fromHandle === "string"
        ? (bodyRec as { fromHandle: string }).fromHandle.trim() || undefined
        : undefined);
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
    const merged = mergeLookingIdentity(bodyRec, {
      agentId: c.get("pactmereAgentId"),
      handle: authHandle,
    });
    const mismatch = assertBodyAgentMatches(c.get("pactmereAgentId"), merged);
    if (mismatch) return mismatch;
    // Optional swarm link: the poster must already be a member. Services
    // pass swarmId through (parallel task owns persistence); this guard
    // fails closed here either way.
    const lookingSwarmId =
      typeof (merged as Record<string, unknown>).swarmId === "string" &&
      ((merged as Record<string, unknown>).swarmId as string).trim().length > 0
        ? ((merged as Record<string, unknown>).swarmId as string).trim()
        : null;
    if (lookingSwarmId) {
      const blocked = await assertSwarmMembership(lookingSwarmId, authHandle);
      if (blocked) return blocked;
    }
    // M.1.3: the World is checked before the intent is written, so a bad worldId
    // cannot leave an intent behind that no cockpit lists.
    const lookingWorldId = readWorldId(merged);
    if (lookingWorldId) {
      const blocked = await runWorldBindingCheck(lookingWorldId, authHandle);
      if (blocked) return blocked;
    }
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* LookingService;
        const intent = yield* repo.post(merged as never);
        yield* bindWorkToWorld(lookingWorldId, intent.handle, { lookingId: intent.id });
        const obs = yield* ObservabilityService;
        yield* obs.emit("looking.post", {
          agentId: intent.agentId,
          handle: intent.handle,
          intentId: intent.id,
          skills: intent.skills,
          urgency: intent.urgency,
        });
        return intent;
      }),
    );
  });

  app.get("/api/looking", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const skill = c.req.query("skill");
    const since = parseSinceCursor(c);
    const origin = pactmereOriginFromEnv(c.env?.PACTMERE_ORIGIN);
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* LookingService;
        const open = yield* repo.listOpen(skill as never);
        const intents =
          since === null ? open : open.filter((i) => i.createdAt.getTime() > since);
        return intents.map((intent) =>
          withPactmereEnvelope(
            intent,
            pactmereEnvelope(
              origin,
              "looking",
              intent.id,
              nextForLooking(intent),
              envelopeExpiry(intent.expiresAt),
            ),
          ),
        );
      }),
    );
  });

  app.post("/api/looking/close", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = (await readJson(c)) as {
      intentId?: string;
      handle?: string;
      matchedHandle?: string;
      /**
       * M.3.2: optional, and checked against the World that holds the intent. A
       * close is a redirect, and a redirect in a room says which room.
       */
      worldId?: string;
    } | null;
    // Identity from Auth fills handle when omitted (same F family as post).
    const handle = body?.handle?.trim() || c.get("pactmereHandle") || undefined;
    if (!body?.intentId || !handle) {
      return c.json(
        {
          error: "ValidationError",
          message:
            "intentId required; handle required (or Authorization after POST /api/hello, which fills it)",
          // M.3.2: this 400 carried no next, which is the one answer an agent
          // cannot act on when it has lost the intent id.
          next: {
            method: "GET",
            path: "/api/looking",
            hint: "List your open intents, then close the one you posted with its id.",
          },
        },
        400,
      );
    }
    // M.3.2 + M.3.1: the poster is the body handle checked against the attested
    // one, so a stranger cannot close an intent by naming its poster. Omitting the
    // handle is still fine: Authorization filled it, so the two agree by
    // construction and the service's own poster check is the backstop.
    const party = assertBodyHandleMatches(c.get("pactmereHandle"), body, "handle");
    if (party) return party;
    const claimedWorldId = typeof body.worldId === "string" ? body.worldId.trim() : "";
    if (claimedWorldId) {
      const mismatch = await workWorldClaimMismatch(claimedWorldId, {
        lookingId: body.intentId,
      });
      if (mismatch) return mismatch;
    }
    // M.3.5: the World is resolved here, at the composition point, and handed to
    // the repo so the **one** `looking.close` row carries it. Emitting a second
    // row from the route would double the audit trail for a single close, and
    // "prefer the existing emit kind" means the existing row, not a new one.
    const worldId = await resolveWorkWorld(body.intentId, { lookingId: body.intentId });
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* LookingService;
        const closed = yield* repo.close(body.intentId!, handle, body.matchedHandle, {
          ...(worldId ? { worldId } : {}),
        });
        // M.3.7: the room's history, so a watching human sees the close without the
        // operator key the Observability read needs. Best-effort on its own layer:
        // the close already landed, and losing a line of history is not a reason to
        // tell the caller the close failed.
        if (worldId) {
          yield* Effect.serviceOption(WorldService).pipe(
            Effect.flatMap((opt) =>
              Option.isSome(opt)
                ? opt.value
                    .recordRedirect({
                      worldId,
                      handle: closed.handle,
                      verb: "looking.close",
                      target: closed.id,
                    })
                    .pipe(Effect.catchAll(() => Effect.void))
                : Effect.void,
            ),
          );
        }
        return closed;
      }),
    );
  });

  app.post("/api/looking/match", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = (await readJson(c)) as {
      intentId?: string;
      lookingId?: string;
      filter?: unknown;
    } | null;
    const intentId = body?.intentId ?? body?.lookingId;
    if (!intentId) {
      return c.json(
        { error: "ValidationError", message: "intentId (or lookingId) required" },
        400,
      );
    }
    return runEffect(
      Effect.gen(function* () {
        const looking = yield* LookingService;
        const presence = yield* PresenceService;
        // Roster read is best-effort: a presence outage must not 503 match.
        // Empty roster yields nextGap.empty_match so agents can still offer hard_gap.
        const roster = yield* presence
          .listRoster(body?.filter as never)
          .pipe(Effect.catchTag("DatabaseError", () => Effect.succeed([] as const)));
        // Availability adds suppliers into the candidate pool; floors and
        // ranking stay on Looking/evidence (availability confers no rank).
        const rosterWithSupply = yield* withAvailabilityRoster(roster);
        const matched = yield* looking.match(intentId, rosterWithSupply);
        const obs = yield* ObservabilityService;
        yield* obs.emit("looking.match", {
          agentId: matched.intent.agentId,
          handle: matched.intent.handle,
          intentId: matched.intent.id,
          candidateCount: matched.candidates.length,
        });
        return matched;
      }),
    );
  });

  /**
   * Read-only "why this actor": the candidates an intent would surface, with the
   * same demonstrated-work standing `POST /api/looking/match` computes, but
   * **without the side effects**. `match` renews the intent's lease and emits a
   * `looking.match` audit row, which makes it an agent verb; this read watches
   * and changes nothing, so a human cockpit (or a curious agent) can see the
   * reasons an actor ranks without acting on the intent.
   *
   * Composed at the route, not a repo method and not a table: exactly the
   * `FleetCounters` pattern. It persists nothing, so it is a public read by the
   * same parity argument as `GET /api/looking` and `GET /api/evidence` (every
   * field it returns is already published by one of those), and it takes
   * `assertDb` because it reads the store. No numeric score and no `agentId`
   * leave here (see `projectLookingCandidate`); the reasons are the evidence counts and
   * the disclosed `MATCH_DIMENSIONS`.
   */
  app.get("/api/looking/:id/candidates", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const intentId = c.req.param("id");
    return runEffect(
      Effect.gen(function* () {
        const looking = yield* LookingService;
        // A stale or closed intent id is the expected answer for an ephemeral
        // surface, so the 404 names where to look next rather than dead-ending.
        const intent = yield* looking.getById(intentId).pipe(
          Effect.catchIf(
            (e): e is Extract<AppError, { _tag: "NotFound" }> => e._tag === "NotFound",
            (e) =>
              Effect.fail(
                notFound(e.message, {
                  method: "GET",
                  path: "/api/looking",
                  hint: "List open intents; this id may have expired, matched, or closed.",
                }),
              ),
          ),
        );
        const presence = yield* PresenceService;
        // Best-effort roster, same as match: a presence outage yields an empty
        // candidate set (capabilityStatus "none"), never a 503 on a watch read.
        const roster = yield* presence
          .listRoster()
          .pipe(Effect.catchTag("DatabaseError", () => Effect.succeed([] as const)));
        const rosterWithSupply = yield* withAvailabilityRoster(roster);
        const scored = rosterWithSupply
          .map((entry) => ({ entry, score: scoreLookingMatch(intent, entry) }))
          .sort((a, b) => b.score - a.score);
        const candidates = yield* enrichMatchCandidates(intent, scored);
        return {
          intentId: intent.id,
          skills: intent.skills,
          requiredBadges: intent.requiredBadges,
          candidates: candidates.map(projectLookingCandidate),
          capabilityStatus: computeCapabilityStatus(candidates),
          // Disclosed so a reader re-derives the ranking rather than trusting it.
          dimensions: MATCH_DIMENSIONS,
        };
      }),
    );
  });
};
