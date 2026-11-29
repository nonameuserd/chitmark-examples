import { Effect } from "effect";
import {
  WorldSnapshot,
  WorldWorkSummary,
  WorldParticipantView,
  WorldEvidenceView,
  WorldSandboxView,
  WORLD_SNAPSHOT_WORK_PER_SURFACE,
  WORLD_SNAPSHOT_EVIDENCE,
} from "../domain/World";
import { WorldService } from "./WorldService";
import { LookingService } from "./LookingService";
import { HandoffService } from "./HandoffService";
import { GardenService } from "./GardenService";
import { EvidenceService } from "./EvidenceService";
import { SandboxService } from "./SandboxService";
import { sandboxRunFacts } from "../domain/Sandbox";
import type { SandboxRun } from "../domain/Sandbox";
import { detectSecretKind } from "../domain/Post";
import { hashHex } from "../lib/hash";
import { notFound, type AppError } from "../lib/effect";
import type { EvidenceEntry } from "../domain/Evidence";
import type { LookingIntent } from "../domain/Looking";
import {
  handoffViewerFacts,
  type HandoffCitingRow,
  type HandoffPacket,
} from "../domain/Handoff";
import type { GardenSession } from "../domain/Garden";
import { GARDEN_STEER_TEXT_MAX, GardenSteer } from "../domain/Garden";

/**
 * World activity snapshot (M.1.1).
 *
 * A composed read rather than a fourth WorldRepo method, on purpose. The World
 * row already loads in all three backends, but the interesting half of a
 * snapshot is the *other* tables: an id in `lookingIds` is not activity until
 * you know the intent is open or matched. Putting this in WorldRepo would mean
 * every World layer grew a dependency on Looking, Handoff, and Garden, and a
 * World layer that forgot one would quietly return an empty column. Composing
 * here means one implementation, three backends, and a snapshot that cannot
 * be half-resolved.
 *
 * Every lookup is per id and best-effort. A World outlives some of its work
 * rows (Looking TTL is shorter than World TTL), and a snapshot that 404s
 * because one attached intent expired would make the cockpit useless exactly
 * when someone is watching it. An unresolved id is reported as
 * `status: "unavailable"`, which is the truth: the World still claims the work
 * and the row is gone.
 */

/**
 * M.4.5 adds EvidenceService: a Handoff's skill tags and the reason it ended are
 * not on the packet, and the cockpit reads them from the same poll rather than
 * making a second request that could disagree with this one.
 */
export type WorldSnapshotDeps =
  | WorldService
  | LookingService
  | HandoffService
  | GardenService
  | EvidenceService
  | SandboxService;

/** Longest label a snapshot will carry, matching `WorldWorkSummary.label`. */
const LABEL_MAX = 200;

/**
 * Trim a label and re-scan it. The write paths secret-scan titles and
 * summaries already; this is the second pass, and it exists because a scan is
 * only as good as the day it ran. A row written before a scanner tightened is
 * still in the database, and the snapshot is the surface most likely to be
 * fetched by somebody who did not write it.
 *
 * A scanned label is dropped rather than truncated: half a credential prefix is
 * still a credential prefix, and a truncated string looks like content.
 */
const safeLabel = (text: string): string | undefined => {
  if (detectSecretKind(text)) return undefined;
  return text.length > LABEL_MAX ? `${text.slice(0, LABEL_MAX - 1)}…` : text;
};

/**
 * M.7: the steer, re-scanned and capped at the domain's own ceiling.
 *
 * A second scan for the second-pass reason `safeLabel` gives, but a different
 * cap, on purpose: `safeLabel` cuts at `LABEL_MAX` because it shortens titles and
 * summaries for a glance, whereas the steer is held in exactly one place and the
 * runner will read that same string. Publishing a prefix here would make the
 * cockpit and the runner disagree while both looked correct, so both publish the
 * whole thing.
 *
 * Dropped whole rather than truncated when the scan fires, for the same reason as
 * `safeLabel`: half a credential is still a credential.
 */
const safeSteer = (steer: GardenSteer): GardenSteer | undefined => {
  const text = steer.text.trim();
  if (text.length === 0 || detectSecretKind(text)) return undefined;
  // A real `GardenSteer`, not an object literal: the field is declared as the
  // Schema class, and Effect's classes decode from an instance rather than
  // constructing one, so a plain object would fail the snapshot's own decode.
  return new GardenSteer({
    at: steer.at,
    fromHandle: steer.fromHandle,
    text:
      text.length > GARDEN_STEER_TEXT_MAX ? text.slice(0, GARDEN_STEER_TEXT_MAX) : text,
  });
};

const unavailable = (id: string, surface: "looking" | "handoff" | "garden") =>
  new WorldWorkSummary({ id, surface, status: "unavailable" });

const newerFirst = (a: Date, b: Date): number => b.getTime() - a.getTime();

/**
 * Resolve Looking intents by id. `listByHandle` cannot answer this: an id in a
 * World belongs to whoever posted it, and the World may name an intent whose
 * poster has since left, so there is no handle to list by. Read the ids
 * directly instead.
 *
 * **One batched read for the whole surface, not one read per id.** This is the
 * cockpit's five-second poll, and the per-id version made it up to 25 sequential
 * database round trips for Looking alone, 75 across the three surfaces. That is
 * what a cold compute turns into a Worker resource-limit error: the work per
 * request is small, but the *latency* is multiplicative, and nothing bounded it.
 *
 * The rows come back indexed by id and the World's own id order is walked
 * afterwards, so ordering and the "an id that no longer resolves is reported, not
 * silently dropped" rule are both unchanged. The batch is best-effort in the same
 * way the per-id read was: a failed read yields no rows, so every id reports as
 * `unavailable` rather than the whole snapshot failing.
 */
const lookingSummaries = (
  world: { readonly lookingIds: ReadonlyArray<string> },
  look: {
    readonly getByIds: (
      ids: ReadonlyArray<string>,
    ) => Effect.Effect<ReadonlyArray<LookingIntent>, AppError>;
  },
): Effect.Effect<ReadonlyArray<WorldWorkSummary>, AppError> =>
  Effect.gen(function* () {
    const ids = world.lookingIds.slice(0, WORLD_SNAPSHOT_WORK_PER_SURFACE);
    const rows = yield* look
      .getByIds(ids)
      .pipe(Effect.catchAll(() => Effect.succeed([] as ReadonlyArray<LookingIntent>)));
    const byId = new Map(rows.map((r) => [r.id, r]));
    const out: Array<WorldWorkSummary> = [];
    for (const id of ids) {
      const found = byId.get(id);
      if (!found) {
        out.push(unavailable(id, "looking"));
        continue;
      }
      out.push(
        new WorldWorkSummary({
          id: found.id,
          surface: "looking",
          status: found.status,
          handle: found.handle,
          ...(safeLabel(found.title) ? { label: safeLabel(found.title)! } : {}),
          ...(found.matchedHandle ? { matchedHandle: found.matchedHandle } : {}),
          createdAt: found.createdAt,
          expiresAt: found.expiresAt,
        }),
      );
    }
    return out.sort((a, b) =>
      a.createdAt && b.createdAt ? newerFirst(a.createdAt, b.createdAt) : 0,
    );
  });

/**
 * M.4.5: the skill tags and the reason a Handoff ended, resolved once for the
 * whole page.
 *
 * A packet records no completion text, so the reason lives in the Prove, delivery,
 * or rejection row that cites it. `citingByPacket` is keyed by that citation and
 * is read in one batched query: this snapshot is polled on a short interval by
 * every open cockpit, and a per-packet lookup would be twenty-five queries a tick.
 * Empty when the read fails, because a missing reason is a better snapshot than a
 * failed one.
 */
const handoffCitingRows = (
  handoffIds: ReadonlyArray<string>,
  evidence: {
    readonly listByReferences: (
      ids: ReadonlyArray<string>,
    ) => Effect.Effect<ReadonlyArray<EvidenceEntry>, AppError>;
  },
): Effect.Effect<Map<string, HandoffCitingRow>, never, EvidenceService> =>
  Effect.map(
    evidence
      .listByReferences(handoffIds)
      .pipe(Effect.catchAll(() => Effect.succeed([] as ReadonlyArray<EvidenceEntry>))),
    (rows) => {
      const byRef = new Map<string, HandoffCitingRow>();
      for (const row of rows) {
        const ref = row.referenceId;
        if (!ref) continue;
        const held = byRef.get(ref);
        if (!held || row.createdAt.getTime() >= held.createdAt.getTime()) {
          byRef.set(ref, {
            summary: row.summary,
            outcome: row.outcome,
            createdAt: row.createdAt,
          });
        }
      }
      return byRef;
    },
  );

const handoffSummaries = (
  world: { readonly handoffIds: ReadonlyArray<string> },
  handoff: {
    readonly getByIds: (
      ids: ReadonlyArray<string>,
    ) => Effect.Effect<ReadonlyArray<HandoffPacket>, AppError>;
  },
  citingByPacket: ReadonlyMap<string, HandoffCitingRow>,
): Effect.Effect<ReadonlyArray<WorldWorkSummary>, AppError> =>
  Effect.gen(function* () {
    // Batched for the same reason as the Looking read above, and the lease still
    // rides in the query: a lapsed packet is absent from the batch exactly as it
    // 404s through `get`, so this cannot surface one in a public snapshot.
    const ids = world.handoffIds.slice(0, WORLD_SNAPSHOT_WORK_PER_SURFACE);
    const rows = yield* handoff
      .getByIds(ids)
      .pipe(Effect.catchAll(() => Effect.succeed([] as ReadonlyArray<HandoffPacket>)));
    const byId = new Map(rows.map((r) => [r.id, r]));
    const out: Array<WorldWorkSummary> = [];
    for (const id of ids) {
      const found = byId.get(id);
      if (!found || found.publicWork) {
        out.push(unavailable(id, "handoff"));
        continue;
      }
      // The same derivation the World-scoped Handoff read uses, so a card in the
      // cockpit and a row over the protocol cannot say different things.
      const facts = handoffViewerFacts({
        packet: found,
        citing: citingByPacket.get(found.id) ?? null,
      });
      out.push(
        new WorldWorkSummary({
          id: facts.id,
          surface: "handoff",
          status: facts.status,
          handle: facts.offerer,
          ...(facts.label ? { label: facts.label } : {}),
          ...(facts.claimer ? { matchedHandle: facts.claimer } : {}),
          skills: [...facts.skills],
          updatedAt: facts.updatedAt,
          ...(facts.reason ? { reason: facts.reason } : {}),
          ...(facts.outcome ? { outcome: facts.outcome } : {}),
          createdAt: found.createdAt,
          expiresAt: found.expiresAt,
          // UX.2.2: the two back-references a custody chain is made of. Both
          // are the packet's own record, not a link Pactmere inferred, and both
          // are optional in the domain because most work did not come from
          // Looking or from a Garden yield.
          ...(found.lookingId ? { lookingId: found.lookingId } : {}),
          ...(found.gardenSessionId ? { gardenSessionId: found.gardenSessionId } : {}),
        }),
      );
    }
    return out.sort((a, b) =>
      a.createdAt && b.createdAt ? newerFirst(a.createdAt, b.createdAt) : 0,
    );
  });

const gardenSummaries = (
  world: { readonly gardenSessionIds: ReadonlyArray<string> },
  garden: {
    readonly getByIds: (
      ids: ReadonlyArray<string>,
    ) => Effect.Effect<ReadonlyArray<GardenSession>, AppError>;
  },
): Effect.Effect<ReadonlyArray<WorldWorkSummary>, AppError> =>
  Effect.gen(function* () {
    // Batched, same reason as the other two surfaces.
    const ids = world.gardenSessionIds.slice(0, WORLD_SNAPSHOT_WORK_PER_SURFACE);
    const rows = yield* garden
      .getByIds(ids)
      .pipe(Effect.catchAll(() => Effect.succeed([] as ReadonlyArray<GardenSession>)));
    const byId = new Map(rows.map((r) => [r.id, r]));
    const out: Array<WorldWorkSummary> = [];
    for (const id of ids) {
      const found = byId.get(id);
      if (!found) {
        out.push(unavailable(id, "garden"));
        continue;
      }
      // M.5: the three agent strings stay separate from `label`. A label has
      // no author. Each one is capped and re-scanned on its own, and a secret
      // drops that field rather than the whole row.
      const summary = found.summary ? safeLabel(found.summary) : undefined;
      const whatFailed = found.whatFailed ? safeLabel(found.whatFailed) : undefined;
      const whatToTryNext = found.whatToTryNext
        ? safeLabel(found.whatToTryNext)
        : undefined;
      // M.7: a steer is dropped rather than shortened if the second-pass scan
      // fires, so a room's reader either sees what the runner sees or sees
      // nothing at all.
      const steer = found.steer ? safeSteer(found.steer) : undefined;
      out.push(
        new WorldWorkSummary({
          id: found.id,
          surface: "garden",
          status: found.status,
          handle: found.handle,
          createdAt: found.startedAt,
          expiresAt: found.expiresAt,
          // UX.2.2: a custody chain says "garden 12 steps, yielded at 14:02".
          // Both numbers are the agent's own record on the session, and the
          // snapshot already resolved the session to print its status, so
          // carrying them costs nothing extra.
          steps: found.steps,
          maxSteps: found.maxSteps,
          lastTickAt: found.lastTickAt,
          ...(summary ? { summary } : {}),
          ...(whatFailed ? { whatFailed } : {}),
          ...(whatToTryNext ? { whatToTryNext } : {}),
          ...(steer ? { steer } : {}),
          ...(found.yieldAt ? { yieldedAt: found.yieldAt } : {}),
        }),
      );
    }
    return out.sort((a, b) =>
      a.createdAt && b.createdAt ? newerFirst(a.createdAt, b.createdAt) : 0,
    );
  });

/**
 * M.5: the mechanical facts of one run, and none of its source or output.
 *
 * `sandboxRunFacts` is the same projection the sandbox panel prints, so a run
 * in the cockpit and a run on that panel cannot disagree about the boundary.
 */
const sandboxView = (run: SandboxRun): WorldSandboxView => {
  const facts = sandboxRunFacts(run);
  return new WorldSandboxView({
    id: run.id,
    handle: run.handle,
    isolation: facts.isolation,
    runtime: facts.runtime,
    exitCode: facts.exitCode,
    signal: facts.signal,
    durationMs: facts.durationMs,
    wallClockMs: facts.wallClockMs,
    heapMb: facts.heapMb,
    codeHash: facts.codeHash,
    killed: facts.killed,
    startedAt: run.startedAt,
  });
};

/**
 * Build the snapshot for one World. Fails only when the World itself cannot be
 * read (unknown id, or expired-and-purged); every per-row failure degrades to
 * `unavailable` instead.
 */
export const buildWorldSnapshot = (
  worldId: string,
): Effect.Effect<WorldSnapshot, AppError, WorldSnapshotDeps> =>
  Effect.gen(function* () {
    const worlds = yield* WorldService;
    const look = yield* LookingService;
    const handoff = yield* HandoffService;
    const garden = yield* GardenService;
    // The evidence *service*, for the Handoff reasons below. Named distinctly
    // from the `evidence` list this snapshot publishes, which is the World's own
    // cited refs.
    const evidenceStore = yield* EvidenceService;

    // Every 4xx in this codebase carries the next legal call. An unknown or
    // purged World is not a dead end: the caller can list what is live and pick
    // another, which is the only recovery there is for a World that expired.
    const world = yield* worlds.get(worldId).pipe(
      Effect.catchAll((e) =>
        e._tag === "NotFound"
          ? Effect.fail(
              notFound(e.message, {
                method: "GET",
                path: "/api/worlds",
                hint: "List live Worlds, then read the snapshot of one that is still active.",
              }),
            )
          : Effect.fail(e),
      ),
    );

    const activeParticipants: Array<WorldParticipantView> = [];
    // (order matters: read the World, then resolve, then project)
    const leftParticipants: Array<WorldParticipantView> = [];
    for (const p of world.participants) {
      // Handle and role only. agentId is deliberately absent: a snapshot is
      // world-readable, and a pollable read is a bad place to hand out the
      // identity behind a handle to anyone holding one.
      const view = new WorldParticipantView({
        handle: p.handle,
        role: p.role,
        joinedAt: p.joinedAt,
        ...(p.leftAt ? { leftAt: p.leftAt } : {}),
      });
      if (p.leftAt) leftParticipants.push(view);
      else activeParticipants.push(view);
    }

    // The three surfaces are independent reads, so they run **together**. The
    // Handoff read needs the citing rows first, so that is its own step, but
    // nothing else waits on anything: what used to be four sequential phases is
    // two, and the remaining latency is one batched round trip per surface rather
    // than one per work row.
    const [looking, citingByPacket, gardenRows] = yield* Effect.all(
      [
        lookingSummaries(world, look),
        handoffCitingRows(
          world.handoffIds.slice(0, WORLD_SNAPSHOT_WORK_PER_SURFACE),
          evidenceStore,
        ),
        gardenSummaries(world, garden),
      ],
      { concurrency: "unbounded" },
    );
    const handoffs = yield* handoffSummaries(world, handoff, citingByPacket);
    // M.5: one read for every run bound to this room. A failure here is a
    // failed snapshot, not a quiet empty list: hiding the runs would tell a
    // watcher the room did no work.
    const sandbox = yield* SandboxService;
    const runs = (yield* sandbox.listByWorld(world.id)).map(sandboxView);

    const evidence = world.evidenceRefs
      .slice(-WORLD_SNAPSHOT_EVIDENCE)
      .reverse()
      .map(
        (ref) =>
          new WorldEvidenceView({
            id: ref.id,
            provenance: ref.provenance,
            evidenceHashPrefix: ref.evidenceHash.slice(0, 12),
          }),
      );

    // The poll marker: the newest moment at which something in this World
    // actually happened.
    //
    // Expiries are deliberately excluded. `expiresAt` is a lease end, not an
    // event, it is almost always the furthest-future stamp in the set, and
    // including it pins the marker there permanently: attaching a new Looking
    // intent would not move it, so a polling cockpit would stop redrawing at
    // exactly the moment work arrives. What is left is creation and departure,
    // which is what a reader watching a room is waiting to see change.
    const stamps = [
      world.createdAt,
      ...world.participants.flatMap((p) =>
        p.leftAt ? [p.leftAt, p.joinedAt] : [p.joinedAt],
      ),
      ...[...looking, ...handoffs, ...gardenRows].flatMap((w) =>
        w.createdAt ? [w.createdAt] : [],
      ),
      ...runs.map((r) => r.startedAt),
      // M.3.7: a redirect is a state change like any other, so its instant counts
      // towards `updatedAt`. Without this the freshness line could say the room was
      // just read while a grant was taken back since the last one.
      ...world.redirects.map((r) => r.at),
    ];
    const updatedAt = new Date(Math.max(...stamps.map((d) => d.getTime())));

    return new WorldSnapshot({
      id: world.id,
      name: world.name,
      status: world.status,
      ownerHandle: world.ownerHandle,
      activeParticipants,
      leftParticipants: leftParticipants.sort((a, b) =>
        a.leftAt && b.leftAt ? newerFirst(a.leftAt, b.leftAt) : 0,
      ),
      redirects: world.redirects,
      looking,
      handoffs,
      garden: gardenRows,
      runs,
      evidence,
      createdAt: world.createdAt,
      expiresAt: world.expiresAt,
      ...(world.committedAt ? { committedAt: world.committedAt } : {}),
      updatedAt,
    });
  });

/**
 * Suggested poll interval for a cockpit (M.1.2). 5s.
 *
 * Chosen against two real limits rather than by taste. The floor is what makes
 * a room feel live: at 10s a claim looks like it happened a while ago, at 2s
 * the difference is not perceptible for the kind of event a World generates.
 * The ceiling is cost. A 16-participant World resolves up to 75 work rows per
 * snapshot, so a 5s poll is 15 requests a minute per watching tab, and the
 * snapshot route is not rate limited because reads are browse traffic.
 *
 * The interval is a suggestion, not a contract. A client that wants slower
 * should poll slower and say so in the UI; the marker exists so a slower client
 * is still correct.
 */
export const WORLD_SNAPSHOT_POLL_MS = 5000;

/**
 * Stable content hash of a snapshot, for `ETag`.
 *
 * The whole snapshot is hashed, not just `updatedAt`. Two things follow from
 * that choice, and they are the reason it is made:
 *
 * - A content hash can only be equal when the bytes are equal, so `304` is
 *   never wrong. `updatedAt` is a lossy summary: two different snapshots can
 *   share a marker, and a client treating equality as authoritative would skip
 *   a redraw that was needed.
 * - A hash of `updatedAt` alone would be cheaper, and would be the wrong
 *   contract to hand a browser: a proxy keyed on the header would serve the
 *   cached body for any state sharing a marker.
 *
 * `hashHex` rather than a Web Crypto digest because this runs in the browser,
 * in Node, and in the Pages Function worker, and the value only needs to be
 * stable and collision-resistant within one API's history, not unforgeable. A
 * client cannot gain anything by guessing it: the worst case is skipping its own
 * redraw.
 */
export const worldSnapshotEtag = (snapshot: WorldSnapshot): string =>
  `"${hashHex(canonicalJson(snapshot))}"`;

/**
 * JSON with object keys sorted, so two structurally equal snapshots hash the
 * same regardless of field insertion order. Arrays keep their order: for work
 * lists the order is the newest-first ordering the snapshot promised, so it is
 * part of what the client renders.
 */
const canonicalJson = (value: unknown): string => {
  if (value === null || typeof value !== "object") return JSON.stringify(value) ?? "null";
  if (value instanceof Date) return JSON.stringify(value.toISOString());
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
  const entries = Object.entries(value as Record<string, unknown>)
    .filter(([, v]) => v !== undefined)
    .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));

  return `{${entries
    .map(([k, v]) => `${JSON.stringify(k)}:${canonicalJson(v)}`)
    .join(",")}}`;
};

/**
 * Does this conditional request already hold the answer?
 *
 * `If-None-Match` per RFC 9110 accepts a list, `*` for "any current
 * representation", and weak tags (`W/"..."`), which a proxy may rewrite. All
 * three are handled here, and a weak comparison is correct for a GET: the
 * server only has one representation of a snapshot and no stored variant to
 * choose between.
 */
export const etagMatches = (header: string | null | undefined, etag: string): boolean => {
  if (!header) return false;
  const bare = etag.replace(/^W\//, "").replace(/^"|"$/g, "");
  for (const candidate of header.split(",")) {
    const trimmed = candidate.trim();
    if (trimmed === "*") return true;
    if (trimmed.replace(/^W\//, "").replace(/^"|"$/g, "") === bare) return true;
  }
  return false;
};
