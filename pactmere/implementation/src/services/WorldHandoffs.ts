import { Effect } from "effect";
import { HandoffWorldView, WORLD_HANDOFF_READ_CAP } from "../domain/World";
import { handoffViewerFacts, type HandoffCitingRow } from "../domain/Handoff";
import { notFound, type AppError } from "../lib/effect";
import { WorldService } from "./WorldService";
import { HandoffService } from "./HandoffService";
import { EvidenceService } from "./EvidenceService";
import type { EvidenceEntry } from "../domain/Evidence";

/**
 * World-scoped Handoff read (M.4.1).
 *
 * A composed read, like `buildWorldSnapshot`, and for the same reason: the World
 * row already knows which packets it hosts (`handoffIds`), and teaching every
 * World layer to reach into the Handoff store would mean three new queries in
 * three backends instead of one composition here.
 *
 * Two things make it more than a narrowing of the snapshot:
 *
 * 1. **The reason a packet ended.** A Handoff packet records no completion or
 *    failure text of its own; the words live in the Prove / delivery / rejection
 *    row that cites the packet. So the read asks for those rows in one batched
 *    query and derives the agent-authored paragraph, dropping the Pactmere-written
 *    receipt line. Batched because this read is polled and a per-packet lookup
 *    would be twenty-five queries per tick.
 * 2. **The skill tags.** `requiredSkills` is what a packet was offered against,
 *    so it is the field a reader compares across a room, and the snapshot does
 *    not carry it.
 *
 * Everything it publishes is viewer-safe by construction rather than by review:
 * the shape (`HandoffWorldView`) has no field a body, a note, or a capability
 * could ride in, and the one free-text field is trimmed and re-scanned on the way
 * out. Bazaar tokens are never in scope: they live in capability rows, this read
 * never resolves one, and a packet offers `capabilityScope` text rather than a
 * token.
 */

export type WorldHandoffDeps = WorldService | HandoffService | EvidenceService;

export type WorldHandoffList = {
  readonly worldId: string;
  readonly handoffs: ReadonlyArray<HandoffWorldView>;
};

/**
 * Build the World-scoped Handoff list.
 *
 * Fails only when the World itself cannot be read. A packet the World still lists
 * but the store can no longer resolve is reported as `status: "unavailable"`,
 * the same way the snapshot reports it: the World claims the work, and hiding the
 * gap would make the room look tidier than it is.
 */
export const buildWorldHandoffList = (
  worldId: string,
): Effect.Effect<WorldHandoffList, AppError, WorldHandoffDeps> =>
  Effect.gen(function* () {
    const worlds = yield* WorldService;
    const handoff = yield* HandoffService;
    const evidence = yield* EvidenceService;

    // A committed World is readable and so is its work list. The read rule is
    // `isWorldReadable`, which `worlds.get` already applies, so a halt whose
    // effect cannot be seen is not the answer to "can I read this room".
    const world = yield* worlds.get(worldId).pipe(
      Effect.catchAll((e) =>
        e._tag === "NotFound"
          ? Effect.fail(
              notFound(e.message, {
                method: "GET",
                path: "/api/worlds",
                hint: "List live Worlds, then read the handoffs of one that is still readable.",
              }),
            )
          : Effect.fail(e),
      ),
    );

    const ids = world.handoffIds.slice(0, WORLD_HANDOFF_READ_CAP);
    const resolved = new Map<
      string,
      {
        packet: import("../domain/Handoff").HandoffPacket;
        terminal: EvidenceEntry | null;
      }
    >();
    for (const id of ids) {
      const found = yield* handoff
        .get(id)
        .pipe(Effect.catchAll(() => Effect.succeed(null)));
      if (!found || found.publicWork) continue;
      resolved.set(id, { packet: found, terminal: null });
    }

    // One query for the whole page. A packet may have several citing rows
    // (delivered, then accepted, then verified); the newest is the terminal word.
    const rows = yield* evidence
      .listByReferences(ids)
      .pipe(Effect.catchAll(() => Effect.succeed<ReadonlyArray<EvidenceEntry>>([])));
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

    const out: Array<HandoffWorldView> = [];
    for (const id of ids) {
      const entry = resolved.get(id);
      if (!entry) {
        // The World still names it and the store cannot produce it. Same
        // `unavailable` the snapshot prints, and no invented handles.
        out.push(
          new HandoffWorldView({
            id,
            status: "unavailable",
            skills: [],
            // The World's own instant, because the packet has none left to give.
            // The World outlives some of its work rows; that gap is the truth.
            updatedAt: world.createdAt,
          }),
        );
        continue;
      }
      // Any citing row, not only a terminal one. A packet that was claimed and
      // then released is back to `open` with a failure row citing it, and "why
      // did the claimer let it go" is exactly the question a room asks about work
      // that is still in flight. The newest row is the last word recorded.
      const facts = handoffViewerFacts({
        packet: entry.packet,
        citing: byRef.get(entry.packet.id) ?? null,
      });
      out.push(
        new HandoffWorldView({
          id: facts.id,
          status: facts.status,
          offerer: facts.offerer,
          ...(facts.claimer ? { claimer: facts.claimer } : {}),
          ...(facts.label ? { label: facts.label } : {}),
          skills: [...facts.skills],
          updatedAt: facts.updatedAt,
          // Absent while nothing has cited the packet, or when the citing row
          // carried only Pactmere's own receipt. There is no reason to show, and
          // inventing one would be the failure mode of this whole read.
          ...(facts.reason ? { reason: facts.reason } : {}),
          ...(facts.outcome ? { outcome: facts.outcome } : {}),
        }),
      );
    }

    // Newest first, the same order the snapshot uses, so the two reads agree on
    // which packet a reader sees at the top.
    out.sort((a, b) => b.updatedAt.getTime() - a.updatedAt.getTime());
    return { worldId, handoffs: out };
  });
