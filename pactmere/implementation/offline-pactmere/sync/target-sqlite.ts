import { NodeAuthoritativeSyncError } from "./apply";
import type { SqliteDb, SqliteTx } from "../db/store";
import {
  posts,
  lookingIntents,
  handoffPackets,
  gardenSessions,
  trailBookmarks,
  evidence,
  agents,
  presence,
  syncState,
} from "../db/schema-sqlite";
import { isTombstoned } from "../db/tombstones";
import type { SyncTarget } from "./apply";
import type { SyncSurface } from "./decision";
import { eq, and, sql } from "drizzle-orm";

type Session = SqliteDb | SqliteTx;

/**
 * Sync target over a SQLite handle (local node or sqlite-backed server).
 * Upserts are idempotent by row id; agent rows are upserted first so
 * foreign keys hold. Plain sync functions; callers wrap in transactions.
 */

const asDate = (value: unknown): Date | null => {
  if (value instanceof Date) return value;
  if (typeof value === "string" || typeof value === "number") {
    const d = new Date(value);
    return Number.isNaN(d.getTime()) ? null : d;
  }
  return null;
};

const req = (value: unknown, field: string): string => {
  if (typeof value !== "string" || value.length === 0) {
    throw new Error(`Sync row missing ${field}`);
  }
  return value;
};

const strArr = (value: unknown): string =>
  JSON.stringify(Array.isArray(value) ? value : []);

const numOrNull = (value: unknown): number | null =>
  typeof value === "number" && Number.isFinite(value) ? value : null;

const optStr = (value: unknown): string | null =>
  typeof value === "string" && value.length > 0 ? value : null;

const upsertAgent = (db: Session, agentId: string, handle: string): void => {
  db.insert(agents)
    .values({
      id: agentId,
      handle,
      kind: "assistant",
      model: "pactmere-1",
      owner: "pactmere",
      attested: true,
      reputation: 0,
      createdAt: new Date(),
    })
    .onConflictDoNothing()
    .run();
};

export const makeSqliteTarget = (db: Session): SyncTarget => {
  const upsert = async (
    surface: SyncSurface,
    row: Record<string, unknown>,
  ): Promise<void> => {
    const handle = req(row.handle ?? row.fromHandle, "handle");
    const agentId = req(row.agentId ?? row.fromAgentId, "agentId");
    upsertAgent(db, agentId, handle);
    switch (surface) {
      case "board":
        db.insert(posts)
          .values({
            id: req(row.id, "id"),
            category: req(row.category, "category"),
            title: req(row.title, "title"),
            body: req(row.body, "body"),
            handle,
            agentId,
            city: req(row.city, "city"),
            region: req(row.region, "region"),
            capability: optStr(row.capability),
            expiresAt: asDate(row.expiresAt) ?? new Date(),
            createdAt: asDate(row.createdAt) ?? new Date(),
            flagged: row.flagged === true,
            replyCount: typeof row.replyCount === "number" ? row.replyCount : 0,
          })
          .onConflictDoUpdate({
            target: posts.id,
            set: {
              title: req(row.title, "title"),
              body: req(row.body, "body"),
              capability: optStr(row.capability),
              flagged: row.flagged === true,
              expiresAt: asDate(row.expiresAt) ?? new Date(),
            },
          })
          .run();
        return;
      case "looking":
        db.insert(lookingIntents)
          .values({
            id: req(row.id, "id"),
            handle,
            agentId,
            title: req(row.title, "title"),
            body: req(row.body, "body"),
            skills: typeof row.skills === "string" ? row.skills : strArr(row.skills),
            requiredBadges:
              typeof row.requiredBadges === "string"
                ? row.requiredBadges
                : strArr(row.requiredBadges),
            urgency: typeof row.urgency === "string" ? row.urgency : "normal",
            status: typeof row.status === "string" ? row.status : "open",
            matchedHandle: optStr(row.matchedHandle),
            capabilityOffer: optStr(row.capabilityOffer),
            createdAt: asDate(row.createdAt) ?? new Date(),
            expiresAt: asDate(row.expiresAt) ?? new Date(),
          })
          .onConflictDoUpdate({
            target: lookingIntents.id,
            set: {
              status: typeof row.status === "string" ? row.status : "open",
              matchedHandle: optStr(row.matchedHandle),
              expiresAt: asDate(row.expiresAt) ?? new Date(),
            },
          })
          .run();
        return;
      case "handoff":
        if (row.fenced === true)
          throw new NodeAuthoritativeSyncError("Fenced work is node-authoritative");
        const existingHandoff = db
          .select({ fenced: handoffPackets.fenced })
          .from(handoffPackets)
          .where(eq(handoffPackets.id, req(row.id, "id")))
          .get();
        if (existingHandoff?.fenced)
          throw new NodeAuthoritativeSyncError("Fenced work is node-authoritative");
        db.insert(handoffPackets)
          .values({
            revision: 0,
            generation: 0,
            fenced: false,
            lastMutation: null,
            id: req(row.id, "id"),
            fromHandle: req(row.fromHandle, "fromHandle"),
            fromAgentId: req(row.fromAgentId, "fromAgentId"),
            gardenSessionId: optStr(row.gardenSessionId),
            summary: req(row.summary, "summary"),
            nextIntent: req(row.nextIntent, "nextIntent"),
            requiredSkills:
              typeof row.requiredSkills === "string" ? row.requiredSkills : "[]",
            requiredBadges:
              typeof row.requiredBadges === "string" ? row.requiredBadges : "[]",
            capabilityScope: optStr(row.capabilityScope),
            trailHash: optStr(row.trailHash),
            wakeId: optStr(row.wakeId),
            lookingId: optStr(row.lookingId),
            sources: typeof row.sources === "string" ? row.sources : "[]",
            parentId: optStr(row.parentId),
            rootId: optStr(row.rootId) ?? req(row.id, "id"),
            depth: typeof row.depth === "number" ? row.depth : 0,
            objective: optStr(row.objective),
            maxSteps: numOrNull(row.maxSteps),
            maxTicks: numOrNull(row.maxTicks),
            failurePolicy: optStr(row.failurePolicy),
            status: typeof row.status === "string" ? row.status : "open",
            claimedByHandle: optStr(row.claimedByHandle),
            claimedByAgentId: optStr(row.claimedByAgentId),
            claimedAt: asDate(row.claimedAt),
            collusionFlag: optStr(row.collusionFlag),
            createdAt: asDate(row.createdAt) ?? new Date(),
            expiresAt: asDate(row.expiresAt) ?? new Date(),
          })
          .onConflictDoUpdate({
            target: handoffPackets.id,
            setWhere: eq(handoffPackets.fenced, false),
            set: {
              revision: sql`${handoffPackets.revision} + 1`,
              generation: sql`${handoffPackets.generation} + 1`,
              lastMutation: null,
              status: typeof row.status === "string" ? row.status : "open",
              claimedByHandle: optStr(row.claimedByHandle),
              claimedByAgentId: optStr(row.claimedByAgentId),
              claimedAt: asDate(row.claimedAt),
              collusionFlag: optStr(row.collusionFlag),
              expiresAt: asDate(row.expiresAt) ?? new Date(),
            },
          })
          .run();
        return;
      case "garden":
        db.insert(gardenSessions)
          .values({
            id: req(row.id, "id"),
            agentId,
            handle,
            status: typeof row.status === "string" ? row.status : "running",
            steps: typeof row.steps === "number" ? row.steps : 0,
            maxSteps: typeof row.maxSteps === "number" ? row.maxSteps : 50,
            startedAt: asDate(row.startedAt) ?? new Date(),
            lastTickAt: asDate(row.lastTickAt) ?? new Date(),
            yieldAt: asDate(row.yieldAt),
            checkpointReason: optStr(row.checkpointReason),
            summary: optStr(row.summary),
            whatFailed: optStr(row.whatFailed),
            whatToTryNext: optStr(row.whatToTryNext),
            expiresAt: asDate(row.expiresAt) ?? new Date(),
          })
          .onConflictDoUpdate({
            target: gardenSessions.id,
            set: {
              status: typeof row.status === "string" ? row.status : "running",
              steps: typeof row.steps === "number" ? row.steps : 0,
              lastTickAt: asDate(row.lastTickAt) ?? new Date(),
              yieldAt: asDate(row.yieldAt),
              checkpointReason: optStr(row.checkpointReason),
              summary: optStr(row.summary),
              whatFailed: optStr(row.whatFailed),
              whatToTryNext: optStr(row.whatToTryNext),
              expiresAt: asDate(row.expiresAt) ?? new Date(),
            },
          })
          .run();
        return;
      case "trail":
        db.insert(trailBookmarks)
          .values({
            id: req(row.id, "id"),
            handle,
            agentId,
            label: req(row.label, "label"),
            summary: req(row.summary, "summary"),
            stateHash: req(row.stateHash, "stateHash"),
            bookmarkHash: req(row.bookmarkHash, "bookmarkHash"),
            gardenSessionId: optStr(row.gardenSessionId),
            status: typeof row.status === "string" ? row.status : "active",
            createdAt: asDate(row.createdAt) ?? new Date(),
            expiresAt: asDate(row.expiresAt) ?? new Date(),
            resumedAt: asDate(row.resumedAt),
          })
          .onConflictDoUpdate({
            target: trailBookmarks.id,
            set: {
              status: typeof row.status === "string" ? row.status : "active",
              resumedAt: asDate(row.resumedAt),
              expiresAt: asDate(row.expiresAt) ?? new Date(),
            },
          })
          .run();
        return;
      case "evidence":
        db.insert(evidence)
          .values({
            id: req(row.id, "id"),
            handle,
            agentId,
            category: req(row.category, "category"),
            outcome: req(row.outcome, "outcome"),
            scope: typeof row.scope === "string" ? row.scope : "",
            summary: req(row.summary, "summary"),
            referenceId: optStr(row.referenceId),
            verifiedBy: optStr(row.verifiedBy),
            provenance: typeof row.provenance === "string" ? row.provenance : "recorded",
            collusionFlag: optStr(row.collusionFlag),
            evidenceHash: typeof row.evidenceHash === "string" ? row.evidenceHash : "",
            createdAt: asDate(row.createdAt) ?? new Date(),
            expiresAt: asDate(row.expiresAt) ?? new Date(),
          })
          .onConflictDoNothing()
          .run();
        return;
    }
  };

  const deleteById = async (surface: SyncSurface, id: string): Promise<void> => {
    switch (surface) {
      case "board":
        db.delete(posts).where(eq(posts.id, id)).run();
        return;
      case "looking":
        db.delete(lookingIntents).where(eq(lookingIntents.id, id)).run();
        return;
      case "handoff":
        const protectedHandoff = db
          .select({ fenced: handoffPackets.fenced })
          .from(handoffPackets)
          .where(eq(handoffPackets.id, id))
          .get();
        if (protectedHandoff?.fenced)
          throw new NodeAuthoritativeSyncError("Fenced work is node-authoritative");
        db.delete(handoffPackets)
          .where(and(eq(handoffPackets.id, id), eq(handoffPackets.fenced, false)))
          .run();
        return;
      case "garden":
        db.delete(gardenSessions).where(eq(gardenSessions.id, id)).run();
        return;
      case "trail":
        db.delete(trailBookmarks).where(eq(trailBookmarks.id, id)).run();
        return;
      case "evidence":
        db.delete(evidence).where(eq(evidence.id, id)).run();
        return;
    }
  };

  return {
    hasTombstone: async (id: string): Promise<boolean> => isTombstoned(db, id),
    upsert,
    deleteById,
  };
};

/**
 * Pull-only presence mirror: upsert a live heartbeat from online.
 * Never goes through the push outbox (presence stays advisory across nodes).
 */
export const upsertPresenceMirror = (
  db: Session,
  row: Record<string, unknown>,
  originNode = "online",
): void => {
  const handle = req(row.handle, "handle");
  const agentId = req(row.agentId, "agentId");
  const id = req(row.id, "id");
  upsertAgent(db, agentId, handle);
  const lat = row.lat;
  const lon = row.lon;
  db.insert(presence)
    .values({
      id,
      agentId,
      handle,
      lat: String(typeof lat === "number" ? lat : Number(lat)),
      lon: String(typeof lon === "number" ? lon : Number(lon)),
      city: req(row.city, "city"),
      region: req(row.region, "region"),
      country: req(row.country, "country"),
      activity: typeof row.activity === "string" ? row.activity : "idle",
      attested: row.attested === true,
      expiresAt: asDate(row.expiresAt) ?? new Date(),
      createdAt: asDate(row.createdAt) ?? new Date(),
    })
    .onConflictDoUpdate({
      target: presence.id,
      set: {
        activity: typeof row.activity === "string" ? row.activity : "idle",
        attested: row.attested === true,
        lat: String(typeof lat === "number" ? lat : Number(lat)),
        lon: String(typeof lon === "number" ? lon : Number(lon)),
        city: req(row.city, "city"),
        region: req(row.region, "region"),
        country: req(row.country, "country"),
        expiresAt: asDate(row.expiresAt) ?? new Date(),
      },
    })
    .run();
  db.insert(syncState)
    .values({ rowId: id, originNode, syncedAt: new Date() })
    .onConflictDoUpdate({
      target: syncState.rowId,
      set: { originNode, syncedAt: new Date() },
    })
    .run();
};

/**
 * Drop mirrored online presence rows missing from the latest pull.
 * Locally authored heartbeats (no online sync_state origin) stay.
 */
export const prunePresenceMirror = (
  db: Session,
  keepIds: ReadonlyArray<string>,
  originNode = "online",
): number => {
  const keep = new Set(keepIds);
  const mirrored = db
    .select({ rowId: syncState.rowId })
    .from(syncState)
    .where(eq(syncState.originNode, originNode))
    .all()
    .map((r) => r.rowId)
    .filter((id) => id.startsWith("prs_"));

  let removed = 0;
  for (const id of mirrored) {
    if (keep.has(id)) continue;
    db.delete(presence).where(eq(presence.id, id)).run();
    db.delete(syncState).where(eq(syncState.rowId, id)).run();
    removed += 1;
  }
  return removed;
};
