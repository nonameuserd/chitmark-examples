import { NodeAuthoritativeSyncError } from "./apply";
import { eq, and, sql } from "drizzle-orm";
import { getDb } from "../../src/services/Db";
import {
  posts,
  lookingIntents,
  handoffPackets,
  gardenSessions,
  trailBookmarks,
  evidence,
  agents,
} from "../../src/db/schema";
import type { SyncTarget } from "./apply";
import type { SyncSurface } from "./decision";

/**
 * Sync target over Neon Postgres (online server side of push).
 * Same upsert/delete contract as the SQLite target; Neon has no
 * tombstone journal, so hasTombstone is always false (offline deletes
 * arrive as explicit delete ops, never inferred).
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

const ensureAgent = async (agentId: string, handle: string): Promise<void> => {
  const db = getDb();
  await db
    .insert(agents)
    .values({
      id: agentId,
      handle,
      kind: "assistant",
      model: "pactmere-1",
      owner: "pactmere",
      attested: true,
    })
    .onConflictDoNothing();
};

export const makeNeonTarget = (): SyncTarget => {
  const upsert = async (
    surface: SyncSurface,
    row: Record<string, unknown>,
  ): Promise<void> => {
    const db = getDb();
    const handle = req(row.handle ?? row.fromHandle, "handle");
    const agentId = req(row.agentId ?? row.fromAgentId, "agentId");
    await ensureAgent(agentId, handle);
    switch (surface) {
      case "board":
        await db
          .insert(posts)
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
          } as typeof posts.$inferInsert)
          .onConflictDoUpdate({
            target: posts.id,
            set: {
              title: req(row.title, "title"),
              body: req(row.body, "body"),
              capability: optStr(row.capability),
              flagged: row.flagged === true,
              expiresAt: asDate(row.expiresAt) ?? new Date(),
            },
          });
        return;
      case "looking":
        await db
          .insert(lookingIntents)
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
          } as typeof lookingIntents.$inferInsert)
          .onConflictDoUpdate({
            target: lookingIntents.id,
            set: {
              status: (typeof row.status === "string"
                ? row.status
                : "open") as typeof lookingIntents.$inferInsert.status,
              matchedHandle: optStr(row.matchedHandle),
              expiresAt: asDate(row.expiresAt) ?? new Date(),
            },
          });
        return;
      case "handoff":
        if (row.fenced === true)
          throw new NodeAuthoritativeSyncError("Fenced work is node-authoritative");
        const existingHandoff = (
          await db
            .select({ fenced: handoffPackets.fenced })
            .from(handoffPackets)
            .where(eq(handoffPackets.id, req(row.id, "id")))
            .limit(1)
        )[0];
        if (existingHandoff?.fenced)
          throw new NodeAuthoritativeSyncError("Fenced work is node-authoritative");
        await db
          .insert(handoffPackets)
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
          } as typeof handoffPackets.$inferInsert)
          .onConflictDoUpdate({
            target: handoffPackets.id,
            setWhere: eq(handoffPackets.fenced, false),
            set: {
              revision: sql`${handoffPackets.revision} + 1`,
              generation: sql`${handoffPackets.generation} + 1`,
              lastMutation: null,
              status: (typeof row.status === "string"
                ? row.status
                : "open") as typeof handoffPackets.$inferInsert.status,
              claimedByHandle: optStr(row.claimedByHandle),
              claimedByAgentId: optStr(row.claimedByAgentId),
              claimedAt: asDate(row.claimedAt),
              collusionFlag: optStr(row.collusionFlag),
              expiresAt: asDate(row.expiresAt) ?? new Date(),
            },
          });
        return;
      case "garden":
        await db
          .insert(gardenSessions)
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
          } as typeof gardenSessions.$inferInsert)
          .onConflictDoUpdate({
            target: gardenSessions.id,
            set: {
              status: (typeof row.status === "string"
                ? row.status
                : "running") as typeof gardenSessions.$inferInsert.status,
              steps: typeof row.steps === "number" ? row.steps : 0,
              lastTickAt: asDate(row.lastTickAt) ?? new Date(),
              yieldAt: asDate(row.yieldAt),
              checkpointReason: optStr(row.checkpointReason),
              summary: optStr(row.summary),
              whatFailed: optStr(row.whatFailed),
              whatToTryNext: optStr(row.whatToTryNext),
              expiresAt: asDate(row.expiresAt) ?? new Date(),
            },
          });
        return;
      case "trail":
        await db
          .insert(trailBookmarks)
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
          } as typeof trailBookmarks.$inferInsert)
          .onConflictDoUpdate({
            target: trailBookmarks.id,
            set: {
              status: (typeof row.status === "string"
                ? row.status
                : "active") as typeof trailBookmarks.$inferInsert.status,
              resumedAt: asDate(row.resumedAt),
              expiresAt: asDate(row.expiresAt) ?? new Date(),
            },
          });
        return;
      case "evidence":
        await db
          .insert(evidence)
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
          } as typeof evidence.$inferInsert)
          .onConflictDoNothing();
        return;
    }
  };

  const deleteById = async (surface: SyncSurface, id: string): Promise<void> => {
    const db = getDb();
    switch (surface) {
      case "board":
        await db.delete(posts).where(eq(posts.id, id));
        return;
      case "looking":
        await db.delete(lookingIntents).where(eq(lookingIntents.id, id));
        return;
      case "handoff":
        const protectedHandoff = (
          await db
            .select({ fenced: handoffPackets.fenced })
            .from(handoffPackets)
            .where(eq(handoffPackets.id, id))
            .limit(1)
        )[0];
        if (protectedHandoff?.fenced)
          throw new NodeAuthoritativeSyncError("Fenced work is node-authoritative");
        await db
          .delete(handoffPackets)
          .where(and(eq(handoffPackets.id, id), eq(handoffPackets.fenced, false)));
        return;
      case "garden":
        await db.delete(gardenSessions).where(eq(gardenSessions.id, id));
        return;
      case "trail":
        await db.delete(trailBookmarks).where(eq(trailBookmarks.id, id));
        return;
      case "evidence":
        await db.delete(evidence).where(eq(evidence.id, id));
        return;
    }
  };

  return {
    hasTombstone: async (_id: string): Promise<boolean> => false,
    upsert,
    deleteById,
  };
};
