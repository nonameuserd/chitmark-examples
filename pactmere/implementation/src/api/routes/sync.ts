import type { Hono } from "hono";
import type { PactmereAppEnv } from "../types";
import { assertDb, useSqlite } from "../layers";
import { readJson } from "../http";
import { assertOperator } from "../auth";
import {
  applyBatch,
  type PushEntry,
  type SyncTarget,
} from "../../../offline-pactmere/sync/apply";
import { makeNeonTarget } from "../../../offline-pactmere/sync/target-neon";
import { storeBackend } from "../storeBackend";

/** Register sync routes on the Pactmere API. */
export const registerSyncRoutes = (app: Hono<PactmereAppEnv>): void => {
  app.post("/api/sync/push", async (c) => {
    const op = assertOperator(c);
    if (op) return op;
    const missing = assertDb();
    if (missing) return missing;
    const body = (await readJson(c)) as {
      entries?: ReadonlyArray<{
        surface?: string;
        op?: string;
        rowId?: string;
        payload?: unknown;
      }>;
    } | null;
    if (!body || !Array.isArray(body.entries) || body.entries.length > 200) {
      return c.json(
        { error: "ValidationError", message: "entries array (max 200) required" },
        400,
      );
    }
    const outcomes: Array<Record<string, unknown>> = [];
    const acked: Array<number> = [];
    const entries = body.entries.map((e, i) => ({ ...e, seq: i }));
    const target: SyncTarget = useSqlite()
      ? storeBackend().sqliteSyncTarget()
      : makeNeonTarget();
    const results = await applyBatch(target, entries as Array<PushEntry>);
    for (let i = 0; i < results.length; i++) {
      const r = results[i]!;
      outcomes.push({
        rowId: r.rowId,
        status: r.status,
        ...("reason" in r ? { reason: r.reason } : {}),
      });
      if (r.status !== "quarantined") acked.push(i);
    }
    return c.json({ outcomes, acked });
  });

  // Server tombstone journal: Neon keeps none (online deletes are final);
  // offline tombstones arrive as outbox delete ops. Always empty, stable shape.
  app.get("/api/sync/tombstones", async (c) => {
    const op = assertOperator(c);
    if (op) return op;
    const missing = assertDb();
    if (missing) return missing;
    return c.json({ tombstones: [] });
  });
};
