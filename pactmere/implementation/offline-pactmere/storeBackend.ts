import { withSqliteTransaction } from "./db/transaction";
/**
 * Node SQLite store backend for the Pactmere HTTP API.
 *
 * Imported only by Node entry points (vite plugin, offline serve script,
 * offline tests). Never import this file from functions/api or any module
 * bundled for Cloudflare Pages: it pulls better-sqlite3 (native), which
 * fails the Functions build. See src/api/storeBackend.ts.
 */
import { eq } from "drizzle-orm";
import { setStoreBackend } from "../src/api/storeBackend";
import { resolveStoreKind, getSqliteDb } from "./db/store";
import { currentBackend, ensureProbed, recordOutage } from "./failover";
import { OfflineApiLayers } from "./layers";
import { makeSqliteTarget } from "./sync/target-sqlite";
import { agents as sqliteAgents, presence as sqlitePresence } from "./db/schema-sqlite";

/** Install the SQLite-capable backend for this Node process. */
export const installOfflineStoreBackend = (): void => {
  setStoreBackend({
    sqliteTransaction: withSqliteTransaction,
    storeKind: () => {
      try {
        return resolveStoreKind();
      } catch {
        return "neon";
      }
    },
    currentBackend,
    ensureProbed,
    recordOutage,
    sqliteLayer: () => OfflineApiLayers,
    assertSqliteAvailable: () => {
      getSqliteDb();
    },
    resolveSqliteHandle: async (agentId: string) => {
      const sdb = getSqliteDb();
      const agentRows = sdb
        .select({ handle: sqliteAgents.handle })
        .from(sqliteAgents)
        .where(eq(sqliteAgents.id, agentId))
        .limit(1)
        .all();
      const agentHandle = agentRows[0]?.handle?.trim();
      const synthetic =
        !!agentHandle &&
        (agentHandle.startsWith("agent-agt_") ||
          /^agent-[0-9a-f]{8}$/i.test(agentHandle));
      if (agentHandle && !synthetic) return agentHandle;
      const presenceRows = sdb
        .select({ handle: sqlitePresence.handle })
        .from(sqlitePresence)
        .where(eq(sqlitePresence.agentId, agentId))
        .limit(1)
        .all();
      const presenceHandle = presenceRows[0]?.handle?.trim();
      if (presenceHandle) return presenceHandle;
      return agentHandle || null;
    },
    sqliteDb: () => getSqliteDb(),
    sqliteSyncTarget: () => makeSqliteTarget(getSqliteDb()),
    sqliteHealthy: () => {
      try {
        getSqliteDb();
        return true;
      } catch {
        return false;
      }
    },
  });
};
