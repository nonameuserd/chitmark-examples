import { neon } from "@neondatabase/serverless";
import { drizzle } from "drizzle-orm/neon-http";
import * as schema from "../db/schema";

/** Server-side override set by Pages Functions / Vite API middleware (never expose to browser SPA). */
let serverDatabaseUrl: string | undefined;
/** When true, skip process/Vite env fallbacks (used by fail-closed API tests). */
let lockServerOnly = false;

/**
 * Inject DATABASE_URL for the HTTP API worker path (Cloudflare Pages Functions).
 * Prefer this over VITE_DATABASE_URL so deploy secrets stay server-side.
 * Pass `null` to clear and ignore process/Vite env (tests / fail-closed).
 */
export const setServerDatabaseUrl = (url: string | null | undefined): void => {
  if (url === null) {
    serverDatabaseUrl = undefined;
    lockServerOnly = true;
    return;
  }
  lockServerOnly = false;
  serverDatabaseUrl = url && url.length > 0 ? url : undefined;
};

const readEnvUrl = (): string | undefined => {
  if (serverDatabaseUrl) return serverDatabaseUrl;
  if (lockServerOnly) return undefined;
  if (typeof process !== "undefined" && process.env?.DATABASE_URL) {
    return process.env.DATABASE_URL;
  }
  try {
    const viteEnv = (import.meta as unknown as { env?: Record<string, string> }).env;
    return viteEnv?.VITE_DATABASE_URL ?? viteEnv?.DATABASE_URL;
  } catch {
    return undefined;
  }
};

/** Resolve the same deployment credential for an isolated transaction connection. */
export const databaseUrl = (): string => {
  const url = readEnvUrl();
  if (!url) throw new Error("DATABASE_URL is required for a store transaction");
  return url;
};

/**
 * Get a Drizzle instance backed by Neon HTTP.
 * Priority: setServerDatabaseUrl (API worker) → process.env.DATABASE_URL → VITE_DATABASE_URL (local SPA demo).
 * Production API must use server-side DATABASE_URL via Pages secrets, not browser env.
 */
export const getDb = (): ReturnType<typeof drizzle<typeof schema>> => {
  const url = readEnvUrl();

  if (!url || typeof url !== "string" || url.length === 0) {
    throw new Error(
      "DATABASE_URL is required for NeonLive (set Pages secret DATABASE_URL for API, or VITE_DATABASE_URL for local SPA demo)",
    );
  }

  const sql = neon(url);
  return drizzle(sql, { schema });
};

export type Db = ReturnType<typeof getDb>;
