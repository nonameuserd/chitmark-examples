import { Hono } from "hono";
import type { PactmereAppEnv } from "./types";
import { registerApiMiddleware } from "./middleware";
import { registerAllRoutes } from "./routes";
import { installRemoteSandboxRuntimeIfConfigured } from "../services/sandboxRuntimeRemote";

/**
 * Pactmere HTTP API — Neon-backed only (no memory *Live on this path).
 * Deployed as Cloudflare Pages Functions (`functions/api/[[path]].ts`).
 * Requires server-side `DATABASE_URL` (never ship Neon credentials in the browser for the API path).
 */

export type { PactmereEnv, PactmereVariables, PactmereAppEnv } from "./types";
export { setApiLayers } from "./layers";
export {
  rejectDisallowedGatewayOrigin,
  isPublicPactmereApiRoute,
  isGatewaySessionRoute,
  acceptsPactmereSessionOnRest,
  isOperatorRoute,
  isOperatorRequest,
} from "./auth";

/**
 * Sandbox on the deployed API. This is pure `fetch`, so it bundles for
 * Workers: when the deployment configures a sandbox service, Pactmere delegates
 * to it. When it does not, the registry keeps its refusing default and
 * /api/sandbox refuses. There is no simulated execution on this path, which
 * is what "prod stops lying" means. Node entry points install the sealed
 * process runtime instead, after this runs.
 */
installRemoteSandboxRuntimeIfConfigured();

/**
 * Build the Pactmere API. Always NeonLive for deploy / load tests.
 * Injects `DATABASE_URL` from Pages bindings into `process.env` when present.
 */
export const createPactmereApi = (): Hono<PactmereAppEnv> => {
  const app = new Hono<PactmereAppEnv>();
  registerApiMiddleware(app);
  registerAllRoutes(app);
  return app;
};

/** Default app instance for Pages Functions + Vite middleware. */
export const pactmereApi = createPactmereApi();
