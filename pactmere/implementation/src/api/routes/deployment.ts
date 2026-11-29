import type { Hono } from "hono";
import type { PactmereAppEnv } from "../types";
import { deploymentView } from "../../lib/deployment";
import { assertDb, runEffect } from "../layers";
import { buildFleetCounters } from "../../services/FleetCounters";

/**
 * `GET /api/deployment`, public and read-only.
 *
 * UX.1.5 asked for a way to switch Atlas off for a deployment and for the UI
 * to be able to say so. `DeploymentPolicy` was an object with no route and no
 * surface, so there was nothing to read and nothing to render. This route is
 * that read: who this deployment is, whether Atlas is on, and which policy
 * fields are still unconfigured.
 *
 * It publishes configuration, never rows and never secrets. There is no
 * operator key, no allowlist content, and no agent data here; enterprise
 * packaging is starved (`tasks.md` S.3) and this is deliberately the switch,
 * not the platform.
 *
 * No DB. A deployment identity and an environment switch exist with or
 * without a store, so the route answers 200 on an isolated offline node and
 * does not inherit the 503 fail-closed path of every other read.
 */
export const registerDeploymentRoutes = (app: Hono<PactmereAppEnv>): void => {
  app.get("/api/deployment", (c) => c.json(deploymentView()));

  /**
   * UX.6.3: the four fleet counters, on the Index mast.
   *
   * Unlike `/api/deployment` above, this one reads rows, so it takes the normal
   * fail-closed `assertDb` path and answers 503 on a node with no store. That is
   * the correct difference: a deployment identity exists without a database, a
   * fleet count does not.
   *
   * Public because every number it returns is a count over rows that are already
   * public reads (`GET /api/worlds`, `GET /api/evidence`). It carries no handle,
   * no id, and no World name, so it discloses strictly less than the list it
   * summarises.
   */
  app.get("/api/deployment/fleet", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    return runEffect(buildFleetCounters(Date.now()));
  });
};
