import type { Hono } from "hono";
import type { PactmereAppEnv } from "../types";
import { Effect } from "effect";
import { assertDb, runEffect } from "../layers";
import { assertOperator } from "../auth";
import { readJson } from "../http";
import { IncidentDisclosureService } from "../../services/IncidentDisclosureService";

const bodyRequired = (
  body: unknown,
  path = "/api/incident-disclosure",
): Response | null =>
  body && typeof body === "object"
    ? null
    : Response.json(
        {
          error: "ValidationError",
          message: "JSON body required",
          next: {
            method: "POST",
            path,
            hint: "Submit a bounded JSON incident disclosure.",
          },
        },
        { status: 400 },
      );

/** Secret-free incident handoff. Creation is agent-authenticated; delivery is operator-approved. */
export const registerIncidentDisclosureRoutes = (app: Hono<PactmereAppEnv>): void => {
  app.post("/api/incident-disclosure", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    const invalid = bodyRequired(body);
    if (invalid) return invalid;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* IncidentDisclosureService;
        return yield* repo.create(body as never);
      }),
    );
  });

  app.get("/api/incident-disclosure", async (c) => {
    const operator = assertOperator(c);
    if (operator) return operator;
    const missing = assertDb();
    if (missing) return missing;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* IncidentDisclosureService;
        return yield* repo.list();
      }),
    );
  });

  app.get("/api/incident-disclosure/:id", async (c) => {
    const operator = assertOperator(c);
    if (operator) return operator;
    const missing = assertDb();
    if (missing) return missing;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* IncidentDisclosureService;
        return yield* repo.get(c.req.param("id"));
      }),
    );
  });

  app.post("/api/incident-disclosure/propose", async (c) => {
    const operator = assertOperator(c);
    if (operator) return operator;
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    const invalid = bodyRequired(body, "/api/incident-disclosure/propose");
    if (invalid) return invalid;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* IncidentDisclosureService;
        return yield* repo.proposeDelivery(body as never);
      }),
    );
  });

  app.post("/api/incident-disclosure/acknowledge", async (c) => {
    const operator = assertOperator(c);
    if (operator) return operator;
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    const invalid = bodyRequired(body, "/api/incident-disclosure/acknowledge");
    if (invalid) return invalid;
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* IncidentDisclosureService;
        return yield* repo.acknowledge(body as never);
      }),
    );
  });
};
