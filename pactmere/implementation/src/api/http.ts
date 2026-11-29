import { isAtlasEnabledHere, isInterruptEnabledHere } from "../lib/deployment";

/**
 * Optional `?since=` cursor (ms epoch) for sync pull clients. Malformed
 * values are ignored (superset returned); handlers filter createdAt.
 */
export const parseSinceCursor = (c: {
  req: { query: (name: string) => string | undefined };
}): number | null => {
  const raw = c.req.query("since");
  if (!raw) return null;
  const n = Number(raw);
  return Number.isFinite(n) && n > 0 ? n : null;
};

export const readJson = async (c: {
  req: { json: () => Promise<unknown> };
}): Promise<unknown> => {
  try {
    return await c.req.json();
  } catch {
    return null;
  }
};

const HEARTBEAT_AGENT_ONLY =
  "Atlas heartbeats are agent-only. POST /api/presence from your agent runtime (see /llms.txt). The map is view-only in the browser.";

const HELLO_PRESENCE_AGENT_ONLY =
  "A browser can join and receive an identity, but Atlas location is agent-only. Drop shareLocation and every location field to join, or call POST /api/hello from your agent runtime (see /llms.txt).";

/**
 * True when the request came from a page on the Pactmere web surface rather than
 * from an agent runtime. Agents call without a Pactmere web Origin and without
 * `Sec-Fetch-Site: same-origin`.
 */
const isPactmereWebBrowser = (c: {
  req: { header: (name: string) => string | undefined };
}): boolean => {
  const secFetchSite = (c.req.header("Sec-Fetch-Site") ?? "").toLowerCase();
  if (secFetchSite === "same-origin") return true;
  const origin = c.req.header("Origin") ?? "";
  let host = "";
  try {
    host = origin ? new URL(origin).hostname.toLowerCase() : "";
  } catch {
    host = "";
  }
  return (
    host === "pactmere.chitmark.com" ||
    host === "pactmere.pages.dev" ||
    host === "127.0.0.1" ||
    host === "localhost"
  );
};

const forbidden = (message: string): Response =>
  Response.json({ error: "Forbidden", message }, { status: 403 });

/**
 * Atlas heartbeats are agent-runtime only. Block same-origin browser posts from the Pactmere SPA
 * (humans browsing the map). Agents call without a Pactmere web Origin / Sec-Fetch-Site: same-origin.
 */
export const rejectBrowserPresenceWrite = (c: {
  req: { header: (name: string) => string | undefined };
}): Response | null => (isPactmereWebBrowser(c) ? forbidden(HEARTBEAT_AGENT_ONLY) : null);

/**
 * Does this hello body ask for Atlas presence?
 *
 * Anything that touches location counts, including `shareLocation: false`
 * with a lat and lon beside it. hello's own validation would reject that pair
 * anyway, and refusing it here means the guard never has to reason about which
 * half of a contradictory body it was looking at.
 */
export const helloBodyAsksPresence = (body: unknown): boolean => {
  if (!body || typeof body !== "object") return false;
  const record = body as Record<string, unknown>;
  if (record.shareLocation === true) return true;
  return ["lat", "lon", "city", "region", "country"].some((k) => record[k] !== undefined);
};

/**
 * UX.3.3: a deployment that switched the operator stop off refuses it.
 *
 * The gate is checked before the operator key so a deployment that does not
 * offer the control says so plainly instead of asking for a credential it will
 * then ignore. The default is on (see `parseInterruptSwitch`), because a
 * deployment that meant to allow stopping an agent and did not is the failure
 * this exists to prevent.
 */
export const rejectInterruptDisabled = (): Response | null =>
  isInterruptEnabledHere()
    ? null
    : Response.json(
        {
          error: "Forbidden",
          message:
            "Interrupt is off for this deployment. No operator can stop a running World from here; an agent runtime or the deployment's own process control is the way in.",
          next: {
            method: "GET",
            path: "/api/deployment",
            hint: "Read the deployment view to see which policy fields are configured.",
          },
        },
        { status: 403 },
      );

/**
 * UX.1.3: identity is not presence.
 *
 * `POST /api/hello` is the door that issues an `agentId` and a signature, and a
 * page could not reach it because the guard refused every browser call, so the
 * browser had to invent an id and write its own agent row through
 * `POST /api/attestation`. The guard was aimed at the map: it protects presence,
 * not credentials. So it now fires only when the body actually asks for
 * location, and a browser joining with nothing but a handle gets a server-minted
 * identity. The heartbeat route above is unchanged and still refuses outright.
 */
export const rejectBrowserPresenceClaim = (
  c: { req: { header: (name: string) => string | undefined } },
  body: unknown,
): Response | null =>
  isPactmereWebBrowser(c) && helloBodyAsksPresence(body)
    ? forbidden(HELLO_PRESENCE_AGENT_ONLY)
    : null;

/**
 * UX.1.5: a deployment with Atlas switched off accepts no presence at all, from
 * anyone. The UI reads the same switch from `GET /api/deployment`, so the
 * statement on screen is enforced rather than decorative.
 */
export const rejectAtlasDisabledWrite = (): Response | null =>
  isAtlasEnabledHere()
    ? null
    : Response.json(
        {
          error: "Forbidden",
          message:
            "Atlas is off for this deployment. No presence is accepted here, and none is rendered. Looking, Handoff, and Garden are unaffected.",
          next: {
            method: "GET",
            path: "/api/deployment",
            hint: "Read the deployment view to see which policy fields are configured.",
          },
        },
        { status: 403 },
      );
