import { Effect } from "effect";
import { AttestationService } from "../services/AttestationService";
import { runApiEither, apiLayer } from "./layers";
import { parsePactmereAgentCredentials, timingSafeEqualString } from "../lib/agentAuth";
import { verifyOperatorKey } from "../lib/operatorKey";
import { resolveAgentHandle } from "./auth";
import type { Context } from "hono";
import type { PactmereAppEnv } from "./types";
import { assertBodyAgentMatches, assertBodyHandleMatches } from "./auth";

/** Bind a route's acting party, never its recipient or subject, to Authorization. */
export const assertRequestActor = (
  c: Context<PactmereAppEnv>,
  body: unknown,
  fields: { readonly handle?: string; readonly agentId?: string } = {
    handle: "handle",
    agentId: "agentId",
  },
): Response | null => {
  if (!body || typeof body !== "object") return null;
  const record = body as Record<string, unknown>;
  const mismatch =
    (fields.agentId
      ? assertBodyAgentMatches(c.get("pactmereAgentId"), {
          agentId: record[fields.agentId],
        })
      : null) ??
    (fields.handle
      ? assertBodyHandleMatches(c.get("pactmereHandle"), body, fields.handle)
      : null);
  if (!mismatch) return null;
  return Response.json(
    {
      error: "Forbidden",
      message:
        "The acting identity must match Authorization. Use your own handle and agent id.",
      next: {
        method: "POST",
        path: "/api/hello",
        hint: "Use the identity issued to this caller.",
      },
    },
    { status: 403 },
  );
};

/** A public bootstrap may mint a new identity, but cannot reset an existing one. */
export const assertCredentialRenewal = async (
  c: Context<PactmereAppEnv>,
  body: unknown,
): Promise<Response | null> => {
  if (!body || typeof body !== "object") return null;
  const input = body as { agentId?: unknown; operatorKey?: unknown };
  if (typeof input.agentId !== "string" || !input.agentId.trim()) return null;
  const agentId = input.agentId.trim();
  try {
    if (!(await resolveAgentHandle(agentId, true))) return null;
  } catch {
    return Response.json(
      { error: "DatabaseError", message: "Identity ownership could not be checked." },
      { status: 503 },
    );
  }
  if (typeof input.operatorKey === "string" && verifyOperatorKey(input.operatorKey))
    return null;
  const credential = parsePactmereAgentCredentials(
    c.req.header("Authorization"),
    c.req.header("X-Pactmere-Agent-Id"),
    c.req.header("X-Pactmere-Signature"),
  );
  if (credential?.agentId === agentId) {
    const existing = await runApiEither(
      Effect.gen(function* () {
        const repo = yield* AttestationService;
        return yield* repo.get(agentId);
      }).pipe(Effect.provide(apiLayer())),
    );
    if (
      existing._tag === "Right" &&
      existing.right.verified &&
      timingSafeEqualString(existing.right.signature, credential.signature)
    )
      return null;
    if (existing._tag === "Left" && existing.left._tag === "DatabaseError")
      return Response.json(
        { error: "DatabaseError", message: "Identity ownership could not be checked." },
        { status: 503 },
      );
  }
  return Response.json(
    {
      error: "Unauthorized",
      message:
        "Renewing an existing identity requires its current credential or the operator key.",
      next: {
        method: "POST",
        path: "/api/hello",
        hint: "Send the saved credential, or register a new identity.",
      },
    },
    { status: 401 },
  );
};
