import { ApiStoreAuthority } from "../storeBackend";
import { hostLifecycle } from "../../services/HostLifecycle";
import { nonReplayableStoreError } from "../../services/StoreTransaction";
import { authenticateAgentRequest, authenticateGatewaySession } from "../auth";
import type { Hono } from "hono";
import { streamSSE } from "hono/streaming";
import { Effect, Schema } from "effect";
import {
  HostScope,
  HostReceiptInput,
  HostLifecycleInput,
  type HostEvent,
} from "../../domain/HostEvents";
import { collectHostEvents } from "../../services/HostEvents";
import { ObservabilityService } from "../../services/ObservabilityService";
import { validationError } from "../../lib/effect";
import { assertDb, runApiEither, errorResponse, runEffect } from "../layers";
import type { PactmereAppEnv } from "../types";
import { readJson } from "../http";

const invalidHostInput = (message: string) =>
  validationError(message, undefined, {
    method: "POST",
    path: "/api/host/events",
    hint: "Choose a live World, authorized named work, or your own inbox and retry with a bounded scope.",
  });
/** SSE is a bounded read of existing records, not an inbox or a new store. */
export const registerHostRoutes = (app: Hono<PactmereAppEnv>): void => {
  app.post("/api/host/lifecycle", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    const operation = Effect.gen(function* () {
      const input = yield* Schema.decodeUnknown(HostLifecycleInput)(body).pipe(
        Effect.mapError(() => invalidHostInput("Invalid lifecycle input.")),
      );
      const handle = c.get("pactmereHandle"),
        agentId = c.get("pactmereAgentId");
      if (!handle || !agentId)
        return yield* Effect.fail(invalidHostInput("Authenticated identity required."));
      return yield* hostLifecycle(input, { handle, agentId });
    });
    return runEffect(
      Effect.gen(function* () {
        const authority = yield* ApiStoreAuthority;
        if (!authority.atomic)
          return yield* Effect.fail(
            invalidHostInput("Lifecycle store transactions are unavailable."),
          );
        return yield* authority.atomic(operation);
      }).pipe(Effect.mapError(nonReplayableStoreError)),
    );
  });
  app.post("/api/host/events", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    const decoded = await Effect.runPromise(
      Effect.either(Schema.decodeUnknown(HostScope)(body)),
    );
    if (decoded._tag === "Left")
      return errorResponse(invalidHostInput("Invalid host observation scope."));
    const scope = decoded.right;
    const handle = c.get("pactmereHandle");
    if (!handle) return errorResponse(invalidHostInput("Authenticated handle required."));
    if (
      !scope.worldId &&
      !scope.inbox &&
      !scope.handoffIds?.length &&
      !scope.gardenIds?.length
    )
      return errorResponse(
        invalidHostInput("Select a World, work references, or your inbox."),
      );
    const fetchEvents = () =>
      runApiEither(
        collectHostEvents(scope, handle) as Parameters<typeof runApiEither>[0],
      );
    const first = await fetchEvents();
    if (first._tag === "Left") return errorResponse(first.left);
    c.header("Cache-Control", "no-store");
    c.header("X-Accel-Buffering", "no");
    const sessionEnd = Date.parse(c.get("pactmereSessionExpiresAt") ?? "") || Infinity;
    const deadline = Math.min(
      Date.now() + (scope.durationSeconds ?? 25) * 1000,
      sessionEnd,
    );
    return streamSSE(c, async (stream) => {
      let events = first.right as HostEvent[];
      const sent = new Set<string>();
      while (!stream.aborted && Date.now() < deadline) {
        for (const event of events)
          if (!sent.has(event.id) && Date.parse(event.expiresAt) > Date.now()) {
            await stream.writeSSE({
              id: event.id,
              event: "observation",
              data: JSON.stringify(event),
            });
            sent.add(event.id);
          }
        await stream.writeSSE({
          event: "heartbeat",
          data: JSON.stringify({ observedAt: new Date().toISOString() }),
        });
        await stream.sleep(Math.min(1000, Math.max(0, deadline - Date.now())));
        if (stream.aborted || Date.now() >= deadline) break;
        const identity = c.get("pactmereSessionId")
          ? await authenticateGatewaySession(c)
          : await authenticateAgentRequest(c);
        if (identity instanceof Response) {
          await stream.writeSSE({
            event: "unavailable",
            data: JSON.stringify({ reason: "Authentication expired or revoked." }),
          });
          break;
        }
        const next = await fetchEvents();
        if (next._tag === "Left") {
          await stream.writeSSE({
            event: "unavailable",
            data: JSON.stringify({
              reason: "Observation unavailable; no completion inferred.",
            }),
          });
          break;
        }
        events = next.right as typeof events;
      }
    });
  });
  app.post("/api/host/receipt", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    return runEffect(
      Effect.gen(function* () {
        const receipt = yield* Schema.decodeUnknown(HostReceiptInput)(body).pipe(
          Effect.mapError(() =>
            validationError("Invalid host receipt.", undefined, {
              method: "POST",
              path: "/api/host/receipt",
              hint: "Use the bounded run id, event id, status and budget metadata from this host run.",
            }),
          ),
        );
        const obs = yield* ObservabilityService;
        yield* obs.emit(
          ["listening", "stopped"].includes(receipt.status)
            ? "host.heartbeat"
            : "host.receipt",
          {
            ...receipt,
            handle: c.get("pactmereHandle"),
            agentId: c.get("pactmereAgentId"),
          },
        );
        return { recorded: true, provenance: "host_reported" };
      }),
    );
  });
};
