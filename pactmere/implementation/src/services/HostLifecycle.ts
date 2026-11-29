import { ObservabilityService } from "./ObservabilityService";
import { Effect } from "effect";
import { HostScope } from "../domain/HostEvents";
import { GardenService } from "./GardenService";
import { HandoffService } from "./HandoffService";
import { WorldService } from "./WorldService";
import { bindWorkToWorld, requireWorldForBinding } from "./WorldWorkBind";
import { unauthorized, validationError } from "../lib/effect";

/** Normal host startup acquires its existing Garden lifecycle; subsequent reads never replace it. */
export const hostLifecycle = (
  input: {
    scope: HostScope;
    gardenSessionId?: string;
    op: "open" | "read" | "tick" | "pause";
  },
  actor: { handle: string; agentId: string },
) =>
  Effect.gen(function* () {
    const gardens = yield* GardenService;
    const obs = yield* ObservabilityService;
    const worlds = yield* WorldService;
    const handoffs = yield* HandoffService;
    if (input.op !== "open" && !input.gardenSessionId)
      return yield* Effect.fail(
        validationError(
          "A lifecycle operation requires its bound Garden session.",
          undefined,
          {
            method: "POST",
            path: "/api/host/lifecycle",
            hint: "Open the lifecycle once and retain its Garden session id.",
          },
        ),
      );
    if (input.scope.worldId && input.op === "open")
      yield* requireWorldForBinding(input.scope.worldId, actor.handle);
    const sessions = input.gardenSessionId
      ? []
      : yield* gardens.listByHandle(actor.handle);
    const active = sessions.filter(
      (s) =>
        s.agentId === actor.agentId &&
        s.expiresAt.getTime() > Date.now() &&
        ["running", "yielded"].includes(s.status),
    );
    const running = active.filter((s) => s.status === "running");
    if (!input.gardenSessionId && !running.length && active.length > 1)
      return yield* Effect.fail(
        validationError(
          "More than one yielded Garden session needs reconciliation.",
          undefined,
          {
            method: "POST",
            path: "/api/host/lifecycle",
            hint: "Retain the existing work lifecycle session id rather than creating another session.",
          },
        ),
      );
    let session = input.gardenSessionId
      ? yield* gardens.get(input.gardenSessionId)
      : (running[0] ?? active[0]);
    if (!session) {
      session = yield* gardens.start({ handle: actor.handle, agentId: actor.agentId });
      yield* obs.emit("garden.start", {
        ...actor,
        gardenSessionId: session.id,
        source: "host_lifecycle",
      });
    }
    if (
      session.handle !== actor.handle ||
      session.agentId !== actor.agentId ||
      session.expiresAt.getTime() <= Date.now()
    )
      return yield* Effect.fail(
        unauthorized("This lifecycle is unavailable for the authenticated host.", {
          method: "POST",
          path: "/api/host/lifecycle",
          hint: "Use the original live lifecycle owned by this credential; do not replace a stopped or transferred run.",
        }),
      );
    const pending = yield* handoffs.pendingForActor(actor);
    const owned = (yield* handoffs.listByHandle(actor.handle)).filter(
      (p) => p.expiresAt.getTime() > Date.now(),
    );
    const work = [...new Map([...owned, ...pending].map((p) => [p.id, p])).values()];
    const existingWorld = yield* worlds.worldForWork({ gardenSessionId: session.id });
    const pendingWorlds = new Set<string>();
    if (!input.scope.worldId && !existingWorld)
      for (const packet of work.filter((p) =>
        ["open", "claimed", "delivered"].includes(p.status),
      )) {
        const id = yield* worlds.worldForWork({ handoffId: packet.id });
        if (id) pendingWorlds.add(id);
        if (pendingWorlds.size > 1) break;
      }
    if (input.scope.worldId && existingWorld && existingWorld !== input.scope.worldId)
      return yield* Effect.fail(
        validationError("The active Garden belongs to another World.", undefined, {
          method: "POST",
          path: "/api/host/lifecycle",
          hint: "Continue its original World lifecycle before starting work elsewhere.",
        }),
      );
    const worldId =
      input.scope.worldId ??
      existingWorld ??
      (pendingWorlds.size === 1 ? [...pendingWorlds][0] : undefined);
    // Start is recoverable through the owned-session lookup if attachment loses its reply.
    if (input.op === "open" && worldId && !existingWorld) {
      const world = yield* worlds.get(worldId);
      // Work custody can exist outside room membership. Observation never becomes an access gate.
      if (
        world.status === "active" &&
        world.participants.some((p) => p.handle === actor.handle && !p.leftAt)
      )
        yield* bindWorkToWorld(worldId, actor.handle, { gardenSessionId: session.id });
    }
    if (input.op === "tick" && session.status === "running") {
      session = yield* gardens.tick(session.id);
      yield* obs.emit("garden.tick", {
        ...actor,
        gardenSessionId: session.id,
        steps: session.steps,
        status: session.status,
        source: "host_lifecycle",
      });
    }
    if (input.op === "pause" && session.status === "running") {
      session = yield* gardens.yield(
        {
          sessionId: session.id,
          summary:
            "Host lifecycle paused. Work remains pending until an authorized resume.",
          autoHandoff: false,
          autoTrail: false,
        },
        actor.handle,
      );
      yield* obs.emit("garden.yield", {
        ...actor,
        gardenSessionId: session.id,
        source: "host_lifecycle",
      });
    }
    const ids = [
      ...new Set([...(input.scope.handoffIds ?? []), ...work.map((p) => p.id)]),
    ];
    const gardenIds = [...new Set([...(input.scope.gardenIds ?? []), session.id])];
    if (ids.length > 64 || gardenIds.length > 64)
      return yield* Effect.fail(
        validationError(
          "This lifecycle exceeds the bounded work observation limit.",
          undefined,
          {
            method: "POST",
            path: "/api/handoff/pending",
            hint: "Reconcile pending work before starting another lifecycle.",
          },
        ),
      );
    return {
      handle: actor.handle,
      gardenSessionId: session.id,
      status: session.status,
      expiresAt: session.expiresAt.toISOString(),
      scope: {
        ...input.scope,
        worldId,
        inbox: true,
        handoffIds: ids,
        gardenIds,
      },
    };
  });
