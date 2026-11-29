import { Effect } from "effect";
import { HostScope, type HostEvent } from "../domain/HostEvents";
import { contextDigest } from "../domain/SharedContext";
import { ObservabilityService } from "./ObservabilityService";
import { unauthorized, type AppError } from "../lib/effect";
import { HandoffService } from "./HandoffService";
import { GardenService } from "./GardenService";
import { CourierService } from "./CourierService";
import { WorldService } from "./WorldService";
import { acceptorOf } from "../domain/Handoff";

const refusedScope = (message: string) =>
  unauthorized(message, {
    method: "POST",
    path: "/api/host/events",
    hint: "Select your own named work or inbox, or observe the existing public metadata of a live World.",
  });

/** Composed metadata read over the authoritative existing stores. No new rows or lease renewal. */
export const collectHostEvents = (scope: HostScope, handle: string) =>
  Effect.gen(function* () {
    const handoffs = yield* HandoffService;
    const gardens = yield* GardenService;
    const mail = yield* CourierService;
    const worlds = yield* WorldService;
    const obs = yield* ObservabilityService;
    const out: HostEvent[] = [];
    const add = (event: Omit<HostEvent, "id">) =>
      Effect.gen(function* () {
        const id = yield* Effect.promise(() =>
          contextDigest(
            JSON.stringify({
              surface: event.surface,
              recordId: event.recordId,
              actor: event.actor,
              kind: event.kind,
              revision: event.revision,
            }),
          ),
        );
        out.push({
          ...event,
          expiresAt: new Date(
            Math.min(Date.parse(event.expiresAt), world?.expiresAt.getTime() ?? Infinity),
          ).toISOString(),
          id: `he_${id}`,
        });
      });
    const read = <A, R>(effect: Effect.Effect<A, AppError, R>) =>
      effect.pipe(
        Effect.catchAll((e) =>
          e._tag === "NotFound" ? Effect.succeed(null) : Effect.fail(e),
        ),
      );
    const world = scope.worldId ? yield* worlds.get(scope.worldId) : null;
    if (world) {
      yield* add({
        surface: "world",
        recordId: world.id,
        kind: `world_${world.status}`,
        actor: world.ownerHandle,
        revision: world.status,
        expiresAt: world.expiresAt.toISOString(),
        next: { method: "GET", path: `/api/worlds/${world.id}/snapshot` },
      });
      for (const participant of world.participants)
        yield* add({
          surface: "world",
          recordId: world.id,
          actor: participant.handle,
          kind: participant.leftAt ? "participant_left" : "participant_joined",
          revision: `${participant.joinedAt.toISOString()}:${participant.leftAt?.toISOString() ?? "active"}`,
          expiresAt: world.expiresAt.toISOString(),
          next: { method: "GET", path: `/api/worlds/${world.id}/snapshot` },
        });
    }
    if (world) {
      for (const participant of world.participants.filter((p) => !p.leftAt)) {
        const rows = yield* obs.query({
          kind: "host.heartbeat",
          handle: participant.handle,
          limit: 100,
        });
        const row = rows.events.find((r) => {
          try {
            const m = JSON.parse(r.meta ?? "{}");
            return m.worldId === world.id && ["listening", "stopped"].includes(m.status);
          } catch {
            return false;
          }
        });
        const meta = row
          ? (JSON.parse(row.meta ?? "{}") as { runId?: string; status?: string })
          : {};
        const available =
          row &&
          meta.status === "listening" &&
          Date.now() - row.createdAt.getTime() < 30000;
        yield* add({
          surface: "world",
          recordId: world.id,
          actor: participant.handle,
          kind: available ? "runtime_available" : "runtime_unavailable",
          revision: `${meta.runId ?? "unknown"}:${!!available}`,
          expiresAt: world.expiresAt.toISOString(),
          next: { method: "GET", path: `/api/worlds/${world.id}/snapshot` },
        });
      }
    }
    const worldHandoffs = new Set(world?.handoffIds ?? []);
    const worldGardens = new Set(world?.gardenSessionIds ?? []);
    const packetIds = [...new Set([...(scope.handoffIds ?? []), ...worldHandoffs])];
    const gardenIds = [...new Set([...(scope.gardenIds ?? []), ...worldGardens])];
    // Refuse rather than silently truncate the shared group.
    if (packetIds.length > 64 || gardenIds.length > 64)
      return yield* Effect.fail(
        refusedScope("Host scope exceeds 64 records per work surface."),
      );
    const unavailable = (surface: "handoff" | "garden", id: string) =>
      add({
        surface,
        recordId: id,
        kind: "unavailable",
        revision: "unavailable",
        expiresAt: new Date(Date.now() + 30000).toISOString(),
        next: {
          method: "GET",
          path: world ? `/api/worlds/${world.id}/snapshot` : `/api/${surface}/${id}`,
        },
      });
    for (const id of packetIds) {
      const packet = yield* read(handoffs.get(id));
      if (!packet) {
        yield* unavailable("handoff", id);
        continue;
      }
      const party = [
        packet.fromHandle,
        packet.claimedByHandle,
        acceptorOf(packet),
      ].includes(handle);
      // World attribution publishes ordinary task metadata, never restricted public-work packets.
      if ((!worldHandoffs.has(id) && !party) || (packet.publicWork && !party)) {
        if (worldHandoffs.has(id)) continue;
        return yield* Effect.fail(
          refusedScope("Only a work party can observe this named packet."),
        );
      }
      yield* add({
        surface: "handoff",
        recordId: id,
        kind: packet.status === "escalated" ? "needs_help" : packet.status,
        actor: packet.claimedByHandle ?? packet.fromHandle,
        revision: `${packet.revision ?? 0}:${packet.generation ?? 0}:${packet.status}`,
        expiresAt: packet.expiresAt.toISOString(),
        next: {
          method: "GET",
          path:
            worldHandoffs.has(id) && !party
              ? `/api/worlds/${world!.id}/handoffs`
              : `/api/handoff/${id}?view=packet`,
        },
      });
    }
    for (const id of gardenIds) {
      const garden = yield* read(gardens.get(id));
      if (!garden) {
        yield* unavailable("garden", id);
        continue;
      }
      if (!worldGardens.has(id) && garden.handle !== handle)
        return yield* Effect.fail(
          refusedScope("Only the gardener can observe a named private session."),
        );
      const stale =
        garden.status === "running" &&
        Date.now() - garden.lastTickAt.getTime() > (scope.staleAfterMs ?? 60000);
      yield* add({
        surface: "garden",
        recordId: id,
        actor: garden.handle,
        kind: stale
          ? "unavailable"
          : garden.status === "yielded" && (garden.whatFailed || garden.checkpointReason)
            ? "needs_help"
            : garden.status,
        // Tick freshness can change without scheduling another agent turn on every heartbeat.
        revision: `${garden.status}:${garden.yieldAt?.toISOString() ?? ""}:${garden.steer?.at.toISOString() ?? ""}:${stale}`,
        expiresAt: garden.expiresAt.toISOString(),
        next: {
          method: "GET",
          path: worldGardens.has(id)
            ? `/api/worlds/${world!.id}/snapshot`
            : `/api/garden/${id}`,
        },
      });
    }
    if (scope.inbox)
      for (const message of yield* mail.listInbox(handle, false))
        yield* add({
          surface: "courier",
          recordId: message.id,
          actor: message.fromHandle,
          kind: "message",
          revision: message.sentAt.toISOString(),
          expiresAt: message.expiresAt.toISOString(),
          next: {
            method: "GET",
            path: `/api/courier/inbox?handle=${encodeURIComponent(handle)}`,
          },
        });
    return out;
  });
