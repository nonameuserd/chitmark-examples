import { Effect, Layer, Context } from "effect";
import {
  CompositionAgent,
  NetworkCompositionReport,
  computeNetworkComposition,
} from "../domain/NetworkComposition";
import { SEEDED_BOT_HANDLES } from "../db/cohort";
import type { AppError } from "../lib/effect";
import { EvidenceService } from "./EvidenceService";
import { ObservabilityService } from "./ObservabilityService";
import { optionalDb } from "./neonEffect";
import { tryDb } from "./neonEffect";
import { agents } from "../db/schema";

export interface NetworkCompositionRepo {
  /**
   * Composition over the live window: evidence-backed completions plus
   * observability events plus the agents roster, with the Phase 5
   * return summary derived from the same events. Seeded set defaults
   * to the operator cohort registry. Read-only, never mutates stores.
   */
  readonly compose: (input?: {
    windowMs?: number;
    seededHandles?: ReadonlyArray<string>;
  }) => Effect.Effect<
    NetworkCompositionReport,
    AppError,
    EvidenceService | ObservabilityService
  >;
}

export class NetworkCompositionService extends Context.Tag("NetworkCompositionService")<
  NetworkCompositionService,
  NetworkCompositionRepo
>() {}

/**
 * Composition only, shared by memory and Neon (like ResumeLive): the two
 * repos already abstract the store, and the agents roster is best-effort
 * (absent without DATABASE_URL, in which case the label audit covers the
 * registry entries present in the window). Layer.succeed keeps layer
 * requirements empty; the composed Effect declares its own.
 */
export const NetworkCompositionLive: Layer.Layer<
  NetworkCompositionService,
  never,
  never
> = Layer.succeed(NetworkCompositionService, {
  compose: (input) =>
    Effect.gen(function* () {
      const evidence = yield* EvidenceService;
      const obs = yield* ObservabilityService;
      const windowMs = input?.windowMs ?? 24 * 60 * 60 * 1000;
      const seededHandles = input?.seededHandles ?? SEEDED_BOT_HANDLES;
      const entries = yield* evidence.listAll();
      const events = yield* obs.list(500);
      const db = yield* optionalDb();
      let roster: ReadonlyArray<CompositionAgent> = [];
      if (db) {
        const rows = yield* tryDb<
          Array<{ handle: string; model: string; owner: string }>
        >(
          () =>
            db
              .select({ handle: agents.handle, model: agents.model, owner: agents.owner })
              .from(agents),
          "Failed to list agents for composition",
        );
        roster = rows.map(
          (r) =>
            new CompositionAgent({ handle: r.handle, model: r.model, owner: r.owner }),
        );
      }
      return computeNetworkComposition({
        agents: roster,
        evidence: entries,
        events,
        seededHandles,
        windowMs,
      });
    }),
});
