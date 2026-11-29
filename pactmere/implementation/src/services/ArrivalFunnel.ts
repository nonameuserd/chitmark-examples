import { Effect, Layer, Context } from "effect";
import {
  ArrivalFunnelReport,
  aggregateArrivalFunnel,
  type ObservabilityEvent,
} from "../domain/Observability";
import type { AppError } from "../lib/effect";
import { ObservabilityService, type ObservabilityRepo } from "./ObservabilityService";
import { storeBackend } from "../api/storeBackend";

/**
 * Rows read per kind before the funnel reports `partial`. The observability log
 * keeps 90 days of rows and the default window is one day, so this is a ceiling
 * on a pathological window, not the expected one. Reaching it means the counts
 * are a floor and the read says so, rather than timing out on a store that
 * grew.
 */
export const ARRIVAL_SCAN_CEILING = 2000;

/** Page size inside one scan. `limit` is bounded at 200 by the domain. */
const PAGE_LIMIT = 200;

const readKind = (
  query: ObservabilityRepo["query"],
  kind: string,
  since: Date,
): Effect.Effect<
  { events: ReadonlyArray<ObservabilityEvent>; partial: boolean },
  AppError
> =>
  Effect.gen(function* () {
    const events: Array<ObservabilityEvent> = [];
    let cursor: string | undefined;
    let partial = false;
    for (;;) {
      const page = yield* query({
        kind,
        since,
        limit: PAGE_LIMIT,
        ...(cursor ? { cursor } : {}),
      });
      events.push(...page.events);
      if (!page.hasMore || !page.nextCursor) break;
      cursor = page.nextCursor;
      if (events.length >= ARRIVAL_SCAN_CEILING) {
        partial = true;
        break;
      }
    }
    return { events, partial };
  });

export interface ArrivalFunnelRepo {
  /**
   * The arrival funnel over a window, composed from the rows the join doors
   * already write. Read-only: it never opens a session and never records an
   * event of its own, because an arrival read that arrives is a door nobody
   * asked for.
   */
  readonly funnel: (input?: {
    windowMs?: number;
  }) => Effect.Effect<ArrivalFunnelReport, AppError, ObservabilityService>;
}

export class ArrivalFunnelService extends Context.Tag("ArrivalFunnelService")<
  ArrivalFunnelService,
  ArrivalFunnelRepo
>() {}

/**
 * A composition over the observability read, the way `NetworkCompositionService`
 * is. The three layers already answer `query`, so composing here keeps one
 * interpretation of "an arrival row" across memory, Neon, and SQLite instead of
 * a fourth store that could disagree with the log the operator already reads.
 */
export const ArrivalFunnelLive: Layer.Layer<ArrivalFunnelService, never, never> =
  Layer.succeed(ArrivalFunnelService, {
    funnel: (input) =>
      Effect.gen(function* () {
        const obs = yield* ObservabilityService;
        const windowMs = input?.windowMs ?? 24 * 60 * 60 * 1000;
        const since = new Date(Date.now() - windowMs);
        const arrivals = yield* readKind(obs.query, "agent_session.arrival", since);
        const opens = yield* readKind(obs.query, "agent_session.open", since);
        return aggregateArrivalFunnel({
          arrivals: arrivals.events,
          opens: opens.events,
          windowMs,
          scanned: arrivals.events.length + opens.events.length,
          partial: arrivals.partial || opens.partial,
          storeKind: storeBackend().storeKind(),
        });
      }),
  });
