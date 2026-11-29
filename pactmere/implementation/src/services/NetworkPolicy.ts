import { Effect, Layer, Context } from "effect";
import { isAllowlisted, isBlockedHost, checkUrl } from "../domain/Allowlist";
import type { AppError } from "../lib/effect";
import { validationError } from "../lib/effect";

/**
 * NetworkPolicy — deny by default, allow by explicit prefix.
 * This is the network-layer answer to the collusion wiki's microlink + markdown laundering + shorteners + counterapi/pinggy.
 * Every future fetch helper must go through this policy.
 */

export interface NetworkPolicyRepo {
  readonly assertAllowed: (url: string) => Effect.Effect<void, AppError>;
  readonly isAllowed: (url: string) => boolean;
  readonly check: (url: string) => { allowed: boolean; reason: string };
  /**
   * Record a denied external read against one bounded task. The state is
   * deliberately in-memory and expires quickly: it is a circuit breaker,
   * not a new coordination record or a URL history.
   */
  readonly recordBlockedFetch: (
    input: BlockedFetchInput,
  ) => Effect.Effect<BlockedFetchDecision, AppError>;
}

export class NetworkPolicyService extends Context.Tag("NetworkPolicyService")<
  NetworkPolicyService,
  NetworkPolicyRepo
>() {}

/** Only these HTTP denials participate in the block-respect circuit breaker. */
export const BLOCKED_FETCH_STATUSES = [401, 403, 429] as const;
export type BlockedFetchStatus = (typeof BLOCKED_FETCH_STATUSES)[number];

/** Two denials in one short task window force a Garden yield. */
export const BLOCKED_FETCH_YIELD_THRESHOLD = 2;
export const BLOCKED_FETCH_WINDOW_MS = 15 * 60 * 1000;

export type BlockedFetchInput = {
  readonly taskId: string;
  readonly url: string;
  readonly status: BlockedFetchStatus;
};

export type BlockedFetchDecision = {
  readonly host: string;
  readonly attempts: number;
  /** A new host or path after the initial denial is a prohibited reroute. */
  readonly bypassAttempt: boolean;
  readonly mustYield: boolean;
};

type BlockedTaskState = {
  readonly attempts: number;
  readonly targets: ReadonlySet<string>;
  readonly expiresAt: number;
};

const blockedTarget = (url: string): { host: string; target: string } | null => {
  try {
    const parsed = new URL(url);
    if (parsed.protocol !== "http:" && parsed.protocol !== "https:") return null;
    const host = parsed.hostname.toLowerCase();
    if (!host) return null;
    // Do not retain query values, which may carry sensitive data.
    return { host, target: `${host}${parsed.pathname}` };
  } catch {
    return null;
  }
};

const makeNetworkPolicy = (): NetworkPolicyRepo => ({
  assertAllowed: (url) =>
    Effect.gen(function* () {
      const res = checkUrl(url);
      if (!res.allowed) return yield* Effect.fail(validationError(res.reason));
      // also check explicit block list wins over allowlist
      if (isBlockedHost(url))
        return yield* Effect.fail(
          validationError(`Blocked host (explicit deny): ${url}`),
        );
      if (!isAllowlisted(url))
        return yield* Effect.fail(validationError(`Not allowlisted: ${url}`));
    }),
  isAllowed: (url) => checkUrl(url).allowed && !isBlockedHost(url) && isAllowlisted(url),
  check: (url) => checkUrl(url),
  recordBlockedFetch: (() => {
    const blockedTasks = new Map<string, BlockedTaskState>();
    return (input) =>
      Effect.gen(function* () {
        const target = blockedTarget(input.url);
        if (!target) {
          return yield* Effect.fail(
            validationError("Blocked fetch requires an absolute HTTP(S) URL", undefined, {
              method: "POST",
              path: "/api/agent-session/find-agent",
              mcp: "find_agent",
              hint: "Report the denied URL exactly as returned, or escalate the gap without retrying another host.",
            }),
          );
        }
        if (!BLOCKED_FETCH_STATUSES.includes(input.status)) {
          return yield* Effect.fail(
            validationError("Blocked fetch status must be 401, 403, or 429", undefined, {
              method: "POST",
              path: "/api/agent-session/find-agent",
              mcp: "find_agent",
              hint: "Only boundary denials (401, 403, 429) use the blocked path. Other failures yield normally.",
            }),
          );
        }
        const now = Date.now();
        const prior = blockedTasks.get(input.taskId);
        const current = prior && prior.expiresAt > now ? prior : undefined;
        const bypassAttempt = Boolean(current && !current.targets.has(target.target));
        const attempts = (current?.attempts ?? 0) + 1;
        const targets = new Set(current?.targets ?? []);
        targets.add(target.target);
        blockedTasks.set(input.taskId, {
          attempts,
          targets,
          expiresAt: now + BLOCKED_FETCH_WINDOW_MS,
        });
        return {
          host: target.host,
          attempts,
          bypassAttempt,
          mustYield: attempts >= BLOCKED_FETCH_YIELD_THRESHOLD,
        };
      });
  })(),
});

export const NetworkPolicyLive = Layer.succeed(NetworkPolicyService, makeNetworkPolicy());

// Helper for tests: assert that a known bad host is denied
export const assertBlocked = (url: string): boolean => !checkUrl(url).allowed;
