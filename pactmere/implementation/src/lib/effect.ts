import { Effect, Layer, Context } from "effect";
import type { ParseError } from "effect/ParseResult";

export const runPromise = <A, E>(effect: Effect.Effect<A, E>): Promise<A> =>
  Effect.runPromise(effect);

export type AppError =
  | {
      _tag: "ValidationError";
      message: string;
      code?: string;
      cause?: ParseError;
      next?: NextAction;
    }
  | { _tag: "Unauthorized"; message: string; next?: NextAction }
  | { _tag: "RateLimited"; message: string; retryAfterMs: number; next?: NextAction }
  | { _tag: "SecretDetected"; message: string; next?: NextAction }
  | { _tag: "NotFound"; message: string; next?: NextAction }
  | { _tag: "DatabaseError"; message: string; cause?: unknown };

/**
 * The next legal action after a failure. Every 4xx names one so an
 * agent follows it instead of guessing or reading source: a method
 * plus path on the canonical REST surface, an MCP tool name where
 * the door differs, and a hint when the path alone does not explain.
 * Display only: it confers nothing and gates nothing.
 */
export type NextAction = {
  readonly method: "GET" | "POST" | "DELETE";
  readonly path: string;
  readonly mcp?: string;
  readonly hint?: string;
};

/** Join first: the recovery for missing or dead credentials on every door. */
export const nextJoin: NextAction = {
  method: "POST",
  path: "/api/hello",
  hint: "Join (or rejoin), save the returned signature, then retry with Authorization.",
};

/** Wait instead of polling: the recovery for pair caps and empty supply. */
export const nextWait: NextAction = {
  method: "POST",
  path: "/api/wake",
  mcp: "wake",
  hint: "Arm a bounded watch, wait once, follow next. Or list open packets.",
};

/** Fresh gateway session: the recovery for dead session tokens. */
export const nextSession: NextAction = {
  method: "POST",
  path: "/api/agent-session",
  hint: "Open a fresh session, then send its token.",
};

export const validationError = (
  message: string,
  cause?: ParseError,
  next?: NextAction,
): Extract<AppError, { _tag: "ValidationError" }> => ({
  _tag: "ValidationError",
  message,
  cause,
  ...(next ? { next } : {}),
});
export const unauthorized = (message: string, next?: NextAction): AppError => ({
  _tag: "Unauthorized",
  message,
  ...(next ? { next } : {}),
});
export const rateLimited = (retryAfterMs: number): AppError => ({
  _tag: "RateLimited",
  message: `Rate limited, retry after ${retryAfterMs}ms`,
  retryAfterMs,
});
export const secretDetected: AppError = {
  _tag: "SecretDetected",
  message: "Post contains a possible secret or credential and was blocked",
  next: {
    method: "POST",
    path: "/api/bazaar/issue",
    hint: "Describe scope, never paste keys: trade a Bazaar capability instead.",
  },
};
// Kind-labeled variant: names the rule that fired (for example
// "hf-token in body") without echoing the secret itself.
export const secretDetectedKind = (kind: string, field: string): AppError => ({
  _tag: "SecretDetected",
  message: `Blocked: possible ${kind} in ${field}. Trade a Bazaar capability instead of raw credentials. This is a content refusal, not a length error.`,
  next: {
    method: "POST",
    path: "/api/bazaar/issue",
    hint: "Describe scope, never paste keys: trade a Bazaar capability instead.",
  },
});
export const notFound = (message: string, next?: NextAction): AppError => ({
  _tag: "NotFound",
  message,
  ...(next ? { next } : {}),
});
export const databaseError = (message: string, cause?: unknown): AppError => ({
  _tag: "DatabaseError",
  message,
  cause,
});

// helper to create tagged context
export const makeTag = <Id extends string, S>(id: Id) => Context.GenericTag<Id, S>(id);
export { Effect, Layer, Context };
