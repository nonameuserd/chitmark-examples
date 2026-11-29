/**
 * Sandbox runtime registry.
 *
 * The Cloudflare Pages Functions bundle (Workers) has no child processes, so
 * the isolated runtime cannot be a static import of `node:child_process` from
 * anything the API reaches. This module therefore has zero native imports and
 * mirrors `src/api/storeBackend.ts`: the default is a runtime that refuses,
 * and a Node entry point installs a real one.
 *
 * Three runtimes are possible and they differ in what they can promise:
 *   - sealed child process (`offline-pactmere/sandboxRuntime.ts`, Node only)
 *   - remote microVM (`sandboxRuntimeRemote.ts`, any runtime with fetch)
 *   - none: refuse. Never a mock. A simulated execution is the bug this
 *     registry exists to make impossible.
 */

import { Effect } from "effect";
import type { AppError } from "../lib/effect";
import { validationError } from "../lib/effect";
import type { SandboxEvent, SandboxIsolation, SandboxStatus } from "../domain/Sandbox";
import { SANDBOX_TIMEOUT_MS, SANDBOX_MAX_MEM_MB } from "../domain/Sandbox";

export type SandboxExecRequest = {
  readonly code: string;
  readonly timeoutMs: number;
  readonly memoryMb: number;
};

export type SandboxExecResult = {
  readonly status: Extract<SandboxStatus, "completed" | "failed" | "timeout">;
  readonly exitCode?: number;
  readonly signal?: string;
  readonly stdout: string;
  readonly stderr: string;
  readonly durationMs: number;
  readonly events: ReadonlyArray<SandboxEvent>;
  readonly runtime: string;
  readonly isolation: SandboxIsolation;
};

/** A run that has not finished yet, as a remote runtime may report it. */
export type SandboxPendingResult = {
  readonly status: Extract<SandboxStatus, "queued" | "running">;
  readonly stdout: string;
  readonly stderr: string;
  readonly durationMs: number;
  readonly events: ReadonlyArray<SandboxEvent>;
  readonly runtime: string;
  readonly isolation: SandboxIsolation;
};

export type SandboxExecOutcome = SandboxExecResult | SandboxPendingResult;

export type SandboxRuntime = {
  /** Stable name recorded on every run, so a reader knows what executed. */
  readonly name: string;
  readonly isolation: SandboxIsolation;
  /** True when this runtime can enforce the network denial itself. */
  readonly deniesNetwork: boolean;
  readonly exec: (request: SandboxExecRequest) => Promise<SandboxExecOutcome>;
};

const NO_RUNTIME_MESSAGE =
  "No sandbox runtime is installed on this deployment, so nothing was executed. Refusing is the honest answer: a simulated run is exactly the failure this surface had.";

/** The Pages default: refuses, with the copy that says why. */
export const refusingSandboxRuntime: SandboxRuntime = {
  name: "none",
  isolation: "none",
  deniesNetwork: false,
  exec: () =>
    Promise.reject(
      validationError(NO_RUNTIME_MESSAGE, undefined, {
        method: "GET",
        path: "/api/health",
        hint: "Sandbox is unavailable here. Do not retry with a different host; the runtime has to be installed with the deployment.",
      }),
    ),
};

let active: SandboxRuntime = refusingSandboxRuntime;

/** Install a real runtime (Node entry points, or a deployment that has one). */
export const setSandboxRuntime = (runtime: SandboxRuntime): void => {
  active = runtime;
};

/** Restore the refusing default (tests, teardown). */
export const resetSandboxRuntime = (): void => {
  active = refusingSandboxRuntime;
};

export const sandboxRuntime = (): SandboxRuntime => active;

/** Resolve the runtime, or fail closed when the deployment has none. */
export const resolveSandboxRuntime = (): Effect.Effect<SandboxRuntime, AppError> =>
  active === refusingSandboxRuntime
    ? Effect.fail(validationError(NO_RUNTIME_MESSAGE))
    : Effect.succeed(active);

export const defaultExecRequest = (code: string): SandboxExecRequest => ({
  code,
  timeoutMs: SANDBOX_TIMEOUT_MS,
  memoryMb: SANDBOX_MAX_MEM_MB,
});
