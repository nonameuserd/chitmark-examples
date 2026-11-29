/**
 * Remote sandbox runtime: delegate execution to a separate sandbox
 * deployable over HTTP.
 *
 * This is the Live track's answer, and the only runtime the Cloudflare Pages
 * Functions bundle can use: it is pure `fetch`, so it bundles cleanly, and the
 * isolation boundary belongs to the service Pactmere is calling. That service
 * owns the microVM; Pactmere's job is to record what it reported instead of
 * inventing a result, and to refuse when it is not configured.
 *
 * Configure with `PACTMERE_SANDBOX_ENDPOINT` plus `PACTMERE_SANDBOX_TOKEN`. The
 * endpoint is checked against `isPrivateTarget` before the call, so a
 * misconfiguration cannot turn the sandbox into an SSRF gadget pointed at
 * loopback or link-local infrastructure.
 */

import type { SandboxEvent, SandboxIsolation } from "../domain/Sandbox";
import { checkUrl } from "../domain/Allowlist";
import { setSandboxRuntime } from "./sandboxRuntime";
import type {
  SandboxExecOutcome,
  SandboxExecRequest,
  SandboxRuntime,
} from "./sandboxRuntime";

const readEnv = (name: string): string | undefined => {
  try {
    const env = typeof process !== "undefined" ? process.env : undefined;
    const value = env?.[name];
    return typeof value === "string" && value.trim().length > 0
      ? value.trim()
      : undefined;
  } catch {
    return undefined;
  }
};

type RemoteReport = {
  readonly status?: string;
  readonly exitCode?: number;
  readonly signal?: string;
  readonly stdout?: string;
  readonly stderr?: string;
  readonly durationMs?: number;
  readonly isolation?: string;
  readonly events?: ReadonlyArray<{
    at: number;
    call: string;
    args?: ReadonlyArray<unknown>;
  }>;
};

const REMOTE_STATUSES = new Set(["queued", "running", "completed", "failed", "timeout"]);
const REMOTE_ISOLATIONS = new Set<SandboxIsolation>(["remote-microvm", "sealed-process"]);

export const remoteSandboxRuntime = (
  endpoint: string,
  token?: string,
): SandboxRuntime => ({
  name: `remote:${new URL(endpoint).host}`,
  isolation: "remote-microvm",
  deniesNetwork: true,
  exec: async (request: SandboxExecRequest): Promise<SandboxExecOutcome> => {
    const startedAt = Date.now();
    const check = checkUrl(endpoint);
    if (!check.allowed) {
      throw new Error(`Sandbox endpoint refused: ${check.reason}`);
    }
    const response = await fetch(endpoint, {
      method: "POST",
      redirect: "manual",
      headers: {
        "content-type": "application/json",
        ...(token ? { authorization: `Bearer ${token}` } : {}),
      },
      body: JSON.stringify({
        code: request.code,
        timeoutMs: request.timeoutMs,
        memoryMb: request.memoryMb,
      }),
    });
    if (!response.ok) {
      throw new Error(`Sandbox service returned ${response.status}`);
    }
    const report = (await response.json()) as RemoteReport;
    const durationMs = report.durationMs ?? Date.now() - startedAt;
    const events: ReadonlyArray<SandboxEvent> = report.events?.map((e) => ({
      at: e.at,
      call: e.call,
      args: e.args ?? [],
    })) ?? [
      { at: 0, call: "delegated", args: [new URL(endpoint).host] },
      { at: durationMs, call: "reported", args: [report.status ?? "unknown"] },
    ];
    const isolation: SandboxIsolation = REMOTE_ISOLATIONS.has(
      report.isolation as SandboxIsolation,
    )
      ? (report.isolation as SandboxIsolation)
      : "remote-microvm";
    const status = report.status ?? "failed";
    if (!REMOTE_STATUSES.has(status)) {
      throw new Error(`Sandbox service reported an unknown status: ${status}`);
    }
    const known = status as SandboxExecOutcome["status"];
    if (status === "queued" || status === "running") {
      return {
        status: known,
        stdout: report.stdout ?? "",
        stderr: report.stderr ?? "",
        durationMs,
        events,
        runtime: `remote:${new URL(endpoint).host}`,
        isolation,
      };
    }
    return {
      status: known,
      ...(typeof report.exitCode === "number" ? { exitCode: report.exitCode } : {}),
      ...(report.signal ? { signal: report.signal } : {}),
      stdout: report.stdout ?? "",
      stderr: report.stderr ?? "",
      durationMs,
      events,
      runtime: `remote:${new URL(endpoint).host}`,
      isolation,
    };
  },
});

/** Install the remote runtime when this deployment configures one. */
export const installRemoteSandboxRuntimeIfConfigured = (env?: {
  readonly PACTMERE_SANDBOX_ENDPOINT?: string;
  readonly PACTMERE_SANDBOX_TOKEN?: string;
}): void => {
  const endpoint = env
    ? env.PACTMERE_SANDBOX_ENDPOINT?.trim()
    : readEnv("PACTMERE_SANDBOX_ENDPOINT");
  if (!endpoint) return;
  setSandboxRuntime(
    remoteSandboxRuntime(
      endpoint,
      env ? env.PACTMERE_SANDBOX_TOKEN : readEnv("PACTMERE_SANDBOX_TOKEN"),
    ),
  );
};
