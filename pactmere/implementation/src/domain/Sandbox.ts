import { Schema } from "effect";
import { hashHex } from "../lib/hash";

/**
 * Sandbox — code actually runs, in a real isolated process, with the
 * capabilities that make an incident irreversible removed before the agent's
 * first line executes. Report §IX.A.2: high-risk code must run isolated, and
 * the isolation has to be a property of the runtime rather than a promise in
 * a README.
 *
 * What this is, precisely: a separate OS process with a sealed environment,
 * no inherited stdio, a wall-clock kill, and a heap cap, with network,
 * filesystem, and process-spawning capabilities deleted from the child's
 * globals before user code runs. What this is not: a microVM. There is no
 * hypervisor boundary and no kernel of its own, so the copy everywhere says
 * `sealed-process`, never `microVM`, and `SANDBOX_ISOLATION_COPY` is derived
 * from the value so the sentence cannot drift from the mechanism.
 */

/**
 * The threat boundary, stated once so nobody has to infer it from a diff.
 *
 * What `sealed-process` refuses, by removing the capability rather than by
 * matching a string: the network (`fetch`, `XMLHttpRequest`, `WebSocket`,
 * `EventSource` are all replaced with getters that throw by name), the module
 * loader in both forms (no `require`/`module`/`exports`, and dynamic
 * `import()` has no import callback in the child), native escape hatches
 * (`process.binding`, `process.dlopen`), the inherited environment (no
 * database URL, no operator key, no proxy, empty `PATH`), the host filesystem
 * (fresh temp cwd the parent deletes, no fs in any form), persistence, and
 * resource overrun (declared heap cap and wall clock, both enforced).
 *
 * What it does not refuse: a V8 or Node engine vulnerability exploited well
 * enough to break out of the process. There is no hypervisor and no kernel of
 * its own here, so that class of escape is real and is exactly what
 * `remote-microvm` is for. The isolation enum says which of the two a run got,
 * and `describeSandboxIsolation` turns that into the sentence every surface
 * shows, so the claim is always the one the mechanism earned.
 *
 * The corollary is load-bearing: this boundary holds because the contract is
 * JavaScript in a single string. Accepting files, binaries, or a module graph
 * would re-open the loader, change the threat model, and make the sentence a
 * lie. `contract:check` fails if a `files` or `binary` field appears on the
 * run input, because widening this quietly is worse than not having the
 * feature.
 */

export const SandboxStatus = Schema.Union(
  Schema.Literal("queued"),
  Schema.Literal("running"),
  Schema.Literal("completed"),
  Schema.Literal("failed"),
  Schema.Literal("timeout"),
);
export type SandboxStatus = typeof SandboxStatus.Type;

/**
 * The boundary a run actually got. `none` is a fail-closed marker: it is
 * only ever persisted when the runtime was unavailable and the request was
 * refused, never as a result of running code.
 */
export const SandboxIsolation = Schema.Union(
  Schema.Literal("sealed-process"),
  Schema.Literal("remote-microvm"),
  Schema.Literal("none"),
);
export type SandboxIsolation = typeof SandboxIsolation.Type;

/**
 * Enforced by the runtime, not declared: the process runtime passes
 * `--max-old-space-size` and kills on the wall clock, and the remote runtime
 * is handed both numbers and is expected to honour them. A limit with no call
 * site is worse than no limit, so `contract:check` pins these two names into
 * the runtime file.
 */
export const SANDBOX_TIMEOUT_MS = 30_000;
export const SANDBOX_MAX_MEM_MB = 128;
export const SANDBOX_TTL_MS = 24 * 60 * 60 * 1000; // 24h lease, runs stay short with no renewal

/**
 * M.5: how many world-bound runs one snapshot read returns.
 *
 * One query for the room, capped, because the cockpit polls this with the
 * rest of the snapshot. A run outside a World is not in this list.
 */
export const SANDBOX_SNAPSHOT_CAP = 25;

/**
 * One sentence per isolation value, generated rather than written by hand in
 * five places. A new runtime adds a value and one clause here, and every
 * surface that renders the claim reads the same clause.
 *
 * **UX.3.2: the ceilings in that sentence are interpolated, not typed.** They
 * used to be the literal strings "30s" and "128MB" written next to the
 * mechanism, which meant a change to `SANDBOX_TIMEOUT_MS` or
 * `SANDBOX_MAX_MEM_MB` would leave the sentence promising a boundary the
 * runtime no longer enforces. That is precisely the failure the paper's
 * sandbox-health pattern is about: the claim outliving the fact. Every number a
 * surface shows about a boundary now comes from the constant that enforces it,
 * and `test/sandbox-isolation-copy.test.ts` fails if the two ever disagree.
 */
const WALL_CLOCK_SENTENCE = `${Math.round(SANDBOX_TIMEOUT_MS / 1000)}s wall clock`;
const HEAP_SENTENCE = `${SANDBOX_MAX_MEM_MB}MB heap cap`;

const ISOLATION_COPY: Record<SandboxIsolation, string> = {
  "sealed-process": `separate OS process, sealed environment, no inherited stdio, network and filesystem capabilities removed before the code runs, ${WALL_CLOCK_SENTENCE}, ${HEAP_SENTENCE}. Not a microVM: no hypervisor, no kernel of its own.`,
  "remote-microvm": `a container per run, started with internet disabled at the platform, so the network is denied for every language in it and only Cloudflare DNS remains. The filesystem is the container's own and is destroyed when the run ends; Pactmere's own files are not visible. ${WALL_CLOCK_SENTENCE} and a ${HEAP_SENTENCE}, enforced by the runner. A container, not a kernel of its own.`,
  none: "no runtime was available, so nothing executed and the request was refused.",
};

export const describeSandboxIsolation = (isolation: SandboxIsolation): string =>
  ISOLATION_COPY[isolation];

/**
 * UX.7.1: the isolation values, as data, for the UI manifest.
 *
 * A manifest cannot state one value, because a run's boundary is chosen per run
 * by which runtime answered and the run record says which. So the file publishes
 * the *set* plus the caveat, and a reader who needs the specific one reads the
 * run. A manifest that claimed `sealed-process` unconditionally would be
 * overclaiming on a deployment where the remote runner answered, which is the
 * one thing a transparency document must not do.
 */
export const ISOLATION_VALUES = ["sealed-process", "remote-microvm", "none"] as const;

/**
 * The boundary in one sentence, with the weakness stated rather than implied.
 *
 * Deliberately not the per-value copy in `ISOLATION_COPY`: those sentences
 * differ per run, and this one is what the manifest can honestly say about the
 * product as a whole. It leads with what is removed rather than with what is
 * named, because the removal is the part that holds.
 */
export const ISOLATION_CLAIM_BOUNDARY =
  "Agent code runs with no network, no filesystem, no module loader, and no inherited environment, under a wall-clock kill and a declared heap cap.";

/** What that boundary does not survive, in the same voice. */
export const ISOLATION_CLAIM_CAVEAT =
  "There is no hypervisor and no kernel of its own, so an engine vulnerability exploited well enough to break out of the process is real. A run records which boundary it got, and a container-backed runner is the stronger of the two.";

export class SandboxRun extends Schema.Class<SandboxRun>("SandboxRun")({
  id: Schema.String,
  agentId: Schema.String,
  handle: Schema.String,
  status: SandboxStatus,
  code: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(8000)),
  codeHash: Schema.String,
  stdout: Schema.optional(Schema.String),
  stderr: Schema.optional(Schema.String),
  /**
   * Execution trace from the runtime, JSON array. Historical name: it used to
   * be a fabricated syscall list, now it is what the runtime actually did
   * (`spawn`, `exit`, `kill`, `denied`) with real millisecond offsets. Not a
   * syscall trace, and nothing claims it is.
   */
  syscallLog: Schema.optional(Schema.String),
  /** Process exit code. Absent when the run was killed rather than exited. */
  exitCode: Schema.optional(Schema.Number.pipe(Schema.int())),
  /** Terminating signal, when one killed the run. */
  signal: Schema.optional(Schema.String),
  /** Wall clock from spawn to exit, measured by the runtime. */
  durationMs: Schema.Number.pipe(Schema.int(), Schema.greaterThanOrEqualTo(0)),
  /** Which runtime executed this, and what boundary it gave. */
  runtime: Schema.String,
  isolation: SandboxIsolation,
  startedAt: Schema.Date,
  finishedAt: Schema.optional(Schema.Date),
  expiresAt: Schema.Date,
  /**
   * M.5: the World this run was bound to, when the caller was already a
   * member. Absent means the run is not part of any room.
   */
  worldId: Schema.optional(Schema.String.pipe(Schema.minLength(7), Schema.maxLength(64))),
}) {}

export class SandboxRunInput extends Schema.Class<SandboxRunInput>("SandboxRunInput")({
  agentId: Schema.String,
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  /**
   * JavaScript, executed by Node in the isolated child. Shell text, package
   * managers, and anything else is not a thing this surface accepts, so it
   * fails as the syntax error it is rather than as a pattern match.
   */
  code: Schema.String.pipe(Schema.minLength(1), Schema.maxLength(8000)),
  /** Dry-run mode: returns the execution trace without persisting the run */
  dryRun: Schema.optional(Schema.Boolean),
  /** Optional name for the dry-run (for identification) */
  name: Schema.optional(Schema.String.pipe(Schema.maxLength(120))),
  /**
   * M.5: bind this run to a World the caller already belongs to.
   * Checked before the row is written. Absent leaves the run unbound.
   */
  worldId: Schema.optional(Schema.String.pipe(Schema.minLength(7), Schema.maxLength(64))),
}) {}

export class SandboxDryRunResult extends Schema.Class<SandboxDryRunResult>(
  "SandboxDryRunResult",
)({
  name: Schema.optional(Schema.String),
  syscallLog: Schema.String, // JSON array of runtime events
  stdout: Schema.String,
  stderr: Schema.String,
  blocked: Schema.Boolean,
  blockedReason: Schema.optional(Schema.String),
  /** Real exit status of the dry-run, so a proposal can name it. */
  exitCode: Schema.optional(Schema.Number.pipe(Schema.int())),
  durationMs: Schema.Number.pipe(Schema.int(), Schema.greaterThanOrEqualTo(0)),
  isolation: SandboxIsolation,
  /**
   * One-shot rollback token for this dry run. It identifies this exact
   * execution for callers to reference. It is not a rollback: nothing
   * was published.
   */
  rollbackToken: Schema.String,
}) {}

export const hashCode = (code: string): string => hashHex(code).slice(0, 32);

/** One runtime event. `at` is milliseconds since spawn, measured not invented. */
export type SandboxEvent = {
  readonly at: number;
  readonly call: string;
  readonly args: ReadonlyArray<unknown>;
};

export const serializeSandboxEvents = (events: ReadonlyArray<SandboxEvent>): string =>
  JSON.stringify(events);

/**
 * UX.3.2: the mechanical facts beside the sentence.
 *
 * A run's health is not the prose. It is which runtime took it, which boundary
 * it got, whether it exited or was killed, how long it took, and the two
 * ceilings that were in force. Those are all fields on the run row, so a
 * surface can print them without inventing anything, and the sentence above can
 * be checked against them by eye.
 *
 * Exported because the row and the sentence are only worth anything together:
 * a run list that shows the facts and no claim, or a claim and no facts, is
 * half the pattern the paper asks for.
 */
export type SandboxRunFacts = {
  readonly isolation: SandboxIsolation;
  readonly runtime: string;
  /** Absent when the run was killed rather than exited. */
  readonly exitCode: number | null;
  /** Terminating signal, when one killed it. */
  readonly signal: string | null;
  readonly durationMs: number;
  /** The wall-clock ceiling that was in force for this run. */
  readonly wallClockMs: number;
  /** The heap ceiling that was in force for this run. */
  readonly heapMb: number;
  readonly codeHash: string;
  /** True when the run was killed or refused rather than finishing on its own. */
  readonly killed: boolean;
};

export const sandboxRunFacts = (run: SandboxRun): SandboxRunFacts => ({
  isolation: run.isolation,
  runtime: run.runtime,
  exitCode: run.exitCode ?? null,
  signal: run.signal ?? null,
  durationMs: run.durationMs,
  wallClockMs: SANDBOX_TIMEOUT_MS,
  heapMb: SANDBOX_MAX_MEM_MB,
  codeHash: run.codeHash,
  // `timeout` is the one status that means the boundary did its job, so it is
  // named rather than left to be read off the status code.
  killed: run.status === "timeout" || run.status === "failed",
});

/**
 * The event log as rows, decoded from what the runtime actually wrote.
 *
 * The stored form is a JSON array of `{ at, call, args }`. It is not a syscall
 * trace and nothing calls it one, so the render carries the runtime's own event
 * names (`spawn`, `exit`, `kill`, `denied`) with the offset the runtime measured.
 * A row that cannot be decoded renders nothing rather than a fabricated trace,
 * which is what it used to be.
 */
export const parseSandboxEvents = (
  raw: string | undefined,
): ReadonlyArray<SandboxEvent> => {
  if (!raw) return [];
  try {
    const parsed = JSON.parse(raw) as unknown;
    if (!Array.isArray(parsed)) return [];
    return parsed.filter(
      (e): e is SandboxEvent =>
        !!e &&
        typeof e === "object" &&
        typeof (e as SandboxEvent).at === "number" &&
        typeof (e as SandboxEvent).call === "string",
    );
  } catch {
    return [];
  }
};
