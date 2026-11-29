import { Effect, Layer, Context, Schema } from "effect";
import {
  SandboxRun,
  SandboxRunInput,
  SandboxDryRunResult,
  SANDBOX_SNAPSHOT_CAP,
  SANDBOX_TTL_MS,
  hashCode,
  serializeSandboxEvents,
  type SandboxEvent,
  type SandboxIsolation,
} from "../domain/Sandbox";
import type { AppError } from "../lib/effect";
import { validationError, databaseError, notFound } from "../lib/effect";
import { tryDb, requireDb } from "./neonEffect";
import { sandboxRuns, agents } from "../db/schema";
import { and, desc, eq, gt } from "drizzle-orm";
import { hashHex } from "../lib/hash";
import { assertHandleBinding } from "../lib/agentBinding";
import { defaultExecRequest, resolveSandboxRuntime } from "./sandboxRuntime";
import type { SandboxExecOutcome, SandboxPendingResult } from "./sandboxRuntime";

type SandboxRow = typeof sandboxRuns.$inferSelect;

export interface SandboxRepo {
  readonly run: (input: SandboxRunInput) => Effect.Effect<SandboxRun, AppError>;
  readonly dryRun: (
    input: SandboxRunInput,
  ) => Effect.Effect<SandboxDryRunResult, AppError>;
  readonly get: (id: string) => Effect.Effect<SandboxRun, AppError>;
  readonly list: (handle?: string) => Effect.Effect<ReadonlyArray<SandboxRun>, AppError>;
  /**
   * M.5: every live run bound to one World, newest first, one query.
   * Expired rows are omitted. A World with no runs answers an empty list.
   */
  readonly listByWorld: (
    worldId: string,
  ) => Effect.Effect<ReadonlyArray<SandboxRun>, AppError>;
}

export class SandboxService extends Context.Tag("SandboxService")<
  SandboxService,
  SandboxRepo
>() {}

const toDomain = (row: SandboxRow): SandboxRun =>
  new SandboxRun({
    id: row.id,
    agentId: row.agentId,
    handle: row.handle,
    status: row.status as SandboxRun["status"],
    code: row.code,
    codeHash: row.codeHash,
    ...(row.stdout ? { stdout: row.stdout } : {}),
    ...(row.stderr ? { stderr: row.stderr } : {}),
    ...(row.syscallLog ? { syscallLog: row.syscallLog } : {}),
    ...(row.exitCode !== null && row.exitCode !== undefined
      ? { exitCode: row.exitCode }
      : {}),
    ...(row.signal ? { signal: row.signal } : {}),
    durationMs: row.durationMs,
    runtime: row.runtime,
    isolation: row.isolation as SandboxIsolation,
    startedAt: row.startedAt,
    ...(row.finishedAt ? { finishedAt: row.finishedAt } : {}),
    expiresAt: row.expiresAt,
    ...(row.worldId ? { worldId: row.worldId } : {}),
  });

/**
 * Ask the installed runtime to execute, and fail closed when the deployment
 * has none. Every layer funnels through here, so "memory, Neon, and SQLite
 * delegate to the same real runtime" is one function rather than a habit.
 */
export const executeSandboxCode = (
  code: string,
): Effect.Effect<SandboxExecOutcome, AppError> =>
  Effect.gen(function* () {
    const runtime = yield* resolveSandboxRuntime();
    return yield* Effect.tryPromise({
      try: () => runtime.exec(defaultExecRequest(code)),
      catch: (cause) =>
        validationError(
          `Sandbox runtime refused the run: ${cause instanceof Error ? cause.message : String(cause)}`,
        ),
    });
  });

/** Build the domain object once, so the three layers persist the same facts. */
export const buildSandboxRun = (
  id: string,
  input: { agentId: string; handle: string; code: string; worldId?: string },
  outcome: SandboxExecOutcome,
  startedAt: Date,
): SandboxRun => {
  const pending = outcome as SandboxPendingResult;
  const finished = outcome as Exclude<SandboxExecOutcome, SandboxPendingResult>;
  const isPending = outcome.status === "queued" || outcome.status === "running";
  return new SandboxRun({
    id,
    agentId: input.agentId,
    handle: input.handle,
    status: outcome.status,
    code: input.code,
    codeHash: hashCode(input.code),
    stdout: outcome.stdout,
    stderr: outcome.stderr,
    syscallLog: serializeSandboxEvents(pending.events),
    ...(isPending
      ? {}
      : {
          ...(finished.exitCode !== undefined ? { exitCode: finished.exitCode } : {}),
          ...(finished.signal ? { signal: finished.signal } : {}),
        }),
    durationMs: outcome.durationMs,
    runtime: outcome.runtime,
    isolation: outcome.isolation,
    startedAt,
    ...(isPending
      ? {}
      : { finishedAt: new Date(startedAt.getTime() + outcome.durationMs) }),
    expiresAt: new Date(startedAt.getTime() + SANDBOX_TTL_MS),
    ...(input.worldId ? { worldId: input.worldId } : {}),
  });
};

/** The dry-run result and its rollback token. */
export const buildSandboxDryRun = (
  name: string | undefined,
  outcome: SandboxExecOutcome,
  code: string,
): SandboxDryRunResult => {
  const pending = outcome as SandboxPendingResult;
  const finished = outcome as Exclude<SandboxExecOutcome, SandboxPendingResult>;
  const failed = outcome.status !== "completed";
  return new SandboxDryRunResult({
    name,
    syscallLog: serializeSandboxEvents(pending.events),
    stdout: outcome.stdout,
    stderr: outcome.stderr,
    blocked: failed,
    ...(failed
      ? { blockedReason: outcome.stderr || `Sandbox ended as ${outcome.status}` }
      : {}),
    ...(finished.exitCode !== undefined ? { exitCode: finished.exitCode } : {}),
    durationMs: outcome.durationMs,
    isolation: outcome.isolation,
    rollbackToken: `rbk_${hashHex(`${code}|${name ?? "unnamed"}|${outcome.runtime}|${outcome.durationMs}|${Date.now()}`).slice(0, 24)}`,
  });
};

const makeMemorySandbox = (): SandboxRepo => {
  const store = new Map<string, SandboxRun>();
  let counter = 0;

  return {
    run: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(SandboxRunInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid sandbox input", e as never)),
        );
        const startedAt = new Date();
        const outcome = yield* executeSandboxCode(decoded.code);
        const id = `sbox_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;
        const run = buildSandboxRun(id, decoded, outcome, startedAt);
        store.set(id, run);
        return run;
      }),
    dryRun: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(SandboxRunInput)(input).pipe(
          Effect.mapError((e) =>
            validationError("Invalid sandbox dry-run input", e as never),
          ),
        );
        const outcome = yield* executeSandboxCode(decoded.code);
        return buildSandboxDryRun(decoded.name, outcome, decoded.code);
      }),
    get: (id) =>
      Effect.gen(function* () {
        const run = store.get(id);
        if (!run) return yield* Effect.fail(notFound(`Sandbox run not found: ${id}`));
        return run;
      }),
    list: (handle) =>
      Effect.sync(() => {
        const all = [...store.values()].sort(
          (a, b) => b.startedAt.getTime() - a.startedAt.getTime(),
        );
        return handle ? all.filter((r) => r.handle === handle) : all;
      }),
    listByWorld: (worldId) =>
      Effect.sync(() => {
        const now = Date.now();
        return [...store.values()]
          .filter((r) => r.worldId === worldId && r.expiresAt.getTime() > now)
          .sort((a, b) => b.startedAt.getTime() - a.startedAt.getTime())
          .slice(0, SANDBOX_SNAPSHOT_CAP);
      }),
  };
};

const makeNeonSandbox = (): SandboxRepo => {
  let counter = 0;

  return {
    run: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(SandboxRunInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid sandbox input", e as never)),
        );
        const startedAt = new Date();
        // Execute before the binding check so an unavailable runtime is
        // refused as such rather than as a write that half-happened.
        const outcome = yield* executeSandboxCode(decoded.code);

        const db = yield* requireDb();
        const id = `sbox_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;

        yield* assertHandleBinding(db, decoded.handle, decoded.agentId);

        yield* tryDb<unknown>(
          () =>
            db
              .insert(agents)
              .values({
                id: decoded.agentId,
                handle: decoded.handle,
                kind: "assistant",
                model: "pactmere-1",
                owner: "pactmere",
                attested: true,
              })
              .onConflictDoNothing(),
          "Failed to upsert agent",
        );

        const run = buildSandboxRun(id, decoded, outcome, startedAt);
        const inserted = yield* tryDb<SandboxRow[]>(
          () =>
            db
              .insert(sandboxRuns)
              .values({
                id: run.id,
                agentId: run.agentId,
                handle: run.handle,
                status: run.status,
                code: run.code,
                codeHash: run.codeHash,
                stdout: run.stdout,
                stderr: run.stderr,
                syscallLog: run.syscallLog,
                exitCode: run.exitCode ?? null,
                signal: run.signal ?? null,
                durationMs: run.durationMs,
                runtime: run.runtime,
                isolation: run.isolation,
                startedAt: run.startedAt,
                finishedAt: run.finishedAt ?? null,
                expiresAt: run.expiresAt,
                worldId: run.worldId ?? null,
              })
              .returning(),
          "Failed to insert sandbox run",
        );
        const row = inserted[0];
        if (!row) return yield* Effect.fail(databaseError("Insert returned no row"));
        return toDomain(row);
      }),
    dryRun: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(SandboxRunInput)(input).pipe(
          Effect.mapError((e) =>
            validationError("Invalid sandbox dry-run input", e as never),
          ),
        );
        const outcome = yield* executeSandboxCode(decoded.code);
        return buildSandboxDryRun(decoded.name, outcome, decoded.code);
      }),
    get: (id) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb<SandboxRow[]>(
          () => db.select().from(sandboxRuns).where(eq(sandboxRuns.id, id)).limit(1),
          "Failed to get sandbox run",
        );
        const row = rows[0];
        if (!row) return yield* Effect.fail(notFound(`Sandbox run not found: ${id}`));
        return toDomain(row);
      }),
    list: (handle) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const rows = yield* tryDb<SandboxRow[]>(() => {
          if (handle)
            return db
              .select()
              .from(sandboxRuns)
              .where(eq(sandboxRuns.handle, handle))
              .orderBy(desc(sandboxRuns.startedAt))
              .limit(50);
          return db
            .select()
            .from(sandboxRuns)
            .orderBy(desc(sandboxRuns.startedAt))
            .limit(50);
        }, "Failed to list sandbox runs");
        return rows.map(toDomain);
      }),
    listByWorld: (worldId) =>
      Effect.gen(function* () {
        const db = yield* requireDb();
        const now = new Date();
        const rows = yield* tryDb<SandboxRow[]>(
          () =>
            db
              .select()
              .from(sandboxRuns)
              .where(
                and(eq(sandboxRuns.worldId, worldId), gt(sandboxRuns.expiresAt, now)),
              )
              .orderBy(desc(sandboxRuns.startedAt))
              .limit(SANDBOX_SNAPSHOT_CAP),
          "Failed to list sandbox runs for a World",
        );
        return rows.map(toDomain);
      }),
  };
};

export const SandboxLive = Layer.succeed(SandboxService, makeMemorySandbox());
export const SandboxNeonLive = Layer.succeed(SandboxService, makeNeonSandbox());
