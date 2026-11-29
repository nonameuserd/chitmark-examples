import { Effect, Layer, Schema } from "effect";
import {
  SandboxRun,
  SandboxRunInput,
  SandboxDryRunResult,
  SANDBOX_SNAPSHOT_CAP,
  SANDBOX_TTL_MS,
  hashCode,
  type SandboxIsolation,
} from "../../src/domain/Sandbox";
import { validationError, databaseError, notFound } from "../../src/lib/effect";
import { trySqlite, requireSqliteDb } from "../db/store";
import { issueId } from "../db/ids";
import { sandboxRuns, agents } from "../db/schema-sqlite";
import { and, desc, eq, gt } from "drizzle-orm";
import {
  SandboxService,
  buildSandboxDryRun,
  buildSandboxRun,
  executeSandboxCode,
} from "../../src/services/SandboxService";
import type { SandboxRepo } from "../../src/services/SandboxService";
import { assertSqliteHandleBinding } from "../db/store";

type SandboxRow = typeof sandboxRuns.$inferSelect;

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
 * SQLite twin of the Sandbox. It persists to the local file and executes
 * through the same installed runtime as the memory and Neon layers, so an
 * offline node is not a node with a weaker sandbox: `executeSandboxCode` is
 * the shared entry point, not a re-implementation.
 */
const makeSqliteSandbox = (): SandboxRepo => {
  return {
    run: (input) =>
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(SandboxRunInput)(input).pipe(
          Effect.mapError((e) => validationError("Invalid sandbox input", e as never)),
        );
        const db = yield* requireSqliteDb();
        // Authorization first, exactly as the Neon layer does: a caller who
        // may not claim this handle never gets their code executed.
        yield* assertSqliteHandleBinding(db, decoded.handle, decoded.agentId);

        const startedAt = new Date();
        const outcome = yield* executeSandboxCode(decoded.code);
        const id = issueId("sbox");
        const now = new Date();

        yield* trySqlite<unknown>(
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
                reputation: 0,
                createdAt: now,
              })
              .onConflictDoNothing()
              .run(),
          "Failed to upsert agent",
        );

        const run = buildSandboxRun(id, decoded, outcome, startedAt);
        const inserted = yield* trySqlite<SandboxRow[]>(
          () =>
            db
              .insert(sandboxRuns)
              .values({
                id: run.id,
                agentId: run.agentId,
                handle: run.handle,
                status: run.status,
                code: run.code,
                codeHash: hashCode(run.code),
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
              .returning()
              .all(),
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
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<SandboxRow[]>(
          () =>
            db.select().from(sandboxRuns).where(eq(sandboxRuns.id, id)).limit(1).all(),
          "Failed to get sandbox run",
        );
        const row = rows[0];
        if (!row) return yield* Effect.fail(notFound(`Sandbox run not found: ${id}`));
        return toDomain(row);
      }),
    list: (handle) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const rows = yield* trySqlite<SandboxRow[]>(() => {
          if (handle)
            return db
              .select()
              .from(sandboxRuns)
              .where(eq(sandboxRuns.handle, handle))
              .orderBy(desc(sandboxRuns.startedAt))
              .limit(50)
              .all();
          return db
            .select()
            .from(sandboxRuns)
            .orderBy(desc(sandboxRuns.startedAt))
            .limit(50)
            .all();
        }, "Failed to list sandbox runs");
        return rows.map(toDomain);
      }),
    listByWorld: (worldId) =>
      Effect.gen(function* () {
        const db = yield* requireSqliteDb();
        const now = new Date();
        const rows = yield* trySqlite<SandboxRow[]>(
          () =>
            db
              .select()
              .from(sandboxRuns)
              .where(and(eq(sandboxRuns.worldId, worldId), gt(sandboxRuns.expiresAt, now)))
              .orderBy(desc(sandboxRuns.startedAt))
              .limit(SANDBOX_SNAPSHOT_CAP)
              .all(),
          "Failed to list sandbox runs for a World",
        );
        return rows.map(toDomain);
      }),
  };
};

export const SandboxSqliteLive = Layer.succeed(SandboxService, makeSqliteSandbox());
