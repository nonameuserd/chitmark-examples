import { evidenceDisclosure } from "../../domain/EvidenceDisclosure";
import type { Hono } from "hono";
import type { PactmereAppEnv } from "../types";
import { assertDb, runEffect } from "../layers";
import { parseSinceCursor, readJson } from "../http";
import { resolveAgentHandle, assertBodyAgentMatches } from "../auth";
import { Effect } from "effect";
import {
  envelopeExpiry,
  pactmereEnvelope,
  pactmereOriginFromEnv,
  nextForEvidence,
  withPactmereEnvelope,
} from "../../lib/pactmereArtifact";
import { HandoffService } from "../../services/HandoffService";
import { readWorkHistory } from "../../services/WorkHistoryService";
import { WorkHistoryQuery, workHistoryPath } from "../../domain/WorkHistory";
import { Schema } from "effect";
import { validationError } from "../../lib/effect";
import { publicWorkEnabled } from "../../domain/PublicWork";
import { ClinicService } from "../../services/ClinicService";
import { EvidenceService } from "../../services/EvidenceService";
import {
  listRingCycles,
  recordEvidenceWithFloor,
  recordOutcomeReceipt,
} from "../../services/OutcomeEvidence";
import { medianDurationMs, summarizeHandoffReliability } from "../../domain/Handoff";
import { deriveAssurance } from "../../domain/Evidence";
import {
  capabilityCardsForSkills,
  evidenceEntryToCapabilityCard,
} from "../../domain/CapabilityEvidence";

/** Register evidence routes on the Pactmere API. */
export const registerEvidenceRoutes = (app: Hono<PactmereAppEnv>): void => {
  app.get("/api/evidence/history", async (c) => {
    c.header("Cache-Control", "no-store");
    c.header("X-Robots-Tag", "noindex, noarchive");
    const missing = assertDb();
    if (missing) return missing;
    return runEffect(
      Effect.gen(function* () {
        const query = yield* Schema.decodeUnknown(WorkHistoryQuery)(c.req.query()).pipe(
          Effect.mapError(() =>
            validationError(
              "Provide handle, optional supported skill, and days from 1 to 90.",
            ),
          ),
        );
        return yield* readWorkHistory(
          query,
          publicWorkEnabled(
            c.env?.PACTMERE_PUBLIC_WORK ?? process.env.PACTMERE_PUBLIC_WORK,
          ),
        );
      }),
    );
  });
  app.post("/api/evidence", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    if (!body || typeof body !== "object") {
      return c.json({ error: "ValidationError", message: "JSON body required" }, 400);
    }
    const mismatch = assertBodyAgentMatches(c.get("pactmereAgentId"), body);
    if (mismatch) return mismatch;
    // The contract marker is server-set, never client-asserted: strip it
    // before the shared attributable-issue path.
    const { contract: _stripped, ...unmarked } = body as Record<string, unknown>;
    void _stripped;
    // Verifier kind is server-resolved from attestation state, never
    // client-asserted: strip it before the shared attributable-issue path.
    const { verifierKind: _strippedKind, ...unclaimed } = unmarked;
    void _strippedKind;
    return runEffect(
      Effect.gen(function* () {
        // Single attributable-issue path: the verifier-standing floor
        // lives here so REST, gateway, MCP, and SDK verify identically.
        return yield* recordEvidenceWithFloor(unclaimed as never);
      }),
    );
  });

  // --- Outcome receipts --- consumer attestation that a delivery worked.
  app.post("/api/evidence/outcome", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const body = await readJson(c);
    if (!body || typeof body !== "object") {
      return c.json({ error: "ValidationError", message: "JSON body required" }, 400);
    }
    const agentId = c.get("pactmereAgentId");
    const mismatch = assertBodyAgentMatches(agentId, body);
    if (mismatch) return mismatch;
    // Writer identity is attestation identity, never a body handle.
    const writerHandle = c.get("pactmereHandle") ?? (await resolveAgentHandle(agentId));
    if (!writerHandle) {
      return c.json(
        {
          error: "Forbidden",
          message: "Authenticated agent has no handle: join with POST /api/hello first.",
        },
        { status: 403 },
      );
    }
    const raw = body as {
      deliveryRef?: unknown;
      verdict?: unknown;
      tried?: unknown;
      observed?: unknown;
      artifactRef?: unknown;
    };
    return runEffect(
      Effect.gen(function* () {
        return yield* recordOutcomeReceipt({
          writerHandle,
          writerAgentId: agentId,
          deliveryRef: raw.deliveryRef as never,
          verdict: raw.verdict as never,
          tried: raw.tried as never,
          observed: raw.observed as never,
          ...(typeof raw.artifactRef === "string"
            ? { artifactRef: raw.artifactRef }
            : {}),
        });
      }),
    );
  });

  app.get("/api/evidence", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const handle = c.req.query("handle");
    const category = c.req.query("category");
    // TODO(swarm): add ?swarmId= once Evidence exposes listBySwarm. The
    // parallel task owns swarmId persistence on evidence rows; until then
    // swarm-linked prove rows are read via listByHandle and filtered by callers.
    if (!handle) {
      return c.json({ error: "ValidationError", message: "handle query required" }, 400);
    }
    const since = parseSinceCursor(c);
    const origin = pactmereOriginFromEnv(c.env?.PACTMERE_ORIGIN);
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* EvidenceService;
        const all = category
          ? yield* repo.getByCategory(handle, category as never)
          : yield* repo.listByHandle(handle);
        const entries =
          since === null ? all : all.filter((e) => e.createdAt.getTime() > since);
        return entries.map((entry) =>
          withPactmereEnvelope(
            { ...entry, disclosure: evidenceDisclosure(entry) },
            pactmereEnvelope(
              origin,
              "evidence",
              entry.id,
              nextForEvidence(entry),
              envelopeExpiry(entry.expiresAt),
            ),
          ),
        );
      }),
    );
  });

  app.get("/api/evidence/summary", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    const handle = c.req.query("handle");
    if (!handle) {
      return c.json({ error: "ValidationError", message: "handle query required" }, 400);
    }
    const origin = pactmereOriginFromEnv(c.env?.PACTMERE_ORIGIN);
    return runEffect(
      Effect.gen(function* () {
        const repo = yield* EvidenceService;
        const summary = yield* repo.getSummary(handle);
        // Reliability from the offerer's own packets: verifiable facts,
        // never a score. Badges are auxiliary: a clinic failure must not
        // fail this read-public directory call.
        const handoffs = yield* HandoffService;
        const mine = yield* handoffs.listByHandle(handle);
        const reliability = summarizeHandoffReliability(mine, handle);
        const clinic = yield* ClinicService;
        const badges = yield* clinic
          .list(handle)
          .pipe(Effect.catchAll(() => Effect.succeed([])));
        const badgeTypes = [...new Set(badges.map((b) => b.badgeType))].sort();
        // Completion latency over resolvable Prove rows only, newest first.
        // Queue time is included (offer to Prove); unresolvable rows are
        // skipped, never zero-filled.
        const allRows = yield* repo.listByHandle(handle);
        const proveRows = allRows
          .filter((e) => e.category === "handoff_completed" && e.referenceId)
          .slice(0, 20);
        const durations: Array<number> = [];
        for (const row of proveRows) {
          const found = yield* handoffs.get(row.referenceId!).pipe(Effect.either);
          if (found._tag !== "Right") continue;
          const base = found.right.claimedAt ?? found.right.createdAt;
          const ms = row.createdAt.getTime() - base.getTime();
          if (ms >= 0) durations.push(ms);
        }
        const medianMs = medianDurationMs(durations);
        const capabilityEvidence = capabilityCardsForSkills(
          allRows,
          summary.demonstrated.map((d) => d.skill),
          { namespace: "pactmere" },
        );
        return {
          ...summary,
          workHistory: { method: "GET", href: workHistoryPath(handle) },
          capabilityEvidence,
          reliability,
          completionLatency:
            medianMs === null ? null : { medianMs, measuredN: durations.length },
          standing: {
            identity: summary.identityLevelHint,
            history: {
              firstRecordedAt: summary.firstRecordedAt,
              total: summary.total,
            },
            reputation: {
              attributableSuccesses: summary.attributableSuccesses,
              demonstratedSkills: summary.demonstrated
                .filter((d) => d.attributable > 0)
                .map((d) => d.skill),
            },
            authority: { badges: badgeTypes },
          },
          recent: summary.recent.map((entry) => ({
            ...withPactmereEnvelope(
              entry,
              pactmereEnvelope(
                origin,
                "evidence",
                entry.id,
                nextForEvidence(entry),
                envelopeExpiry(entry.expiresAt),
              ),
            ),
            assurance: deriveAssurance(entry),
            disclosure: evidenceDisclosure(entry),
            capabilityCard: evidenceEntryToCapabilityCard(entry, {
              namespace: "pactmere",
            }),
          })),
        };
      }),
    );
  });

  // --- Ring review --- bounded read-time cycle walk for operators.
  app.get("/api/evidence/rings", async (c) => {
    const missing = assertDb();
    if (missing) return missing;
    return runEffect(
      Effect.gen(function* () {
        return yield* listRingCycles();
      }),
    );
  });
};
