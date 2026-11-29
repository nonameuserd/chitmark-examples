import { evidenceDisclosure } from "../domain/EvidenceDisclosure";
import { Effect } from "effect";
import { EvidenceService } from "./EvidenceService";
import { HandoffService } from "./HandoffService";
import { projectPublicWork } from "./PublicWork";
import { publicWorkContentError } from "../domain/PublicWork";
import { evidenceSummaryOutcome, EVIDENCE_MAX_PER_HANDLE } from "../domain/Evidence";
import { contractEvidenceEvent } from "../domain/ContractEvidence";
import { receiptRefreshUrl } from "../domain/ReceiptPresentation";
import {
  WORK_HISTORY_PROFILE,
  WORK_HISTORY_LEASE_MS,
  WORK_HISTORY_EVENTS,
  selectWorkHistory,
  historyPublicText,
  workHistoryEvent,
  type WorkHistoryQuery,
  type WorkHistoryEvent,
} from "../domain/WorkHistory";

/** Read-time view over existing live stores. No score, stored aggregate or identity promotion. */
export const readWorkHistory = (query: WorkHistoryQuery, includePublicTasks = false) =>
  Effect.gen(function* () {
    const evidence = yield* EvidenceService,
      handoffs = yield* HandoffService;
    const entries = yield* evidence.listByHandle(query.handle);
    const now = Date.now();
    const selection = selectWorkHistory(entries, query, now);
    const refs = [
      ...new Set(
        selection.selected
          .filter(
            (e) =>
              e.referenceId &&
              (e.category === "handoff_completed" ||
                e.category === "handoff_delivered" ||
                e.category === "audit_passed" ||
                e.category.startsWith("reproduction_") ||
                e.category.startsWith("outcome_")),
          )
          .map((e) => e.referenceId!),
      ),
    ];
    // A store failure remains a failed read, not fabricated missing history.
    const packets =
      includePublicTasks && refs.length ? yield* handoffs.getByIds(refs) : [];
    const publicTasks = new Map(
      packets
        .filter((p) => p.publicWork?.authorized && !publicWorkContentError(p.publicWork))
        .flatMap((p) => {
          const item = projectPublicWork(p);
          return item && +item.expiresAt > Date.now()
            ? [[p.id, { packet: p, item }] as const]
            : [];
        }),
    );
    const asOf = Date.now();
    // Recheck expiry after I/O; rows crossing a deadline cannot enter a fresh response.
    const current = selectWorkHistory(selection.selected, query, asOf).selected;
    const byEvent = Object.fromEntries(
      WORK_HISTORY_EVENTS.map((event) => [event, 0]),
    ) as Record<WorkHistoryEvent, number>;
    const byOutcome = { success: 0, partial: 0, failure: 0 },
      byProvenance = { recorded: 0, attributable: 0 };
    let flaggedRecords = 0,
      unflaggedAttributableSuccessRecords = 0;
    let expiresAt = asOf + WORK_HISTORY_LEASE_MS;
    const rows = current.map((entry) => {
      const event = workHistoryEvent(entry),
        outcome = evidenceSummaryOutcome(entry);
      byEvent[event]++;
      byOutcome[outcome]++;
      byProvenance[entry.provenance]++;
      if (entry.collusionFlag) flaggedRecords++;
      if (
        !entry.collusionFlag &&
        outcome === "success" &&
        entry.provenance === "attributable"
      )
        unflaggedAttributableSuccessRecords++;
      expiresAt = Math.min(
        expiresAt,
        +entry.expiresAt,
        +entry.createdAt + (query.days ?? 30) * 86400000 + 1,
      );
      const source = entry.referenceId ? publicTasks.get(entry.referenceId) : undefined;
      const publicSource = source && +source.item.expiresAt > asOf ? source : undefined;
      if (publicSource) expiresAt = Math.min(expiresAt, +publicSource.item.expiresAt);
      const scope = historyPublicText(entry.scope, 500);
      return {
        evidenceId: entry.id,
        disclosure: evidenceDisclosure(entry),
        evidenceHash: historyPublicText(entry.evidenceHash, 256),
        category: entry.category,
        event,
        outcome,
        provenance: entry.provenance,
        assessment: entry.collusionFlag ?? null,
        serverContract: entry.contract === true,
        observedAt: +entry.createdAt,
        expiresAt: +entry.expiresAt,
        scope,
        scopeRedacted: scope === null,
        verifier: historyPublicText(entry.verifiedBy, 32),
        verifierKind: historyPublicText(entry.verifierKind, 32),
        independence: "not_rechecked" as const,
        source: publicSource
          ? {
              state: "public" as const,
              status: publicSource.item.status,
              task: `/api/handoff?view=public&id=${encodeURIComponent(publicSource.item.id)}`,
              receiptBundle:
                publicSource.packet.fenced && contractEvidenceEvent(entry)
                  ? receiptRefreshUrl("", publicSource.item.id, entry.id)
                  : null,
            }
          : {
              state: "unavailable_or_private" as const,
              status: null,
              task: null,
              receiptBundle: null,
            },
        evidenceCollection: `/api/evidence?handle=${encodeURIComponent(query.handle)}`,
      };
    });
    return {
      profile: WORK_HISTORY_PROFILE,
      handle: query.handle,
      skill: query.skill ?? null,
      asOf,
      expiresAt,
      window: { days: query.days ?? 30, since: asOf - (query.days ?? 30) * 86400000 },
      status: rows.length ? "observed_history" : "none_observed",
      coverage: {
        basis: "latest_live_evidence",
        rowsRead: selection.rowsRead,
        readLimit: EVIDENCE_MAX_PER_HANDLE,
        atReadLimit: selection.atReadLimit,
        lifetimeComplete: false,
        countingUnit: "evidence_record",
        expiredHistoryIncluded: false,
      },
      counts: {
        records: rows.length,
        byEvent,
        byOutcome,
        byProvenance,
        flaggedRecords,
        unflaggedAttributableSuccessRecords,
      },
      limitations: [
        "Counts describe evidence records, not unique completed tasks or a success rate.",
        "Missing or expired evidence is unknown, not failure.",
        "Recorded rejection does not establish applied rework; rework rounds are not inferred.",
        "Verifier standing and independence are not rechecked by this view.",
        "Current public task status is separate from the historical event and its credited subject.",
      ],
      rows,
    };
  });
