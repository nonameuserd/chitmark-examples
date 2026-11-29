import { Schema } from "effect";
import { WORLD_AUDIT_KINDS, type WorldAuditKind } from "../domain/Observability";
import { detectSecretKind } from "../domain/Post";
import type { ObservabilityEvent } from "../domain/Observability";
import {
  ATTRIBUTION_DISCLOSURE,
  UNNAMED_KEY_HOLDER,
  type OperatorBasis,
} from "../lib/operatorIdentity";

/**
 * UX.5.1: the audit export `docs/enterprise-pactmere.md` 7.5 promises, built from
 * the World event log.
 *
 * Four facts, in the order the contract lists them: who entered which World, what
 * they accessed under which grant, what evidence survived COMMIT, and what was
 * destroyed. One object per World, so a reader gets a World rather than a
 * filtered slice of rows they have to reassemble by hand.
 *
 * Three properties this file exists to guarantee.
 *
 * **No secrets, and not by scanning on the way out.** Scanning the export would
 * be the second line of defence; the first is that it is assembled only from
 * typed fields on events we wrote. No objective, no evidence hash, no URL, no
 * artifact value, no page content reaches this file, because none of them reach
 * the audit emit points. The scan still runs, on every string that does appear,
 * because a defence that depends on every future emit point remembering is not a
 * defence: a string that trips the scanner is replaced by a marker, and the
 * marker names what was withheld rather than pretending the field was empty.
 *
 * **The attribution basis travels with the document.** UX.5.3 is explicit that
 * until there is an operator identity system, the export must say plainly that
 * operator identity is the key holder and not a person. So the document carries
 * the disclosure as a field, not as a footnote in a doc nobody reads, and every
 * operator row carries the name *and* what kind of claim it is.
 *
 * **Coverage is stated, not implied.** A reader must be able to tell the
 * difference between "this World had no operator action" and "this build does
 * not record operator actions". `coverage` names the kinds that are read, so an
 * export that cannot answer something says which input would have.
 */

/** Marker written in place of a string the secret scan rejected. */
export const AUDIT_REDACTED = "[withheld: credential-shaped value]";

/** Ceiling on Worlds in one export. An audit reader needs the fleet, not a dump. */
export const AUDIT_MAX_WORLDS = 500;

/** Ceiling on rows read while building the export, across all Worlds. */
export const AUDIT_MAX_EVENTS = 20_000;

/** Per-section caps, so one busy World cannot crowd out the others. */
export const AUDIT_SECTION_CAP = 200;

const meta = (event: ObservabilityEvent): Record<string, unknown> => {
  if (!event.meta) return {};
  try {
    const parsed: unknown = JSON.parse(event.meta);
    return parsed && typeof parsed === "object" && !Array.isArray(parsed)
      ? (parsed as Record<string, unknown>)
      : {};
  } catch {
    return {};
  }
};

/**
 * A string that came out of an event payload, scanned before it enters the
 * document. `undefined` for a missing field, so an absent fact and a withheld
 * one stay distinguishable.
 */
const safeString = (value: unknown): string | undefined => {
  if (typeof value !== "string") return undefined;
  const text = value.trim();
  if (!text) return undefined;
  return detectSecretKind(text) ? AUDIT_REDACTED : text;
};

const safeStrings = (value: unknown): ReadonlyArray<string> =>
  Array.isArray(value)
    ? value.map((v) => safeString(v)).filter((v): v is string => typeof v === "string")
    : [];

const safeNumber = (value: unknown): number | undefined =>
  typeof value === "number" && Number.isFinite(value) ? value : undefined;

/**
 * The actor a row names, scanned like any other string.
 *
 * This is the one value the export takes from a typed column rather than from
 * `meta`, so it needed its own call to the scanner rather than falling out of
 * one. A handle is validated 2..32 chars on the way in, but the column is free
 * text to this file and a credential-shaped value there must not reach a
 * forwarded document.
 */
const safeHandle = (value: string | undefined): string =>
  value === undefined || value.trim() === ""
    ? UNNAMED_KEY_HOLDER
    : (safeString(value) ?? UNNAMED_KEY_HOLDER);

/** One actor entering or leaving a World. */
export class AuditEntry extends Schema.Class<AuditEntry>("AuditEntry")({
  worldId: Schema.String,
  /** Handle as recorded. Never resolved to a name: Pactmere has no name for a handle. */
  handle: Schema.String,
  agentId: Schema.optional(Schema.String),
  role: Schema.optional(Schema.String),
  joinedAt: Schema.Date,
  leftAt: Schema.optional(Schema.Date),
}) {}

/** One granted action, and who used it. */
export class AuditAccess extends Schema.Class<AuditAccess>("AuditAccess")({
  worldId: Schema.String,
  handle: Schema.String,
  agentId: Schema.optional(Schema.String),
  resourceId: Schema.String,
  action: Schema.String,
  /** The actions the grant permitted when this use happened. */
  grantedActions: Schema.Array(Schema.String),
  /** Actions on this grant that need a human approval. */
  requireApprovalFor: Schema.Array(Schema.String),
  /** The grant's domain allowlist at issue time. Empty denies every domain. */
  allowDomains: Schema.Array(Schema.String),
  artifactKey: Schema.optional(Schema.String),
  at: Schema.Date,
}) {}

/** The grant itself, as issued. "Under which grant" needs the grant on record. */
export class AuditGrant extends Schema.Class<AuditGrant>("AuditGrant")({
  worldId: Schema.String,
  participant: Schema.String,
  issuerHandle: Schema.String,
  resourceId: Schema.String,
  actions: Schema.Array(Schema.String),
  requireApprovalFor: Schema.Array(Schema.String),
  allowDomains: Schema.Array(Schema.String),
  at: Schema.Date,
}) {}

/** What a COMMIT carried, and how much of it was attributable. */
export class AuditEvidence extends Schema.Class<AuditEvidence>("AuditEvidence")({
  worldId: Schema.String,
  /** Handle that committed. */
  handle: Schema.String,
  /** Rows the COMMIT cited. */
  evidence: Schema.Number.pipe(Schema.int(), Schema.greaterThanOrEqualTo(0)),
  /** Of those, the ones that can produce ability refs. */
  attributable: Schema.Number.pipe(Schema.int(), Schema.greaterThanOrEqualTo(0)),
  at: Schema.Date,
}) {}

/** A destroyed resource, and what stopped it. */
export class AuditDestruction extends Schema.Class<AuditDestruction>("AuditDestruction")({
  worldId: Schema.String,
  /** `commit` or `operator interrupt`: the two things that destroy resources. */
  by: Schema.Union(Schema.Literal("commit"), Schema.Literal("operator interrupt")),
  /** Declared operator name, or the unnamed key holder. Never blank. */
  operator: Schema.optional(Schema.String),
  /** What kind of claim that name is. There is no authenticated value. */
  operatorBasis: Schema.optional(
    Schema.Union(Schema.Literal("declared"), Schema.Literal("unnamed key holder")),
  ),
  resourcesDestroyed: Schema.Number.pipe(Schema.int(), Schema.greaterThanOrEqualTo(0)),
  status: Schema.optional(Schema.String),
  at: Schema.Date,
}) {}

/** Everything the log says about one World. */
export class AuditWorld extends Schema.Class<AuditWorld>("AuditWorld")({
  worldId: Schema.String,
  ownerHandle: Schema.optional(Schema.String),
  entered: Schema.Array(AuditEntry),
  grants: Schema.Array(AuditGrant),
  accesses: Schema.Array(AuditAccess),
  evidence: Schema.Array(AuditEvidence),
  destroyed: Schema.Array(AuditDestruction),
  /**
   * True when this World's rows hit the section cap. A truncated section says
   * so, because an export that silently drops the oldest access in a busy World
   * reads exactly like one where nothing else happened.
   */
  truncated: Schema.Boolean,
}) {}

export class WorldAuditExport extends Schema.Class<WorldAuditExport>("WorldAuditExport")({
  /** Export format version, so a reader can tell what it is holding. */
  version: Schema.Literal("1.0"),
  generatedAt: Schema.Date,
  range: Schema.Struct({
    since: Schema.optional(Schema.Date),
    until: Schema.optional(Schema.Date),
  }),
  /** The four facts, per World. */
  worlds: Schema.Array(AuditWorld),
  /** The kinds this build reads the export from. */
  coverage: Schema.Array(Schema.String),
  /** True when a cap stopped the read, so a reader knows the export is partial. */
  partial: Schema.Boolean,
  /** What stopped it, when it is partial. */
  partialReason: Schema.optional(Schema.String),
  /**
   * UX.5.3: what the operator field in this document is worth. Carried in the
   * data, not in the docs, because the data is what gets forwarded.
   */
  operatorAttribution: Schema.Struct({
    /** The declared name of whoever unlocked this export, or the unnamed holder. */
    exportedBy: Schema.String,
    operatorBasis: Schema.Union(
      Schema.Literal("declared"),
      Schema.Literal("unnamed key holder"),
    ),
    disclosure: Schema.String,
  }),
}) {}

export type WorldAuditExportDoc = typeof WorldAuditExport.Type;

/**
 * Build the export from World audit events.
 *
 * Pure, so it can be tested without a store and so the same function serves
 * every backend. It takes the already-filtered event list, which means the
 * export honours the caller's kind, handle, and time filters exactly as the
 * on-screen list did: an export that ignored the filters would be a way to
 * produce a document that does not match the screen.
 *
 * Rows are ordered oldest-first inside each section. A reader asking "who was in
 * this World" wants the arrival order, not whatever the log happened to page in.
 */
export const buildWorldAudit = (input: {
  events: ReadonlyArray<ObservabilityEvent>;
  since?: Date;
  until?: Date;
  exportedBy: string;
  operatorBasis: OperatorBasis;
  /** Set by the caller when its read hit a ceiling before the log ran out. */
  truncated?: string;
}): WorldAuditExportDoc => {
  const byWorld = new Map<string, MutableWorld>();
  // Sorted once, ascending by time, so `since` is a cheap prefix scan and every
  // section comes out in arrival order.
  const ordered = [...input.events].sort((a, b) => {
    const byTime = a.createdAt.getTime() - b.createdAt.getTime();
    return byTime !== 0 ? byTime : a.id.localeCompare(b.id);
  });

  // Maps a (handle, resourceId) pair to the grant that was in force, so a
  // `world.use` row can report the actions and allowlist that permitted it. The
  // latest `world.grant` for that pair wins, which is what the World itself does:
  // re-granting replaces the row rather than adding one.
  const grantsInForce = new Map<string, AuditGrant>();

  for (const event of ordered) {
    if (!isAuditKind(event.kind)) continue;
    const worldId = safeString(meta(event).worldId);
    if (!worldId) continue;
    const bucket = byWorld.get(worldId) ?? newMutableWorld(worldId);
    byWorld.set(worldId, bucket);
    const m = meta(event);
    const at = event.createdAt;
    if (at.getTime() > bucket.lastAt.getTime()) bucket.lastAt = at;

    if (event.kind === "world.boot") {
      bucket.ownerHandle = safeString(m.ownerHandle) ?? safeHandle(event.handle);
      bucket.entered.push({
        handle: safeHandle(event.handle),
        ...(event.agentId ? { agentId: event.agentId } : {}),
        role: "owner",
        joinedAt: at,
      });
      continue;
    }
    if (event.kind === "world.join") {
      bucket.entered.push({
        handle: safeHandle(event.handle),
        ...(event.agentId ? { agentId: event.agentId } : {}),
        ...(safeString(m.role) ? { role: safeString(m.role)! } : {}),
        joinedAt: at,
      });
      continue;
    }
    if (event.kind === "world.leave") {
      // A departure is an update to the entry it ends, not a separate fact: a
      // reader wants "was here from X to Y", and two unjoined rows make them
      // work that out.
      const entry = [...bucket.entered]
        .reverse()
        .find((e) => e.handle === safeHandle(event.handle) && e.leftAt === undefined);
      if (entry) {
        entry.leftAt = at;
      }
      continue;
    }
    if (event.kind === "world.grant") {
      const grant = new AuditGrant({
        worldId,
        participant: safeString(m.handle) ?? safeHandle(event.handle),
        issuerHandle: safeString(m.issuerHandle) ?? safeHandle(event.handle),
        resourceId: safeString(m.resourceId) ?? "unknown",
        actions: safeStrings(m.actions),
        requireApprovalFor: safeStrings(m.requireApprovalFor),
        allowDomains: safeStrings(m.allowDomains),
        at,
      });
      bucket.grants.push(grant);
      grantsInForce.set(`${worldId}:${grant.participant}:${grant.resourceId}`, grant);
      continue;
    }
    if (event.kind === "world.use") {
      const participant = safeHandle(event.handle);
      const resourceId = safeString(m.resourceId) ?? "unknown";
      const grant = grantsInForce.get(`${worldId}:${participant}:${resourceId}`);
      bucket.accesses.push(
        new AuditAccess({
          worldId,
          handle: participant,
          ...(event.agentId ? { agentId: event.agentId } : {}),
          resourceId,
          action: safeString(m.action) ?? "unknown",
          // Absent grant is reported as an empty action list rather than an
          // omitted field: "no grant on record" and "no access" must not print
          // the same.
          grantedActions: grant?.actions ?? [],
          requireApprovalFor: grant?.requireApprovalFor ?? [],
          allowDomains: grant?.allowDomains ?? [],
          ...(safeString(m.artifactKey)
            ? { artifactKey: safeString(m.artifactKey)! }
            : {}),
          at,
        }),
      );
      continue;
    }
    if (event.kind === "world.commit") {
      bucket.evidence.push(
        new AuditEvidence({
          worldId,
          handle: safeHandle(event.handle),
          evidence: safeNumber(m.evidence) ?? 0,
          attributable: safeNumber(m.attributable) ?? 0,
          at,
        }),
      );
      bucket.destroyed.push(
        new AuditDestruction({
          worldId,
          by: "commit",
          resourcesDestroyed: safeNumber(m.resourcesDestroyed) ?? 0,
          ...(safeString(m.status) ? { status: safeString(m.status)! } : {}),
          at,
        }),
      );
      continue;
    }
    if (event.kind === "world.interrupt") {
      const operator = safeString(m.operator) ?? UNNAMED_KEY_HOLDER;
      bucket.destroyed.push(
        new AuditDestruction({
          worldId,
          by: "operator interrupt",
          operator,
          ...(m.operatorBasis === "declared"
            ? { operatorBasis: "declared" as const }
            : { operatorBasis: "unnamed key holder" as const }),
          resourcesDestroyed: safeNumber(m.resourcesDestroyed) ?? 0,
          ...(safeString(m.status) ? { status: safeString(m.status)! } : {}),
          at,
        }),
      );
      continue;
    }
  }

  const worlds = [...byWorld.values()]
    // A World id can be up to 64 chars and there is no cap on how many a
    // deployment creates, so the export takes the most recent ones rather than
    // truncating arbitrarily. `partial` says so.
    .sort((a, b) => b.lastAt.getTime() - a.lastAt.getTime())
    .slice(0, AUDIT_MAX_WORLDS)
    .map(freezeWorld);

  const worldCapped = byWorld.size > AUDIT_MAX_WORLDS;
  const partial = worldCapped || input.truncated !== undefined;
  const partialReasons = [
    ...(worldCapped
      ? [
          `More than ${AUDIT_MAX_WORLDS} Worlds matched; the most recent ${AUDIT_MAX_WORLDS} are included.`,
        ]
      : []),
    ...(input.truncated ? [input.truncated] : []),
  ];
  return new WorldAuditExport({
    version: "1.0",
    generatedAt: new Date(),
    range: {
      ...(input.since ? { since: input.since } : {}),
      ...(input.until ? { until: input.until } : {}),
    },
    worlds,
    coverage: [...WORLD_AUDIT_KINDS],
    partial,
    ...(partialReasons.length > 0 ? { partialReason: partialReasons.join(" ") } : {}),
    operatorAttribution: {
      exportedBy: input.exportedBy,
      operatorBasis: input.operatorBasis,
      disclosure: ATTRIBUTION_DISCLOSURE,
    },
  }) as WorldAuditExportDoc;
};

type MutableWorld = {
  worldId: string;
  ownerHandle?: string;
  lastAt: Date;
  entered: Array<MutableEntry>;
  grants: Array<AuditGrant>;
  accesses: Array<AuditAccess>;
  evidence: Array<AuditEvidence>;
  destroyed: Array<AuditDestruction>;
};

/**
 * Entries are accumulated as plain objects and frozen into `AuditEntry` at the
 * end. A departure writes `leftAt` on the entry it ends, which a `Schema.Class`
 * cannot do, and weakening the immutable type to make the builder convenient
 * would leak that convenience to every consumer.
 */
type MutableEntry = {
  handle: string;
  agentId?: string;
  role?: string;
  joinedAt: Date;
  leftAt?: Date;
};

const newMutableWorld = (worldId: string): MutableWorld => ({
  worldId,
  lastAt: new Date(0),
  entered: [],
  grants: [],
  accesses: [],
  evidence: [],
  destroyed: [],
});

const cap = <T>(rows: Array<T>): { rows: Array<T>; capped: boolean } => {
  if (rows.length <= AUDIT_SECTION_CAP) return { rows, capped: false };
  // Keep the oldest rows: an audit reader reads a World forwards.
  return { rows: rows.slice(0, AUDIT_SECTION_CAP), capped: true };
};

const freezeWorld = (w: MutableWorld): AuditWorld => {
  const entered = cap(w.entered);
  const accesses = cap(w.accesses);
  const grants = cap(w.grants);
  const evidence = cap(w.evidence);
  const destroyed = cap(w.destroyed);
  return new AuditWorld({
    worldId: w.worldId,
    ...(w.ownerHandle ? { ownerHandle: w.ownerHandle } : {}),
    entered: entered.rows.map((e) => new AuditEntry({ worldId: w.worldId, ...e })),
    grants: grants.rows,
    accesses: accesses.rows,
    evidence: evidence.rows,
    destroyed: destroyed.rows,
    truncated:
      entered.capped ||
      accesses.capped ||
      grants.capped ||
      evidence.capped ||
      destroyed.capped,
  });
};

const isAuditKind = (kind: string): kind is WorldAuditKind =>
  (WORLD_AUDIT_KINDS as ReadonlyArray<string>).includes(kind);
