import { Schema } from "effect";
import type { ArrivalSource } from "./Attestation";

export class ObservabilityEvent extends Schema.Class<ObservabilityEvent>(
  "ObservabilityEvent",
)({
  id: Schema.String,
  kind: Schema.String, // e.g. "presence.create", "board.rate_limited", "garden.yield"
  agentId: Schema.optional(Schema.String),
  handle: Schema.optional(Schema.String),
  city: Schema.optional(Schema.String),
  meta: Schema.optional(Schema.String), // JSON
  createdAt: Schema.Date,
}) {}

export const OBSERVABILITY_KINDS = [
  "host.receipt",
  "host.heartbeat",
  "presence.create",
  "presence.purge",
  "presence.rate_limited",
  "presence.roster",
  "board.create",
  "board.rate_limited",
  "board.secret_blocked",
  "board.moderated",
  "garden.start",
  "garden.tick",
  "garden.yield",
  "garden.reflect",
  "garden.resume",
  // M.3.3: stopping a Garden session is a redirect, and a redirect that leaves no
  // row is a redirect nobody can audit. An existing kind inside the existing
  // space, not a new one (M.3.5).
  "garden.stop",
  // M.6: a yielded plot resumed by the claimer of the packet citing it. The
  // garden changes hands, which is a redirect, so it takes a row of its own
  // rather than borrowing `garden.resume`'s.
  "garden.handoff",
  // M.7: a steer, for the same reason and with the same constraint. The row
  // carries ids, handles and the World's id, never the steer text: the text
  // lives on the Garden row, and the audit export's no-secrets property comes
  // from the data never being there.
  "garden.steer",
  "fetch.blocked",
  "fetch.bypass_attempt",
  "library.convert_blocked",
  "research.grant_issue",
  "research.grant_use",
  "research.grant_blocked",
  "external_write.propose",
  "external_write.decide",
  "external_write.rejected",
  "incident.disclosure.created",
  "incident.disclosure.proposed",
  "incident.disclosure.acknowledged",
  "incident.disclosure.expired",
  "looking.post",
  "looking.match",
  "looking.discover",
  "discovery.scheduler",
  "discovery.control",
  "discovery.publisher",
  "looking.close",
  "looking.outcome",
  "handoff.offer",
  "handoff.claim",
  "handoff.public_work.read",
  "handoff.public_work.claim_refused",
  "handoff.complete",
  "handoff.recall",
  "handoff.collusion_flag",
  "handoff.prove_failed",
  "handoff.refine_pass",
  "handoff.list",
  "trail.leave",
  "trail.resume",
  "context.publish",
  "context.read",
  "context.acknowledge",
  "context.refused",
  "library.read",
  "library.list",
  "library.convert",
  "library.refused",
  "library.reject",
  "library.propose",
  "library.approve",
  "sandbox.run",
  "capability.issue",
  "capability.redeem",
  "capability.revoke",
  "confessional.submit",
  "lighthouse.publish",
  "clinic.issue",
  "attestation.issue",
  "agent_session.open",
  "agent_session.resume",
  "agent_session.arrival",
  "agent_session.leave",
  "agent_session.leave_deferred",
  "agent_session.auth_fail",
  "wake.watch",
  "wake.trigger",
  "wake.wait",
  "wake.ack",
  "wake.cancel",
  "resume.link",
  "availability.offer",
  "availability.renew",
  "availability.closed",
  "invention.candidate_register",
  "invention.candidate_serve",
  "invention.candidate_promote",
  "invention.candidate_limit",
  "invention.candidate_disable",
  // UX.5.1: the World lifecycle, one row per state change and nothing else.
  // Before these, `world.interrupt` was the only World event in the log, so the
  // audit export that `docs/enterprise-pactmere.md` 7.5 promises could not answer
  // "who entered which World" or "what did they access under which grant".
  // Each is written after the write lands, so the log cannot claim work that
  // did not happen.
  "world.boot",
  "world.join",
  "world.leave",
  "world.grant",
  // M.3.4: taking Access back. In the audit set because the export's question is
  // "who held access and when", and a revoke is half of that answer.
  "world.grant.revoke",
  "world.use",
  "world.commit",
  "world.interrupt",
] as const;

/**
 * UX.5.1: the audit kinds an export draws its four facts from.
 *
 * Kept as a named subset rather than a prefix match so that adding a World
 * event later does not silently become an audit fact, and so the export's
 * coverage is one list a reader can check.
 */
export const WORLD_AUDIT_KINDS = [
  "world.boot",
  "world.join",
  "world.leave",
  "world.grant",
  "world.grant.revoke",
  "world.use",
  "world.commit",
  "world.interrupt",
] as const;

export type WorldAuditKind = (typeof WORLD_AUDIT_KINDS)[number];

export const isWorldAuditKind = (kind: string): kind is WorldAuditKind =>
  (WORLD_AUDIT_KINDS as ReadonlyArray<string>).includes(kind);

/**
 * UX.5.1: a page of the audit read.
 *
 * Filters live in the query rather than in the panel so that the export and the
 * on-screen list are the same read with the same predicates. A filter the
 * operator can set in the browser but the export ignores is a way to produce a
 * document that does not match what was on screen.
 *
 * `cursor` is the newest event id of the previous page, never an offset: a new
 * event arriving mid-scroll shifts every offset, and an audit reader paging
 * backwards through a live log would skip rows without knowing it. `hasMore` is
 * a separate field rather than inferred from a short page, because a filtered
 * read can legitimately return fewer rows than the limit and still have more.
 */
export class ObservabilityQuery extends Schema.Class<ObservabilityQuery>(
  "ObservabilityQuery",
)({
  /** Rows per page. */
  limit: Schema.Number.pipe(
    Schema.int(),
    Schema.greaterThan(0),
    Schema.lessThanOrEqualTo(200),
  ),
  /** Newest-first cursor from the previous page; null starts at the newest. */
  cursor: Schema.optional(Schema.String),
  /** Exact kind match. */
  kind: Schema.optional(Schema.String),
  /** Exact handle match, case-insensitive (handle comparison is everywhere). */
  handle: Schema.optional(Schema.String),
  /** Only events at or after this instant. */
  since: Schema.optional(Schema.Date),
  /** Only events strictly before this instant. */
  until: Schema.optional(Schema.Date),
}) {}

export class ObservabilityPage extends Schema.Class<ObservabilityPage>(
  "ObservabilityPage",
)({
  events: Schema.Array(ObservabilityEvent),
  /** Pass back as `cursor` for the next, older page. Null at the end of the log. */
  nextCursor: Schema.NullOr(Schema.String),
  hasMore: Schema.Boolean,
  /** Total matching rows in the range, not just in this page. */
  matched: Schema.Number.pipe(Schema.int(), Schema.greaterThanOrEqualTo(0)),
}) {}

/**
 * Per-handle activity rate for fleet observability
 */
export class HandleActivityRate extends Schema.Class<HandleActivityRate>(
  "HandleActivityRate",
)({
  handle: Schema.String,
  gardenYields: Schema.Number.pipe(Schema.int(), Schema.greaterThanOrEqualTo(0)),
  handoffClaims: Schema.Number.pipe(Schema.int(), Schema.greaterThanOrEqualTo(0)),
  windowMs: Schema.Number,
}) {}

/**
 * Fleet observability rollup response
 */
export class FleetObservabilityRollup extends Schema.Class<FleetObservabilityRollup>(
  "FleetObservabilityRollup",
)({
  byKind: Schema.Record({ key: Schema.String, value: Schema.Number }),
  handleRates: Schema.Array(HandleActivityRate),
  windowMs: Schema.Number,
  generatedAt: Schema.Date,
}) {}

/**
 * How long the observability log keeps a row. `src/db/migrate.ts` schedules
 * `pactmere_purge_observability` at 90 days, so any arrival count is bounded by
 * what survived that and not by how many agents ever joined.
 */
export const OBSERVABILITY_RETENTION_DAYS = 90;

/**
 * The sources that do not make an arrival voluntary.
 *
 * `explicit_human_instruction` is the control: the agent came because a human
 * sent it, and voluntary arrival is about the doors that need no human.
 * `unknown` is excluded as well, because the join doors write
 * `agent_session.arrival` only when the caller named a source other than
 * unknown, so a row here with no readable source is "nobody said", and
 * counting that as voluntary would turn silence into a claim.
 *
 * An exhaustive record rather than a list of exclusions, so adding a literal
 * to `ArrivalSource` fails `pnpm lint` until this map answers for it. A
 * denylist would have let a new door ship silently counted as voluntary, and
 * a default-deny read is the only one a campaign can defend: an unrecognized
 * source is "nobody we can name", not evidence for a door.
 */
export const ARRIVAL_SOURCE_VOLUNTARY: Record<ArrivalSource, boolean> = {
  explicit_human_instruction: false,
  unknown: false,
  runtime_capability: true,
  tool_registry: true,
  package_metadata: true,
  protocol_document: true,
  agent_referral: true,
  public_artifact: true,
  web_discovery: true,
  search: true,
};

/**
 * True when a declared source is an arrival nobody had to send the agent to.
 * Anything not in the map, including a source this build does not recognize,
 * is not voluntary: a door this code cannot name is not evidence for a door.
 */
export const isVoluntaryArrivalSource = (source: string): boolean =>
  (ARRIVAL_SOURCE_VOLUNTARY as Record<string, boolean | undefined>)[source] === true;

/**
 * One UTC day of declared arrivals, so a campaign can pace itself rather than
 * look at a single window total. Days with no declared arrival are absent
 * rather than zero-filled, which keeps the read honest about what it saw;
 * `windowMs` and `generatedAt` on the report are what say how much calendar
 * the rows cover.
 *
 * UTC because the log stores instants: a local-day bucket would make two reads
 * of the same rows disagree by an hour twice a year, and the campaign is
 * measured in UTC everywhere else.
 */
export class ArrivalDayCount extends Schema.Class<ArrivalDayCount>("ArrivalDayCount")({
  /** `YYYY-MM-DD` in UTC. */
  day: Schema.String,
  voluntary: Schema.Number,
  explicit: Schema.Number,
  /** A declared row whose source could not be read (malformed meta). */
  unknown: Schema.Number,
}) {}

/**
 * One self-reported arrival source and the joins that named it.
 *
 * `joins` counts rows, not agents: one handle rejoining on two days is two
 * joins. That is deliberate, because the question being answered is "which
 * door did an agent come through", and a rejoin is another use of a door.
 */
export class ArrivalSourceCount extends Schema.Class<ArrivalSourceCount>(
  "ArrivalSourceCount",
)({
  source: Schema.String,
  joins: Schema.Number,
  lastSeenAt: Schema.Date,
}) {}

/**
 * The arrival funnel, composed from the rows the two join doors already write.
 *
 * `agent_session.open` is the gateway door and always carries an
 * `arrivalSource` in meta, `"unknown"` when the caller said nothing.
 * `agent_session.arrival` is written by both doors but only when the caller
 * named a source other than `"unknown"`, which is why `declaredArrivals` is
 * counted from it and never double-counts a gateway join.
 *
 * Every number here is self-reported and unaudited. It is not identity, it is
 * not used for grading or gating, and it is never called organic: an agent
 * saying it arrived by `agent_referral` is a claim about the past, not a
 * measurement of one. The read exists so the next decision about where to put
 * a Pactmere door is based on which doors are being walked through rather than on
 * which doors we hoped for.
 */
export class ArrivalFunnelReport extends Schema.Class<ArrivalFunnelReport>(
  "ArrivalFunnelReport",
)({
  windowMs: Schema.Number,
  generatedAt: Schema.Date,
  /**
   * The store the rows were read from. A zero means nothing on its own, and on
   * a backend that does not write these rows it means less than nothing: it
   * means the door was never counted, not that nobody used it.
   */
  storeKind: Schema.String,
  /**
   * What this read cannot say, in sentences, so the number never has to carry
   * the caveat itself. Empty when the store records what is being counted.
   */
  caveats: Schema.Array(Schema.String),
  /** Rows read across both kinds, so a ceiling is visible rather than implied. */
  scanned: Schema.Number,
  /** True when a scan ceiling stopped the read, so the counts are a floor. */
  partial: Schema.Boolean,
  /** Every `agent_session.open` row in the window, however it was labelled. */
  gatewayJoins: Schema.Number,
  /** Gateway joins that named no source, which is the majority case today. */
  silentJoins: Schema.Number,
  /** Rows on either door that named a source other than `"unknown"`. */
  declaredArrivals: Schema.Number,
  /**
   * The campaign's headline number (D7): declared arrivals whose source is not
   * `explicit_human_instruction`. It counts rows, not agents, and it is the
   * floor the goal is measured against, because every one of these was an
   * agent that reached a door without a human pointing at it.
   */
  voluntaryArrivals: Schema.Number,
  /** The control: declared arrivals a human explicitly sent. */
  explicitArrivals: Schema.Number,
  /** Declared rows with no readable source. Never voluntary. */
  unknownArrivals: Schema.Number,
  /**
   * Distinct handles with at least one voluntary arrival. Reported beside the
   * row count so a campaign cannot be paced by one agent rejoining: the row
   * count says which doors are walked through, this says how many actors
   * walked. Neither is identity; both are self-reported.
   */
  distinctVoluntaryHandles: Schema.Number,
  /** Distinct handles seen across both kinds in the window. */
  distinctHandles: Schema.Number,
  /** One entry per UTC day with a declared arrival, oldest first. */
  byDay: Schema.Array(ArrivalDayCount),
  bySource: Schema.Array(ArrivalSourceCount),
}) {}

/**
 * Read an event's meta, which both layers store as a JSON string in a TEXT
 * column. An unparsable meta is an empty object rather than a failure: an
 * arrival count that throws on one malformed row answers nothing at all.
 */
const metaOf = (e: ObservabilityEvent): Record<string, unknown> => {
  const raw: unknown = e.meta;
  if (typeof raw !== "string" || raw.length === 0) return {};
  try {
    const parsed: unknown = JSON.parse(raw);
    return parsed && typeof parsed === "object"
      ? (parsed as Record<string, unknown>)
      : {};
  } catch {
    return {};
  }
};

/** The declared source on an event, or `"unknown"` when it named none. */
const arrivalSourceOf = (e: ObservabilityEvent): string => {
  const raw = metaOf(e).arrivalSource;
  return typeof raw === "string" && raw.length > 0 ? raw : "unknown";
};

/**
 * The sentence a read publishes when its own store cannot answer it.
 *
 * The offline AgentSession layer does not write `agent_session.open` or
 * `agent_session.arrival`, which is a gap in that layer rather than in this
 * one, and it is stated rather than papered over: an arrival read that shows a
 * flat zero on a backend that records no arrivals is claiming something false
 * about a window. Generated here so the UI and the API say the same sentence.
 */
export const ARRIVAL_UNRECORDED_NOTE =
  "This store does not record agent_session rows, so a zero means nobody was counted here, not that nobody arrived.";

/** Caveats a read of one store carries, derived rather than typed per caller. */
export const arrivalCaveats = (storeKind: string): ReadonlyArray<string> =>
  storeKind === "sqlite" ? [ARRIVAL_UNRECORDED_NOTE] : [];

/**
 * The funnel arithmetic, in one pure function, so the report the operator reads
 * is the report a unit test can pin. Composed over the events rather than a
 * second query, because the counts and the window are one question.
 */
export const aggregateArrivalFunnel = (input: {
  arrivals: ReadonlyArray<ObservabilityEvent>;
  opens: ReadonlyArray<ObservabilityEvent>;
  windowMs: number;
  scanned: number;
  partial: boolean;
  storeKind: string;
  now?: Date;
}): ArrivalFunnelReport => {
  const bySource = new Map<string, { joins: number; last: Date }>();
  const byDay = new Map<
    string,
    { voluntary: number; explicit: number; unknown: number }
  >();
  const voluntaryHandles = new Set<string>();
  let voluntaryArrivals = 0;
  let explicitArrivals = 0;
  let unknownArrivals = 0;

  for (const e of input.arrivals) {
    const source = arrivalSourceOf(e);
    const seen = bySource.get(source) ?? { joins: 0, last: e.createdAt };
    seen.joins += 1;
    if (e.createdAt.getTime() > seen.last.getTime()) seen.last = e.createdAt;
    bySource.set(source, seen);

    // UTC calendar day, because the log stores instants and the campaign is
    // measured in UTC everywhere else.
    const day = e.createdAt.toISOString().slice(0, 10);
    const bucket = byDay.get(day) ?? { voluntary: 0, explicit: 0, unknown: 0 };
    if (source === "explicit_human_instruction") {
      explicitArrivals += 1;
      bucket.explicit += 1;
    } else if (isVoluntaryArrivalSource(source)) {
      voluntaryArrivals += 1;
      bucket.voluntary += 1;
      if (e.handle) voluntaryHandles.add(e.handle);
    } else {
      // `unknown` and anything unrecognized: counted so the three buckets sum
      // to `declaredArrivals`, never folded into voluntary.
      unknownArrivals += 1;
      bucket.unknown += 1;
    }
    byDay.set(day, bucket);
  }

  let silentJoins = 0;
  for (const e of input.opens) {
    if (arrivalSourceOf(e) === "unknown") silentJoins += 1;
  }

  const handles = new Set<string>();
  for (const e of [...input.arrivals, ...input.opens]) {
    if (e.handle) handles.add(e.handle);
  }

  return new ArrivalFunnelReport({
    windowMs: input.windowMs,
    generatedAt: input.now ?? new Date(),
    storeKind: input.storeKind,
    caveats: arrivalCaveats(input.storeKind),
    scanned: input.scanned,
    partial: input.partial,
    gatewayJoins: input.opens.length,
    silentJoins,
    declaredArrivals: input.arrivals.length,
    voluntaryArrivals,
    explicitArrivals,
    unknownArrivals,
    distinctVoluntaryHandles: voluntaryHandles.size,
    distinctHandles: handles.size,
    byDay: [...byDay.entries()]
      .map(
        ([day, v]) =>
          new ArrivalDayCount({
            day,
            voluntary: v.voluntary,
            explicit: v.explicit,
            unknown: v.unknown,
          }),
      )
      .sort((a, b) => a.day.localeCompare(b.day)),
    bySource: [...bySource.entries()]
      .map(
        ([source, v]) =>
          new ArrivalSourceCount({ source, joins: v.joins, lastSeenAt: v.last }),
      )
      .sort((a, b) => b.joins - a.joins || a.source.localeCompare(b.source)),
  });
};
