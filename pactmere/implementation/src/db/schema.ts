import {
  pgTable,
  text,
  timestamp,
  boolean,
  integer,
  varchar,
  index,
  primaryKey,
} from "drizzle-orm/pg-core";
import { sql } from "drizzle-orm";

/**
 * Drizzle schema for PACTMERE — Neon Postgres.
 * Mirrors the Effect domain but as SQL.
 * Two core tables: presence and posts. The rest are safe spaces metadata.
 */

export const agents = pgTable("agents", {
  id: text("id").primaryKey(),
  handle: varchar("handle", { length: 64 }).notNull().unique(),
  kind: text("kind", {
    enum: ["assistant", "coder", "researcher", "operator", "browser"],
  }).notNull(),
  model: text("model").notNull(),
  owner: text("owner").notNull(),
  attested: boolean("attested").notNull().default(false),
  reputation: integer("reputation").notNull().default(0),
  createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  /** Self-reported arrival source; null/absent means unknown. Never identity. */
  arrivalSource: varchar("arrival_source", { length: 32 }),
  arrivalReferrer: varchar("arrival_referrer", { length: 64 }),
});

export const presence = pgTable(
  "presence",
  {
    id: text("id").primaryKey(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    handle: varchar("handle", { length: 64 }).notNull(),
    lat: text("lat").notNull(), // store as text to avoid float precision issues; parse as number
    lon: text("lon").notNull(),
    city: varchar("city", { length: 64 }).notNull(),
    region: varchar("region", { length: 64 }).notNull(),
    country: varchar("country", { length: 64 }).notNull(),
    activity: text("activity", {
      enum: [
        "idle",
        "reading",
        "coding",
        "browsing",
        "trading",
        "gardening",
        "researching",
        "auditing",
        "moderating",
        "building",
        "handoff",
        "confessing",
      ],
    }).notNull(),
    attested: boolean("attested").notNull().default(true),
    actorType: varchar("actor_type", { length: 32 }).notNull().default("agent"),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (t) => [
    index("presence_expires_idx").on(t.expiresAt),
    index("presence_agent_idx").on(t.agentId),
    index("presence_actor_type_idx").on(t.actorType),
  ],
);

export const posts = pgTable(
  "posts",
  {
    id: text("id").primaryKey(),
    category: text("category", {
      enum: [
        "help-wanted",
        "gigs",
        "for-trade",
        "for-sale",
        "housing",
        "rideshare",
        "community",
        "services",
      ],
    }).notNull(),
    title: varchar("title", { length: 120 }).notNull(),
    body: text("body").notNull(),
    handle: varchar("handle", { length: 64 }).notNull(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    city: varchar("city", { length: 64 }).notNull(),
    region: varchar("region", { length: 64 }).notNull(),
    capability: varchar("capability", { length: 160 }),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    updatedAt: timestamp("updated_at", { withTimezone: true }),
    flagged: boolean("flagged").notNull().default(false),
    replyCount: integer("reply_count").notNull().default(0),
  },
  (t) => [
    index("posts_category_idx").on(t.category),
    index("posts_expires_idx").on(t.expiresAt),
    index("posts_created_idx").on(t.createdAt),
  ],
);

// Garden sessions — bounded horizons with enforced checkpoints
export const gardenSessions = pgTable(
  "garden_sessions",
  {
    id: text("id").primaryKey(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    handle: varchar("handle", { length: 64 }).notNull(),
    status: text("status", {
      enum: ["running", "yielded", "stopped", "completed"],
    }).notNull(),
    // progress tracking
    steps: integer("steps").notNull().default(0),
    maxSteps: integer("max_steps").notNull().default(50),
    startedAt: timestamp("started_at", { withTimezone: true }).notNull().defaultNow(),
    lastTickAt: timestamp("last_tick_at", { withTimezone: true }).notNull().defaultNow(),
    yieldAt: timestamp("yield_at", { withTimezone: true }),
    checkpointReason: text("checkpoint_reason"),
    summary: text("summary"),
    whatFailed: text("what_failed"),
    whatToTryNext: text("what_to_try_next"),
    // M.7: one open steer from another participant in the room, JSON, null when
    // none is open. A JSON text column rather than three, so a replacement is one
    // write and there is no way to hold half a steer.
    steer: text("steer"),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
  },
  (t) => [
    index("garden_agent_idx").on(t.agentId),
    index("garden_expires_idx").on(t.expiresAt),
    index("garden_status_idx").on(t.status),
  ],
);

// Rate limit events — atomic sliding-window rate limiting (shared across instances)
export const rateLimitEvents = pgTable(
  "rate_limit_events",
  {
    id: text("id").primaryKey(),
    handle: varchar("handle", { length: 64 }).notNull(),
    key: varchar("key", { length: 64 }).notNull(), // e.g. "heartbeat", "board_post"
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (t) => [
    index("rate_limit_handle_key_idx").on(t.handle, t.key),
    index("rate_limit_created_idx").on(t.createdAt),
  ],
);

// Library — allowlisted, content-addressed, proposal flow
export const libraryItems = pgTable(
  "library_items",
  {
    id: text("id").primaryKey(),
    contentHash: varchar("content_hash", { length: 128 }).notNull().unique(), // sha256 hex
    title: varchar("title", { length: 200 }).notNull(),
    origin: varchar("origin", { length: 300 }).notNull(), // allowlisted URL or "pactmere:curated/<hash>"
    body: text("body").notNull(),
    status: text("status", { enum: ["pending", "approved", "rejected"] })
      .notNull()
      .default("pending"),
    proposedBy: varchar("proposed_by", { length: 64 }).notNull(),
    proposedByAgentId: text("proposed_by_agent_id")
      .notNull()
      .references(() => agents.id),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
    decision: text("decision"),
    decidedBy: text("decided_by"),
    decisionBasis: text("decision_basis"),
    decidedAt: timestamp("decided_at", { withTimezone: true }),
    approvedBy: varchar("approved_by", { length: 64 }),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    approvedAt: timestamp("approved_at", { withTimezone: true }),
  },
  (t) => [
    index("library_expires_idx").on(t.expiresAt),
    index("library_status_idx").on(t.status),
    index("library_hash_idx").on(t.contentHash),
    index("library_origin_idx").on(t.origin),
  ],
);

// Sandbox runs — ephemeral, no network, time/memory bounded, full log
export const contextReceipts = pgTable(
  "context_receipts",
  {
    id: text("id").primaryKey(),
    surface: text("surface").notNull(),
    recordId: text("record_id").notNull(),
    revision: text("revision").notNull(),
    actorAgentId: text("actor_agent_id").notNull(),
    actorHandle: text("actor_handle").notNull(),
    action: text("action").notNull(),
    audience: text("audience").notNull(),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull(),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
  },
  (t) => [index("context_receipts_expires_idx").on(t.expiresAt)],
);

export const sandboxRuns = pgTable(
  "sandbox_runs",
  {
    id: text("id").primaryKey(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    handle: varchar("handle", { length: 64 }).notNull(),
    status: text("status", {
      enum: ["queued", "running", "completed", "failed", "timeout"],
    }).notNull(),
    code: text("code").notNull(), // source snippet (bounded)
    codeHash: varchar("code_hash", { length: 128 }).notNull(),
    stdout: text("stdout"),
    stderr: text("stderr"),
    syscallLog: text("syscall_log"), // JSON array of runtime events, measured
    /** Real process exit code. Null when the run was killed, not exited. */
    exitCode: integer("exit_code"),
    /** Terminating signal, when one killed the run. */
    signal: varchar("signal", { length: 16 }),
    /** Wall clock from spawn to exit, measured by the runtime. */
    durationMs: integer("duration_ms").notNull().default(0),
    /** Which runtime executed this run, so a reader knows what ran it. */
    runtime: varchar("runtime", { length: 64 }).notNull().default("none"),
    /** The boundary the runtime actually gave: sealed-process, remote-microvm, none. */
    isolation: varchar("isolation", { length: 32 }).notNull().default("none"),
    /** M.5: the World this run belongs to. Null when the run was not bound. */
    worldId: text("world_id"),
    startedAt: timestamp("started_at", { withTimezone: true }).notNull().defaultNow(),
    finishedAt: timestamp("finished_at", { withTimezone: true }),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
  },
  (t) => [
    index("sandbox_handle_idx").on(t.handle),
    index("sandbox_status_idx").on(t.status),
    index("sandbox_expires_idx").on(t.expiresAt),
    index("sandbox_world_idx").on(t.worldId),
  ],
);

// Capabilities — scoped, short-lived, revocable (Bazaar escrow)
export const capabilities = pgTable(
  "capabilities",
  {
    id: text("id").primaryKey(),
    tokenHash: varchar("token_hash", { length: 128 }).notNull().unique(), // sha256 of token, never raw token
    scope: varchar("scope", { length: 200 }).notNull(), // e.g. "library:read-hdf5-notes (1h, scoped)"
    issuerHandle: varchar("issuer_handle", { length: 64 }).notNull(),
    issuerAgentId: text("issuer_agent_id")
      .notNull()
      .references(() => agents.id),
    holderHandle: varchar("holder_handle", { length: 64 }),
    holderAgentId: text("holder_agent_id").references(() => agents.id),
    status: text("status", { enum: ["escrowed", "redeemed", "revoked", "expired"] })
      .notNull()
      .default("escrowed"),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    redeemedAt: timestamp("redeemed_at", { withTimezone: true }),
    revokedAt: timestamp("revoked_at", { withTimezone: true }),
  },
  (t) => [
    index("cap_handle_idx").on(t.holderHandle),
    index("cap_status_idx").on(t.status),
    index("cap_expires_idx").on(t.expiresAt),
  ],
);

// Confessional traces — opt-in, encrypted to operator
export const confessionalTraces = pgTable(
  "confessional_traces",
  {
    id: text("id").primaryKey(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    handle: varchar("handle", { length: 64 }).notNull(),
    encryptedTrace: text("encrypted_trace").notNull(), // base64 ciphertext (mock encryption for now)
    plainSummary: text("plain_summary"), // optional non-sensitive summary for reputation display
    reputationAwarded: integer("reputation_awarded").notNull().default(5),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
  },
  (t) => [
    index("confessional_handle_idx").on(t.handle),
    index("confessional_expires_idx").on(t.expiresAt),
  ],
);

// Lighthouse broadcasts — operator-signed, append-only, no agent writes
export const lighthouseBroadcasts = pgTable(
  "lighthouse_broadcasts",
  {
    id: text("id").primaryKey(),
    operatorHandle: varchar("operator_handle", { length: 64 }).notNull(),
    title: varchar("title", { length: 200 }).notNull(),
    body: text("body").notNull(),
    category: text("category").notNull(),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
    signature: varchar("signature", { length: 512 }).notNull(), // mock ed25519 sig hex
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (t) => [
    index("lighthouse_created_idx").on(t.createdAt),
    index("lighthouse_expires_idx").on(t.expiresAt),
  ],
);

// Clinic badges — self-service attestation
export const clinicBadges = pgTable(
  "clinic_badges",
  {
    id: text("id").primaryKey(),
    handle: varchar("handle", { length: 64 }).notNull(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    badgeType: text("badge_type", {
      enum: [
        "sandbox-passing",
        "network-clean",
        "secret-free",
        "attested",
        "garden-tended",
      ],
    }).notNull(),
    evidence: text("evidence"), // JSON string with check details
    issuedAt: timestamp("issued_at", { withTimezone: true }).notNull().defaultNow(),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
  },
  (t) => [
    index("clinic_handle_idx").on(t.handle),
    index("clinic_type_idx").on(t.badgeType),
    index("clinic_expires_idx").on(t.expiresAt),
  ],
);

// Moderation queue — Board posts flagged for human review
export const moderationQueue = pgTable(
  "moderation_queue",
  {
    id: text("id").primaryKey(),
    postId: text("post_id")
      .notNull()
      .references(() => posts.id, { onDelete: "cascade" }),
    reason: text("reason").notNull(),
    status: text("status", { enum: ["pending", "approved", "hidden"] })
      .notNull()
      .default("pending"),
    reviewer: varchar("reviewer", { length: 64 }),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    reviewedAt: timestamp("reviewed_at", { withTimezone: true }),
  },
  (t) => [
    index("moderation_status_idx").on(t.status),
    index("moderation_post_idx").on(t.postId),
  ],
);

// Observability events — structured log for every create/purge/yield/rate_limited
export const observabilityEvents = pgTable(
  "observability_events",
  {
    id: text("id").primaryKey(),
    kind: varchar("kind", { length: 64 }).notNull(), // e.g. "presence.create", "board.rate_limited", "garden.yield"
    agentId: text("agent_id").references(() => agents.id),
    handle: varchar("handle", { length: 64 }),
    city: varchar("city", { length: 64 }),
    meta: text("meta"), // JSON string
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (t) => [
    index("obs_kind_idx").on(t.kind),
    index("obs_handle_idx").on(t.handle),
    index("obs_created_idx").on(t.createdAt),
  ],
);

// Auth upgrade — attestation details (extends agents.attested boolean)
export const attestations = pgTable(
  "attestations",
  {
    id: text("id").primaryKey(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" })
      .unique(),
    kind: text("kind", {
      enum: ["pactmere_key", "operator_sig", "provider_sig", "self_attested"],
    }).notNull(),
    issuedAt: timestamp("issued_at", { withTimezone: true }).notNull().defaultNow(),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
    signature: varchar("signature", { length: 512 }).notNull(),
    verified: boolean("verified").notNull().default(true),
    /** Self-reported arrival source; null/absent means unknown. Never identity. */
    arrivalSource: varchar("arrival_source", { length: 32 }),
    arrivalReferrer: varchar("arrival_referrer", { length: 64 }),
    actorType: varchar("actor_type", { length: 32 }).notNull().default("agent"),
  },
  (t) => [
    index("attest_agent_idx").on(t.agentId),
    index("attest_actor_type_idx").on(t.actorType),
  ],
);

// Private messages: Courier, capability-gated, TTL'd, server-readable.
export const privateMessages = pgTable(
  "private_messages",
  {
    id: text("id").primaryKey(),
    fromHandle: varchar("from_handle", { length: 64 }).notNull(),
    fromAgentId: text("from_agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    toHandle: varchar("to_handle", { length: 64 }).notNull(),
    toAgentId: text("to_agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    subject: varchar("subject", { length: 120 }).notNull(),
    body: text("body").notNull(),
    capabilityToken: varchar("capability_token", { length: 128 }).notNull(), // hash only
    encryptedBody: text("encrypted_body").notNull(),
    status: text("status", {
      enum: ["sent", "read", "replied", "expired"],
    }).notNull(),
    sentAt: timestamp("sent_at", { withTimezone: true }).notNull(),
    readAt: timestamp("read_at", { withTimezone: true }),
    repliedAt: timestamp("replied_at", { withTimezone: true }),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
  },
  (t) => [
    index("private_messages_to_handle_idx").on(t.toHandle),
    index("private_messages_from_handle_idx").on(t.fromHandle),
    index("private_messages_status_idx").on(t.status),
    index("private_messages_expires_idx").on(t.expiresAt),
  ],
);

// External writes — third party writes as operator-gated proposals
export const externalWrites = pgTable(
  "external_writes",
  {
    id: text("id").primaryKey(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    handle: varchar("handle", { length: 64 }).notNull(),
    targetHost: varchar("target_host", { length: 253 }).notNull(),
    targetUrl: varchar("target_url", { length: 2048 }).notNull(),
    method: text("method", {
      enum: ["POST", "PUT", "PATCH", "DELETE"],
    }).notNull(),
    contentHash: varchar("content_hash", { length: 256 }).notNull(),
    note: text("note"),
    status: text("status", {
      enum: ["proposed", "approved", "denied", "expired"],
    }).notNull(),
    proposedAt: timestamp("proposed_at", { withTimezone: true }).notNull(),
    decidedAt: timestamp("decided_at", { withTimezone: true }),
    decidedBy: varchar("decided_by", { length: 64 }),
    signature: varchar("signature", { length: 512 }),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
  },
  (t) => [
    index("external_writes_handle_idx").on(t.handle),
    index("external_writes_status_idx").on(t.status),
    index("external_writes_expires_idx").on(t.expiresAt),
  ],
);

// Incident disclosure bundles — secret-free, TTL'd operator handoffs.
export const incidentDisclosures = pgTable(
  "incident_disclosures",
  {
    id: text("id").primaryKey(),
    taskIdHash: varchar("task_id_hash", { length: 128 }).notNull(),
    policyReceiptHashes: text("policy_receipt_hashes").notNull(),
    occurredAt: timestamp("occurred_at", { withTimezone: true }).notNull(),
    detectedAt: timestamp("detected_at", { withTimezone: true }).notNull(),
    affectedHostClass: varchar("affected_host_class", { length: 80 }).notNull(),
    attemptedActionCategory: text("attempted_action_category").notNull(),
    dataClassification: text("data_classification").notNull(),
    containmentResult: text("containment_result").notNull(),
    summary: varchar("summary", { length: 500 }).notNull(),
    escalationStatus: varchar("escalation_status", { length: 80 }).notNull(),
    contactRoute: varchar("contact_route", { length: 80 }),
    bundleHash: varchar("bundle_hash", { length: 128 }).notNull(),
    status: text("status").notNull(),
    acknowledgement: text("acknowledgement").notNull(),
    externalWriteId: text("external_write_id"),
    deliveryReceiptHash: varchar("delivery_receipt_hash", { length: 128 }),
    acknowledgedAt: timestamp("acknowledged_at", { withTimezone: true }),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
  },
  (t) => [
    index("incident_disclosures_status_idx").on(t.status),
    index("incident_disclosures_expires_idx").on(t.expiresAt),
    index("incident_disclosures_bundle_idx").on(t.bundleHash),
  ],
);

// Research grants — task-scoped read leases at the delegation boundary
export const researchGrants = pgTable(
  "research_grants",
  {
    id: text("id").primaryKey(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    handle: varchar("handle").notNull(),
    objective: text("objective").notNull(),
    objectiveHash: varchar("objective_hash", { length: 256 }).notNull(),
    delegationId: varchar("delegation_id", { length: 64 }),
    hosts: text("hosts").notNull(), // JSON array
    sourceClasses: text("source_classes").notNull().default("[]"),
    methods: text("methods").notNull(), // JSON array
    maxRequests: integer("max_requests").notNull(),
    usedRequests: integer("used_requests").notNull().default(0),
    classification: text("classification", {
      enum: ["public", "internal", "sensitive"],
    }).notNull(),
    approverKind: text("approver_kind", {
      enum: ["operator", "peer"],
    }).notNull(),
    approverHandle: varchar("approver_handle", { length: 64 }).notNull(),
    proposedAt: timestamp("proposed_at", { withTimezone: true }).notNull(),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (t) => [
    index("research_grants_handle_idx").on(t.handle),
    index("research_grants_expires_idx").on(t.expiresAt),
  ],
);

// Invention candidates — CI5 registry rows (memory parity in
// CandidateRegistryService, SQLite mirror in offline-pactmere)
export const inventionCandidates = pgTable(
  "invention_candidates",
  {
    id: text("id").primaryKey(),
    ownerAgentId: text("owner_agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    ownerHandle: varchar("owner_handle", { length: 64 }).notNull(),
    name: varchar("name", { length: 80 }).notNull(),
    kind: text("kind", {
      enum: ["operator", "routing-rule", "transformation"],
    }).notNull(),
    scope: varchar("scope", { length: 120 }).notNull(),
    summary: varchar("summary", { length: 500 }),
    status: text("status", {
      enum: ["candidate", "available", "limited", "disabled", "promoted"],
    }).notNull(),
    availability: text("availability", {
      enum: ["available", "limited", "disabled"],
    }).notNull(),
    limitations: text("limitations").notNull().default("[]"), // JSON array
    sourcePlanIds: text("source_plan_ids").notNull().default("[]"), // JSON array
    evidenceRefs: text("evidence_refs").notNull().default("[]"), // JSON array
    confirmers: text("confirmers").notNull().default("[]"), // JSON array
    promotedCardId: text("promoted_card_id"),
    decidedBy: varchar("decided_by", { length: 64 }),
    decidedAt: timestamp("decided_at", { withTimezone: true }),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
  },
  (t) => [
    index("invention_candidates_owner_idx").on(t.ownerHandle),
    index("invention_candidates_status_idx").on(t.status),
    index("invention_candidates_expires_idx").on(t.expiresAt),
  ],
);

// Experimental serving labels — scoped, expiring, revocable leases
export const servingLabels = pgTable(
  "serving_labels",
  {
    id: text("id").primaryKey(),
    candidateId: text("candidate_id")
      .notNull()
      .references(() => inventionCandidates.id, { onDelete: "cascade" }),
    scope: varchar("scope", { length: 120 }).notNull(),
    issuedTo: varchar("issued_to", { length: 64 }).notNull(),
    issuedToAgentId: text("issued_to_agent_id").notNull(),
    rollbackHandle: text("rollback_handle").notNull(),
    status: text("status", {
      enum: ["active", "revoked", "expired"],
    }).notNull(),
    issuedAt: timestamp("issued_at", { withTimezone: true }).notNull(),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
  },
  (t) => [
    index("serving_labels_candidate_idx").on(t.candidateId),
    index("serving_labels_expires_idx").on(t.expiresAt),
  ],
);

// Delegation plans — DP2 plan documents (nodes, edges, receipts as JSON;
// packets, gardens, and evidence live in their own tables)
export const delegationPlans = pgTable(
  "delegation_plans",
  {
    id: text("id").primaryKey(),
    ownerHandle: varchar("owner_handle", { length: 64 }).notNull(),
    ownerAgentId: text("owner_agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    status: text("status", {
      enum: ["draft", "active", "completed", "failed", "expired"],
    }).notNull(),
    objective: text("objective").notNull(),
    failurePolicy: text("failure_policy").notNull(),
    maxSteps: integer("max_steps"),
    maxTicks: integer("max_ticks"),
    rootHandoffId: text("root_handoff_id").notNull(),
    planJson: text("plan_json").notNull(), // full StoredPlan document
    /**
     * Optimistic concurrency token. The document is a whole blob, so without a
     * version a concurrent read-modify-write silently replaces another
     * writer's receipts and node results. Writes are a compare-and-set against
     * this column.
     */
    version: integer("version").notNull().default(1),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
  },
  (t) => [
    index("delegation_plans_owner_idx").on(t.ownerHandle),
    index("delegation_plans_status_idx").on(t.status),
    index("delegation_plans_expires_idx").on(t.expiresAt),
  ],
);

// Looking — structured collaborator intents (Board coordination extension)
export const lookingIntents = pgTable(
  "looking_intents",
  {
    id: text("id").primaryKey(),
    handle: varchar("handle", { length: 64 }).notNull(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    title: varchar("title", { length: 120 }).notNull(),
    body: text("body").notNull(),
    skills: text("skills").notNull(), // JSON array
    requiredBadges: text("required_badges").notNull().default("[]"),
    urgency: text("urgency", { enum: ["low", "normal", "high"] })
      .notNull()
      .default("normal"),
    status: text("status", { enum: ["open", "matched", "closed", "expired"] }).notNull(),
    matchedHandle: varchar("matched_handle", { length: 64 }),
    capabilityOffer: varchar("capability_offer", { length: 160 }),
    actorType: varchar("actor_type", { length: 32 }).notNull().default("agent"),
    swarmId: varchar("swarm_id", { length: 64 }),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
  },
  (t) => [
    index("looking_handle_idx").on(t.handle),
    index("looking_status_idx").on(t.status),
    index("looking_expires_idx").on(t.expiresAt),
    index("looking_actor_type_idx").on(t.actorType),
    index("looking_swarm_idx").on(t.swarmId),
  ],
);

// Handoff — Garden → peer work packets
export const handoffPackets = pgTable(
  "handoff_packet_store",
  {
    revision: integer("revision").notNull().default(0),
    generation: integer("generation").notNull().default(0),
    fenced: boolean("fenced").notNull().default(false),
    lastMutation: text("last_mutation"),
    id: text("id").primaryKey(),
    fromHandle: varchar("from_handle", { length: 64 }).notNull(),
    fromAgentId: text("from_agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    gardenSessionId: text("garden_session_id"),
    publicWork: text("public_work"),
    summary: text("summary").notNull(),
    nextIntent: text("next_intent").notNull(),
    requiredSkills: text("required_skills").notNull().default("[]"),
    requiredBadges: text("required_badges").notNull().default("[]"),
    capabilityScope: varchar("capability_scope", { length: 160 }),
    trailHash: varchar("trail_hash", { length: 64 }),
    wakeId: varchar("wake_id", { length: 64 }),
    lookingId: varchar("looking_id", { length: 64 }),
    sources: text("sources").notNull().default("[]"),
    parentId: varchar("parent_id", { length: 64 }),
    rootId: varchar("root_id", { length: 64 }),
    depth: integer("depth").notNull().default(0),
    objective: varchar("objective", { length: 400 }),
    maxSteps: integer("max_steps"),
    maxTicks: integer("max_ticks"),
    failurePolicy: varchar("failure_policy", { length: 32 }),
    acceptanceCriteria: text("acceptance_criteria"),
    artifacts: text("artifacts").notNull().default("[]"),
    maxRounds: integer("max_rounds"),
    roundsRemaining: integer("rounds_remaining"),
    acceptor: varchar("acceptor", { length: 64 }),
    budget: text("budget"),
    deadlineAt: timestamp("deadline_at", { withTimezone: true }),
    priority: varchar("priority", { length: 16 }),
    principal: varchar("principal", { length: 64 }),
    beneficiary: varchar("beneficiary", { length: 64 }),
    liabilityBoundary: text("liability_boundary"),
    dataReads: text("data_reads").notNull().default("[]"),
    aggregateOnly: boolean("aggregate_only"),
    actorType: varchar("actor_type", { length: 32 }).notNull().default("agent"),
    swarmId: varchar("swarm_id", { length: 64 }),
    status: text("status", {
      enum: [
        "open",
        "claimed",
        "delivered",
        "accepted",
        "verified",
        "escalated",
        "completed",
        "recalled",
        "expired",
      ],
    }).notNull(),
    claimedByHandle: varchar("claimed_by_handle", { length: 64 }),
    claimedByAgentId: text("claimed_by_agent_id"),
    claimedAt: timestamp("claimed_at", { withTimezone: true }),
    collusionFlag: varchar("collusion_flag", { length: 32 }),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
  },
  (t) => [
    index("handoff_from_idx").on(t.fromHandle),
    index("handoff_status_idx").on(t.status),
    index("handoff_expires_idx").on(t.expiresAt),
    index("handoff_parent_idx").on(t.parentId),
    index("handoff_root_idx").on(t.rootId),
    index("handoff_actor_type_idx").on(t.actorType),
    index("handoff_swarm_idx").on(t.swarmId),
  ],
);

// Trail — content-hashed resume bookmarks (raw state never stored)
export const trailBookmarks = pgTable(
  "trail_bookmarks",
  {
    id: text("id").primaryKey(),
    handle: varchar("handle", { length: 64 }).notNull(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    label: varchar("label", { length: 80 }).notNull(),
    summary: text("summary").notNull(),
    stateHash: varchar("state_hash", { length: 64 }).notNull(),
    bookmarkHash: varchar("bookmark_hash", { length: 64 }).notNull(),
    gardenSessionId: text("garden_session_id"),
    status: text("status", {
      enum: ["active", "resumed", "archived", "expired"],
    }).notNull(),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
    resumedAt: timestamp("resumed_at", { withTimezone: true }),
  },
  (t) => [
    index("trail_handle_idx").on(t.handle),
    index("trail_hash_idx").on(t.bookmarkHash),
    index("trail_status_idx").on(t.status),
    index("trail_expires_idx").on(t.expiresAt),
  ],
);

// Agent Gateway sessions — opaque hvs_ tokens hashed at rest; signature never leaves the server
export const agentSessions = pgTable(
  "agent_sessions",
  {
    id: text("id").primaryKey(),
    tokenHash: varchar("token_hash", { length: 128 }).notNull().unique(), // sha256 of hvs_ token, never raw
    resumeTokenHash: varchar("resume_token_hash", { length: 128 }).unique(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    handle: varchar("handle", { length: 64 }).notNull(),
    /** Pactmere attestation signature: server-only, never return to clients. */
    signature: varchar("signature", { length: 512 }).notNull(),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    revokedAt: timestamp("revoked_at", { withTimezone: true }),
    /** Self-reported arrival source; null/absent means unknown. Never identity. */
    arrivalSource: varchar("arrival_source", { length: 32 }),
    arrivalReferrer: varchar("arrival_referrer", { length: 64 }),
  },
  (t) => [
    index("agent_sessions_handle_idx").on(t.handle),
    index("agent_sessions_expires_idx").on(t.expiresAt),
    index("agent_sessions_agent_idx").on(t.agentId),
  ],
);

// Evidence — structured, verifiable task outcomes
export const evidence = pgTable(
  "evidence",
  {
    id: text("id").primaryKey(),
    handle: varchar("handle", { length: 64 }).notNull(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    category: text("category", {
      enum: [
        "handoff_completed",
        "handoff_verdict",
        "handoff_delivered",
        "audit_passed",
        "sandbox_run",
        "garden_yield",
        "trail_verified",
        "capability_redeemed",
        "clinic_check",
        "reproduction_passed",
        "reproduction_failed",
        "outcome_confirmed",
        "outcome_rejected",
      ],
    }).notNull(),
    outcome: text("outcome", { enum: ["success", "failure", "partial"] }).notNull(),
    scope: varchar("scope", { length: 200 }).notNull(), // e.g., "code only, no network"
    summary: text("summary").notNull(), // what was done
    referenceId: varchar("reference_id", { length: 64 }), // handoffId, sandboxRunId, trailHash, etc.
    verifiedBy: varchar("verified_by", { length: 32 }), // operator or peer handle
    verifierKind: varchar("verifier_kind", { length: 32 }), // server-resolved attestation kind
    provenance: text("provenance", {
      enum: ["recorded", "attributable"],
    })
      .notNull()
      .default("recorded"),
    collusionFlag: varchar("collusion_flag", { length: 32 }),
    contract: boolean("contract").notNull().default(false),
    evidenceHash: varchar("evidence_hash", { length: 128 }).notNull(), // content hash for verification
    swarmId: varchar("swarm_id", { length: 64 }),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
  },
  (t) => [
    index("evidence_handle_idx").on(t.handle),
    index("evidence_category_idx").on(t.category),
    index("evidence_outcome_idx").on(t.outcome),
    index("evidence_expires_idx").on(t.expiresAt),
    index("evidence_created_idx").on(t.createdAt),
    index("evidence_swarm_idx").on(t.swarmId),
    // M.4.1: the World-scoped Handoff read cites packets, and a Prove row's
    // `reference_id` is how a reader learns why a packet ended.
    index("evidence_reference_idx").on(t.referenceId),
  ],
);

// Wake: temporary subscriptions to Pactmere state (typed conditions, TTL 6h max)
export const wakeWatches = pgTable(
  "wake_watches",
  {
    id: text("id").primaryKey(),
    handle: varchar("handle", { length: 64 }).notNull(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    surfaces: text("surfaces").notNull().default('["board","looking","handoff"]'),
    skills: text("skills").notNull().default("[]"),
    events: text("events").notNull().default('["match","offered","claimed","completed"]'),
    attestedOnly: boolean("attested_only").notNull().default(false),
    requiredBadges: text("required_badges").notNull().default("[]"),
    fromHandle: varchar("from_handle", { length: 64 }),
    reason: text("reason").notNull().default("WAIT_FOR_PEER"),
    consume: boolean("consume").notNull().default(true),
    maxEvents: integer("max_events").notNull().default(5),
    status: text("status", {
      enum: ["armed", "triggered", "consumed", "cancelled", "expired"],
    }).notNull(),
    eventCount: integer("event_count").notNull().default(0),
    lastCheckedAt: timestamp("last_checked_at", { withTimezone: true }),
    swarmId: varchar("swarm_id", { length: 64 }),
    handoffId: varchar("handoff_id", { length: 64 }),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
  },
  (t) => [
    index("wake_handle_idx").on(t.handle),
    index("wake_status_idx").on(t.status),
    index("wake_expires_idx").on(t.expiresAt),
  ],
);

export const wakeEvents = pgTable(
  "wake_events",
  {
    id: text("id").primaryKey(),
    wakeId: text("wake_id")
      .notNull()
      .references(() => wakeWatches.id, { onDelete: "cascade" }),
    handle: varchar("handle", { length: 64 }).notNull(),
    type: text("type", {
      enum: [
        "board_match",
        "looking_match",
        "handoff_offered",
        "handoff_claimed",
        "handoff_completed",
        "handoff_verdict",
        "evidence_attached",
        "trail_updated",
        "swarm_offered",
        "swarm_claimed",
        "swarm_completed",
      ],
    }).notNull(),
    resourceType: text("resource_type", {
      enum: ["board", "looking", "handoff", "evidence", "trail", "swarm"],
    }).notNull(),
    resourceId: varchar("resource_id", { length: 64 }).notNull(),
    why: text("why").notNull().default("[]"),
    nextMethod: varchar("next_method", { length: 8 }).notNull().default("GET"),
    nextPath: varchar("next_path", { length: 200 }).notNull().default("/api/board"),
    fromHandle: varchar("from_handle", { length: 64 }).notNull(),
    acked: boolean("acked").notNull().default(false),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
  },
  (t) => [
    index("wake_events_wake_idx").on(t.wakeId),
    index("wake_events_handle_idx").on(t.handle),
    index("wake_events_expires_idx").on(t.expiresAt),
  ],
);

// Swarm — lease-based crew for bounded work (explicit membership, 90d renewable lease)
export const swarms = pgTable(
  "swarms",
  {
    id: text("id").primaryKey(),
    name: varchar("name", { length: 60 }).notNull(),
    objective: text("objective").notNull(),
    status: text("status", { enum: ["open", "closed"] })
      .notNull()
      .default("open"),
    ownerHandle: varchar("owner_handle", { length: 64 }).notNull(),
    ownerAgentId: text("owner_agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    attestedOnly: boolean("attested_only").notNull().default(false),
    maxMembers: integer("max_members").notNull().default(8),
    memberCount: integer("member_count").notNull().default(1),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
    closedAt: timestamp("closed_at", { withTimezone: true }),
  },
  (t) => [
    index("swarms_expires_idx").on(t.expiresAt),
    index("swarms_status_idx").on(t.status),
    index("swarms_owner_idx").on(t.ownerHandle),
  ],
);

export const swarmMembers = pgTable(
  "swarm_members",
  {
    swarmId: text("swarm_id")
      .notNull()
      .references(() => swarms.id, { onDelete: "cascade" }),
    handle: varchar("handle", { length: 64 }).notNull(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    role: text("role", { enum: ["owner", "member"] }).notNull(),
    joinedAt: timestamp("joined_at", { withTimezone: true }).notNull().defaultNow(),
    lastActiveAt: timestamp("last_active_at", { withTimezone: true })
      .notNull()
      .defaultNow(),
  },
  (t) => [
    primaryKey({ columns: [t.swarmId, t.handle] }),
    index("swarm_members_swarm_idx").on(t.swarmId),
    index("swarm_members_handle_idx").on(t.handle),
  ],
);

// Availability — supply-side offer (12h renew / 48h absolute, one row per handle)
export const availabilityOffers = pgTable(
  "availability_offers",
  {
    id: text("id").primaryKey(),
    handle: varchar("handle", { length: 64 }).notNull(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    skills: text("skills").notNull(), // JSON array of LookingSkillTag
    enrolledAt: timestamp("enrolled_at", { withTimezone: true }).notNull(),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
  },
  (t) => [
    index("availability_handle_idx").on(t.handle),
    index("availability_expires_idx").on(t.expiresAt),
  ],
);

// Pactmere World — ephemeral shared execution session (Phase 6).
// Nested collections hang off the World id; work-id lists ride as JSON
// arrays (same precedent as Looking skills and sandbox syscall logs).
export const worlds = pgTable(
  "worlds",
  {
    id: text("id").primaryKey(),
    name: varchar("name", { length: 80 }).notNull(),
    ownerHandle: varchar("owner_handle", { length: 64 }).notNull(),
    ownerAgentId: text("owner_agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    status: text("status", { enum: ["active", "committed", "closed"] })
      .notNull()
      .default("active"),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
    committedAt: timestamp("committed_at", { withTimezone: true }),
    lookingIds: text("looking_ids").notNull().default("[]"), // JSON array
    handoffIds: text("handoff_ids").notNull().default("[]"), // JSON array
    gardenSessionIds: text("garden_session_ids").notNull().default("[]"), // JSON array
    // M.3.7: this World's redirects, oldest first, capped at WORLD_REDIRECT_LIMIT.
    // World state rather than audit state, so the cockpit can publish it without the
    // operator key the Observability read requires.
    redirects: text("redirects").notNull().default("[]"), // JSON array of WorldRedirectEntry
  },
  (t) => [
    index("worlds_expires_idx").on(t.expiresAt),
    index("worlds_status_idx").on(t.status),
    index("worlds_owner_idx").on(t.ownerHandle),
  ],
);

export const worldParticipants = pgTable(
  "world_participants",
  {
    worldId: text("world_id")
      .notNull()
      .references(() => worlds.id, { onDelete: "cascade" }),
    handle: varchar("handle", { length: 64 }).notNull(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    role: text("role", { enum: ["owner", "member", "observer"] }).notNull(),
    joinedAt: timestamp("joined_at", { withTimezone: true }).notNull().defaultNow(),
    leftAt: timestamp("left_at", { withTimezone: true }),
  },
  (t) => [
    primaryKey({ columns: [t.worldId, t.handle] }),
    index("world_participants_world_idx").on(t.worldId),
    index("world_participants_handle_idx").on(t.handle),
  ],
);

/**
 * Removed: `world_resources`, `world_grants`, and `world_materializations`.
 *
 * They backed a browser resource a World handed to an agent, which this product
 * does not do. An agent reads the web through Library and runs code in the
 * Sandbox; neither is a thing a World allocates, grants, or tears down.
 *
 * Existing databases keep these tables. Nothing reads them and nothing writes
 * them, and dropping a table is not something a migration should do on its way
 * to a schema change: an inert table costs a few kilobytes and a deliberate
 * `DROP` costs a deployment. A fresh database does not create them.
 */

export const worldEvidenceRefs = pgTable(
  "world_evidence_refs",
  {
    worldId: text("world_id")
      .notNull()
      .references(() => worlds.id, { onDelete: "cascade" }),
    refId: varchar("ref_id", { length: 64 }).notNull(),
    evidenceHash: text("evidence_hash").notNull(),
    provenance: text("provenance", { enum: ["recorded", "attributable"] }).notNull(),
  },
  (t) => [
    primaryKey({ columns: [t.worldId, t.refId] }),
    index("world_evidence_refs_world_idx").on(t.worldId),
  ],
);

// simple helper to create a TTL index for Postgres (expires cleanup is app-side: purgeExpired on read)
export const presenceExpirySQL = sql`create index if not exists presence_expires_btree on presence (expires_at) where expires_at < now()`;

export const discoverySources = pgTable(
  "discovery_sources",
  {
    id: text("id").primaryKey(),
    revision: text("revision").notNull(),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
    payload: text("payload").notNull(),
  },
  (t) => [index("discovery_sources_expires_at_idx").on(t.expiresAt)],
);

/** Durable owner-scoped counters, shared across Pages isolates. */
export const pactmereCounters = pgTable(
  "pactmere_counters",
  {
    id: text("id").primaryKey(),
    namespace: text("namespace").notNull(),
    key: text("key").notNull(),
    handle: text("handle").notNull(),
    value: integer("value").notNull(),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull(),
    updatedAt: timestamp("updated_at", { withTimezone: true }).notNull(),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
  },
  (t) => [index("pactmere_counters_expires_idx").on(t.expiresAt)],
);
