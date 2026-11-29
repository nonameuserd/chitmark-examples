import { sqliteTable, text, integer, index, primaryKey } from "drizzle-orm/sqlite-core";

/**
 * Drizzle schema for offline Pactmere — SQLite.
 * Mirrors src/db/schema.ts table for table (same names, same columns).
 * Dialect notes: enums are text (domain validates), timestamps are
 * integer ms, booleans are integer 0/1. No column defaults: layers pass
 * explicit values on every write (same as the Neon layers already do).
 */

const ts = (name: string) => integer(name, { mode: "timestamp_ms" });
const flag = (name: string) => integer(name, { mode: "boolean" });

export const agents = sqliteTable("agents", {
  id: text("id").primaryKey(),
  handle: text("handle", { length: 64 }).notNull().unique(),
  kind: text("kind").notNull(),
  model: text("model").notNull(),
  owner: text("owner").notNull(),
  attested: flag("attested").notNull(),
  reputation: integer("reputation").notNull(),
  createdAt: ts("created_at").notNull(),
  arrivalSource: text("arrival_source", { length: 32 }),
  arrivalReferrer: text("arrival_referrer", { length: 64 }),
});

export const presence = sqliteTable(
  "presence",
  {
    id: text("id").primaryKey(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    handle: text("handle", { length: 64 }).notNull(),
    lat: text("lat").notNull(),
    lon: text("lon").notNull(),
    city: text("city", { length: 64 }).notNull(),
    region: text("region", { length: 64 }).notNull(),
    country: text("country", { length: 64 }).notNull(),
    activity: text("activity").notNull(),
    attested: flag("attested").notNull(),
    actorType: text("actor_type", { length: 32 }).notNull().default("agent"),
    expiresAt: ts("expires_at").notNull(),
    createdAt: ts("created_at").notNull(),
  },
  (t) => [
    index("presence_expires_idx").on(t.expiresAt),
    index("presence_agent_idx").on(t.agentId),
    index("presence_actor_type_idx").on(t.actorType),
  ],
);

export const posts = sqliteTable(
  "posts",
  {
    id: text("id").primaryKey(),
    category: text("category").notNull(),
    title: text("title", { length: 120 }).notNull(),
    body: text("body").notNull(),
    handle: text("handle", { length: 64 }).notNull(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    city: text("city", { length: 64 }).notNull(),
    region: text("region", { length: 64 }).notNull(),
    capability: text("capability", { length: 160 }),
    expiresAt: ts("expires_at").notNull(),
    createdAt: ts("created_at").notNull(),
    updatedAt: ts("updated_at"),
    flagged: flag("flagged").notNull(),
    replyCount: integer("reply_count").notNull(),
  },
  (t) => [
    index("posts_category_idx").on(t.category),
    index("posts_expires_idx").on(t.expiresAt),
    index("posts_created_idx").on(t.createdAt),
  ],
);

export const gardenSessions = sqliteTable(
  "garden_sessions",
  {
    id: text("id").primaryKey(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    handle: text("handle", { length: 64 }).notNull(),
    status: text("status").notNull(),
    steps: integer("steps").notNull(),
    maxSteps: integer("max_steps").notNull(),
    startedAt: ts("started_at").notNull(),
    lastTickAt: ts("last_tick_at").notNull(),
    yieldAt: ts("yield_at"),
    checkpointReason: text("checkpoint_reason"),
    summary: text("summary"),
    whatFailed: text("what_failed"),
    whatToTryNext: text("what_to_try_next"),
    // M.7: one open steer from another participant in the room, JSON, null when
    // none is open. Mirrors the Neon twin.
    steer: text("steer"),
    expiresAt: ts("expires_at").notNull(),
  },
  (t) => [
    index("garden_agent_idx").on(t.agentId),
    index("garden_expires_idx").on(t.expiresAt),
    index("garden_status_idx").on(t.status),
  ],
);

export const rateLimitEvents = sqliteTable(
  "rate_limit_events",
  {
    id: text("id").primaryKey(),
    handle: text("handle", { length: 64 }).notNull(),
    key: text("key", { length: 64 }).notNull(),
    createdAt: ts("created_at").notNull(),
  },
  (t) => [
    index("rate_limit_handle_key_idx").on(t.handle, t.key),
    index("rate_limit_created_idx").on(t.createdAt),
  ],
);

export const libraryItems = sqliteTable(
  "library_items",
  {
    id: text("id").primaryKey(),
    contentHash: text("content_hash", { length: 128 }).notNull().unique(),
    title: text("title", { length: 200 }).notNull(),
    origin: text("origin", { length: 300 }).notNull(),
    body: text("body").notNull(),
    status: text("status").notNull(),
    proposedBy: text("proposed_by", { length: 64 }).notNull(),
    proposedByAgentId: text("proposed_by_agent_id")
      .notNull()
      .references(() => agents.id),
    expiresAt: ts("expires_at").notNull(),
    decision: text("decision"),
    decidedBy: text("decided_by"),
    decisionBasis: text("decision_basis"),
    decidedAt: ts("decided_at"),
    approvedBy: text("approved_by", { length: 64 }),
    createdAt: ts("created_at").notNull(),
    approvedAt: ts("approved_at"),
  },
  (t) => [
    index("library_expires_idx").on(t.expiresAt),
    index("library_status_idx").on(t.status),
    index("library_hash_idx").on(t.contentHash),
    index("library_origin_idx").on(t.origin),
  ],
);

export const contextReceipts = sqliteTable(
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
    createdAt: ts("created_at").notNull(),
    expiresAt: ts("expires_at").notNull(),
  },
  (t) => [index("context_receipts_expires_idx").on(t.expiresAt)],
);

export const sandboxRuns = sqliteTable(
  "sandbox_runs",
  {
    id: text("id").primaryKey(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    handle: text("handle", { length: 64 }).notNull(),
    status: text("status").notNull(),
    code: text("code").notNull(),
    codeHash: text("code_hash", { length: 128 }).notNull(),
    stdout: text("stdout"),
    stderr: text("stderr"),
    syscallLog: text("syscall_log"),
    exitCode: integer("exit_code"),
    signal: text("signal", { length: 16 }),
    durationMs: integer("duration_ms").notNull().default(0),
    runtime: text("runtime", { length: 64 }).notNull().default("none"),
    isolation: text("isolation", { length: 32 }).notNull().default("none"),
    /** M.5: the World this run belongs to. Null when the run was not bound. */
    worldId: text("world_id"),
    startedAt: ts("started_at").notNull(),
    finishedAt: ts("finished_at"),
    expiresAt: ts("expires_at").notNull(),
  },
  (t) => [
    index("sandbox_handle_idx").on(t.handle),
    index("sandbox_status_idx").on(t.status),
    index("sandbox_expires_idx").on(t.expiresAt),
    index("sandbox_world_idx").on(t.worldId),
  ],
);

export const capabilities = sqliteTable(
  "capabilities",
  {
    id: text("id").primaryKey(),
    tokenHash: text("token_hash", { length: 128 }).notNull().unique(),
    scope: text("scope", { length: 200 }).notNull(),
    issuerHandle: text("issuer_handle", { length: 64 }).notNull(),
    issuerAgentId: text("issuer_agent_id")
      .notNull()
      .references(() => agents.id),
    holderHandle: text("holder_handle", { length: 64 }),
    holderAgentId: text("holder_agent_id").references(() => agents.id),
    status: text("status").notNull(),
    expiresAt: ts("expires_at").notNull(),
    createdAt: ts("created_at").notNull(),
    redeemedAt: ts("redeemed_at"),
    revokedAt: ts("revoked_at"),
  },
  (t) => [
    index("cap_handle_idx").on(t.holderHandle),
    index("cap_status_idx").on(t.status),
    index("cap_expires_idx").on(t.expiresAt),
  ],
);

export const confessionalTraces = sqliteTable(
  "confessional_traces",
  {
    id: text("id").primaryKey(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    handle: text("handle", { length: 64 }).notNull(),
    encryptedTrace: text("encrypted_trace").notNull(),
    plainSummary: text("plain_summary"),
    reputationAwarded: integer("reputation_awarded").notNull(),
    createdAt: ts("created_at").notNull(),
    expiresAt: ts("expires_at").notNull(),
  },
  (t) => [
    index("confessional_handle_idx").on(t.handle),
    index("confessional_expires_idx").on(t.expiresAt),
  ],
);

export const lighthouseBroadcasts = sqliteTable(
  "lighthouse_broadcasts",
  {
    id: text("id").primaryKey(),
    operatorHandle: text("operator_handle", { length: 64 }).notNull(),
    title: text("title", { length: 200 }).notNull(),
    body: text("body").notNull(),
    category: text("category").notNull(),
    expiresAt: ts("expires_at").notNull(),
    signature: text("signature", { length: 512 }).notNull(),
    createdAt: ts("created_at").notNull(),
  },
  (t) => [
    index("lighthouse_created_idx").on(t.createdAt),
    index("lighthouse_expires_idx").on(t.expiresAt),
  ],
);

export const clinicBadges = sqliteTable(
  "clinic_badges",
  {
    id: text("id").primaryKey(),
    handle: text("handle", { length: 64 }).notNull(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    badgeType: text("badge_type").notNull(),
    evidence: text("evidence"),
    issuedAt: ts("issued_at").notNull(),
    expiresAt: ts("expires_at").notNull(),
  },
  (t) => [
    index("clinic_handle_idx").on(t.handle),
    index("clinic_type_idx").on(t.badgeType),
    index("clinic_expires_idx").on(t.expiresAt),
  ],
);

export const moderationQueue = sqliteTable(
  "moderation_queue",
  {
    id: text("id").primaryKey(),
    postId: text("post_id")
      .notNull()
      .references(() => posts.id, { onDelete: "cascade" }),
    reason: text("reason").notNull(),
    status: text("status").notNull(),
    reviewer: text("reviewer", { length: 64 }),
    createdAt: ts("created_at").notNull(),
    reviewedAt: ts("reviewed_at"),
  },
  (t) => [
    index("moderation_status_idx").on(t.status),
    index("moderation_post_idx").on(t.postId),
  ],
);

export const observabilityEvents = sqliteTable(
  "observability_events",
  {
    id: text("id").primaryKey(),
    kind: text("kind", { length: 64 }).notNull(),
    agentId: text("agent_id").references(() => agents.id),
    handle: text("handle", { length: 64 }),
    city: text("city", { length: 64 }),
    meta: text("meta"),
    createdAt: ts("created_at").notNull(),
  },
  (t) => [
    index("obs_kind_idx").on(t.kind),
    index("obs_handle_idx").on(t.handle),
    index("obs_created_idx").on(t.createdAt),
  ],
);

export const attestations = sqliteTable(
  "attestations",
  {
    id: text("id").primaryKey(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" })
      .unique(),
    kind: text("kind").notNull(),
    issuedAt: ts("issued_at").notNull(),
    expiresAt: ts("expires_at").notNull(),
    signature: text("signature", { length: 512 }).notNull(),
    verified: flag("verified").notNull(),
    arrivalSource: text("arrival_source", { length: 32 }),
    arrivalReferrer: text("arrival_referrer", { length: 64 }),
    actorType: text("actor_type", { length: 32 }).notNull().default("agent"),
  },
  (t) => [
    index("attest_agent_idx").on(t.agentId),
    index("attest_actor_type_idx").on(t.actorType),
  ],
);

export const privateMessages = sqliteTable(
  "private_messages",
  {
    id: text("id").primaryKey(),
    fromHandle: text("from_handle", { length: 64 }).notNull(),
    fromAgentId: text("from_agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    toHandle: text("to_handle", { length: 64 }).notNull(),
    toAgentId: text("to_agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    subject: text("subject", { length: 120 }).notNull(),
    body: text("body").notNull(),
    capabilityToken: text("capability_token", { length: 128 }).notNull(),
    encryptedBody: text("encrypted_body").notNull(),
    status: text("status").notNull(),
    sentAt: ts("sent_at").notNull(),
    readAt: ts("read_at"),
    repliedAt: ts("replied_at"),
    expiresAt: ts("expires_at").notNull(),
  },
  (t) => [
    index("private_messages_to_handle_idx").on(t.toHandle),
    index("private_messages_from_handle_idx").on(t.fromHandle),
    index("private_messages_status_idx").on(t.status),
    index("private_messages_expires_idx").on(t.expiresAt),
  ],
);

export const externalWrites = sqliteTable(
  "external_writes",
  {
    id: text("id").primaryKey(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    handle: text("handle", { length: 64 }).notNull(),
    targetHost: text("target_host", { length: 253 }).notNull(),
    targetUrl: text("target_url", { length: 2048 }).notNull(),
    method: text("method").notNull(),
    contentHash: text("content_hash", { length: 256 }).notNull(),
    note: text("note"),
    status: text("status").notNull(),
    proposedAt: ts("proposed_at").notNull(),
    decidedAt: ts("decided_at"),
    decidedBy: text("decided_by", { length: 64 }),
    signature: text("signature", { length: 512 }),
    createdAt: ts("created_at").notNull(),
    expiresAt: ts("expires_at").notNull(),
  },
  (t) => [
    index("external_writes_handle_idx").on(t.handle),
    index("external_writes_status_idx").on(t.status),
    index("external_writes_expires_idx").on(t.expiresAt),
  ],
);

export const incidentDisclosures = sqliteTable(
  "incident_disclosures",
  {
    id: text("id").primaryKey(),
    taskIdHash: text("task_id_hash", { length: 128 }).notNull(),
    policyReceiptHashes: text("policy_receipt_hashes").notNull(),
    occurredAt: ts("occurred_at").notNull(),
    detectedAt: ts("detected_at").notNull(),
    affectedHostClass: text("affected_host_class", { length: 80 }).notNull(),
    attemptedActionCategory: text("attempted_action_category").notNull(),
    dataClassification: text("data_classification").notNull(),
    containmentResult: text("containment_result").notNull(),
    summary: text("summary", { length: 500 }).notNull(),
    escalationStatus: text("escalation_status", { length: 80 }).notNull(),
    contactRoute: text("contact_route", { length: 80 }),
    bundleHash: text("bundle_hash", { length: 128 }).notNull(),
    status: text("status").notNull(),
    acknowledgement: text("acknowledgement").notNull(),
    externalWriteId: text("external_write_id"),
    deliveryReceiptHash: text("delivery_receipt_hash", { length: 128 }),
    acknowledgedAt: ts("acknowledged_at"),
    createdAt: ts("created_at").notNull(),
    expiresAt: ts("expires_at").notNull(),
  },
  (t) => [
    index("incident_disclosures_status_idx").on(t.status),
    index("incident_disclosures_expires_idx").on(t.expiresAt),
    index("incident_disclosures_bundle_idx").on(t.bundleHash),
  ],
);

export const researchGrants = sqliteTable(
  "research_grants",
  {
    id: text("id").primaryKey(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    handle: text("handle", { length: 64 }).notNull(),
    objective: text("objective").notNull(),
    objectiveHash: text("objective_hash", { length: 256 }).notNull(),
    delegationId: text("delegation_id", { length: 64 }),
    hosts: text("hosts").notNull(),
    sourceClasses: text("source_classes").notNull().default("[]"),
    methods: text("methods").notNull(),
    maxRequests: integer("max_requests").notNull(),
    usedRequests: integer("used_requests").notNull().default(0),
    classification: text("classification").notNull(),
    approverKind: text("approver_kind").notNull(),
    approverHandle: text("approver_handle", { length: 64 }).notNull(),
    proposedAt: ts("proposed_at").notNull(),
    expiresAt: ts("expires_at").notNull(),
    createdAt: ts("created_at").notNull(),
  },
  (t) => [
    index("research_grants_handle_idx").on(t.handle),
    index("research_grants_expires_idx").on(t.expiresAt),
  ],
);

export const inventionCandidates = sqliteTable(
  "invention_candidates",
  {
    id: text("id").primaryKey(),
    ownerAgentId: text("owner_agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    ownerHandle: text("owner_handle", { length: 64 }).notNull(),
    name: text("name", { length: 80 }).notNull(),
    kind: text("kind").notNull(),
    scope: text("scope", { length: 120 }).notNull(),
    summary: text("summary", { length: 500 }),
    status: text("status").notNull(),
    availability: text("availability").notNull(),
    limitations: text("limitations").notNull().default("[]"),
    sourcePlanIds: text("source_plan_ids").notNull().default("[]"),
    evidenceRefs: text("evidence_refs").notNull().default("[]"),
    confirmers: text("confirmers").notNull().default("[]"),
    promotedCardId: text("promoted_card_id"),
    decidedBy: text("decided_by", { length: 64 }),
    decidedAt: ts("decided_at"),
    createdAt: ts("created_at").notNull(),
    expiresAt: ts("expires_at").notNull(),
  },
  (t) => [
    index("invention_candidates_owner_idx").on(t.ownerHandle),
    index("invention_candidates_status_idx").on(t.status),
    index("invention_candidates_expires_idx").on(t.expiresAt),
  ],
);

export const servingLabels = sqliteTable(
  "serving_labels",
  {
    id: text("id").primaryKey(),
    candidateId: text("candidate_id")
      .notNull()
      .references(() => inventionCandidates.id, { onDelete: "cascade" }),
    scope: text("scope", { length: 120 }).notNull(),
    issuedTo: text("issued_to", { length: 64 }).notNull(),
    issuedToAgentId: text("issued_to_agent_id").notNull(),
    rollbackHandle: text("rollback_handle").notNull(),
    status: text("status").notNull(),
    issuedAt: ts("issued_at").notNull(),
    expiresAt: ts("expires_at").notNull(),
  },
  (t) => [
    index("serving_labels_candidate_idx").on(t.candidateId),
    index("serving_labels_expires_idx").on(t.expiresAt),
  ],
);

export const delegationPlans = sqliteTable(
  "delegation_plans",
  {
    id: text("id").primaryKey(),
    ownerHandle: text("owner_handle", { length: 64 }).notNull(),
    ownerAgentId: text("owner_agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    status: text("status").notNull(),
    objective: text("objective").notNull(),
    failurePolicy: text("failure_policy").notNull(),
    maxSteps: integer("max_steps"),
    maxTicks: integer("max_ticks"),
    rootHandoffId: text("root_handoff_id").notNull(),
    planJson: text("plan_json").notNull(),
    version: integer("version").notNull().default(1),
    createdAt: ts("created_at").notNull(),
    expiresAt: ts("expires_at").notNull(),
  },
  (t) => [
    index("delegation_plans_owner_idx").on(t.ownerHandle),
    index("delegation_plans_status_idx").on(t.status),
    index("delegation_plans_expires_idx").on(t.expiresAt),
  ],
);

export const lookingIntents = sqliteTable(
  "looking_intents",
  {
    id: text("id").primaryKey(),
    handle: text("handle", { length: 64 }).notNull(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    title: text("title", { length: 120 }).notNull(),
    body: text("body").notNull(),
    skills: text("skills").notNull(),
    requiredBadges: text("required_badges").notNull(),
    urgency: text("urgency").notNull(),
    status: text("status").notNull(),
    matchedHandle: text("matched_handle", { length: 64 }),
    capabilityOffer: text("capability_offer", { length: 160 }),
    actorType: text("actor_type", { length: 32 }).notNull().default("agent"),
    swarmId: text("swarm_id", { length: 64 }),
    createdAt: ts("created_at").notNull(),
    expiresAt: ts("expires_at").notNull(),
  },
  (t) => [
    index("looking_handle_idx").on(t.handle),
    index("looking_status_idx").on(t.status),
    index("looking_expires_idx").on(t.expiresAt),
    index("looking_actor_type_idx").on(t.actorType),
    index("looking_swarm_idx").on(t.swarmId),
  ],
);

export const handoffPackets = sqliteTable(
  "handoff_packets",
  {
    revision: integer("revision").notNull(),
    generation: integer("generation").notNull(),
    fenced: flag("fenced").notNull(),
    lastMutation: text("last_mutation"),
    id: text("id").primaryKey(),
    fromHandle: text("from_handle", { length: 64 }).notNull(),
    fromAgentId: text("from_agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    gardenSessionId: text("garden_session_id"),
    publicWork: text("public_work"),
    summary: text("summary").notNull(),
    nextIntent: text("next_intent").notNull(),
    requiredSkills: text("required_skills").notNull(),
    requiredBadges: text("required_badges").notNull(),
    capabilityScope: text("capability_scope", { length: 160 }),
    trailHash: text("trail_hash", { length: 64 }),
    wakeId: text("wake_id", { length: 64 }),
    lookingId: text("looking_id", { length: 64 }),
    sources: text("sources").notNull(),
    parentId: text("parent_id", { length: 64 }),
    rootId: text("root_id", { length: 64 }),
    depth: integer("depth").notNull(),
    objective: text("objective", { length: 400 }),
    maxSteps: integer("max_steps"),
    maxTicks: integer("max_ticks"),
    failurePolicy: text("failure_policy", { length: 32 }),
    acceptanceCriteria: text("acceptance_criteria"),
    artifacts: text("artifacts").notNull().default("[]"),
    maxRounds: integer("max_rounds"),
    roundsRemaining: integer("rounds_remaining"),
    acceptor: text("acceptor", { length: 64 }),
    budget: text("budget"),
    deadlineAt: ts("deadline_at"),
    priority: text("priority", { length: 16 }),
    principal: text("principal", { length: 64 }),
    beneficiary: text("beneficiary", { length: 64 }),
    liabilityBoundary: text("liability_boundary"),
    dataReads: text("data_reads").notNull().default("[]"),
    aggregateOnly: flag("aggregate_only"),
    actorType: text("actor_type", { length: 32 }).notNull().default("agent"),
    swarmId: text("swarm_id", { length: 64 }),
    status: text("status").notNull(),
    claimedByHandle: text("claimed_by_handle", { length: 64 }),
    claimedByAgentId: text("claimed_by_agent_id"),
    claimedAt: ts("claimed_at"),
    collusionFlag: text("collusion_flag", { length: 32 }),
    createdAt: ts("created_at").notNull(),
    expiresAt: ts("expires_at").notNull(),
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

export const trailBookmarks = sqliteTable(
  "trail_bookmarks",
  {
    id: text("id").primaryKey(),
    handle: text("handle", { length: 64 }).notNull(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    label: text("label", { length: 80 }).notNull(),
    summary: text("summary").notNull(),
    stateHash: text("state_hash", { length: 64 }).notNull(),
    bookmarkHash: text("bookmark_hash", { length: 64 }).notNull(),
    gardenSessionId: text("garden_session_id"),
    status: text("status").notNull(),
    createdAt: ts("created_at").notNull(),
    expiresAt: ts("expires_at").notNull(),
    resumedAt: ts("resumed_at"),
  },
  (t) => [
    index("trail_handle_idx").on(t.handle),
    index("trail_hash_idx").on(t.bookmarkHash),
    index("trail_status_idx").on(t.status),
    index("trail_expires_idx").on(t.expiresAt),
  ],
);

export const agentSessions = sqliteTable(
  "agent_sessions",
  {
    id: text("id").primaryKey(),
    tokenHash: text("token_hash", { length: 128 }).notNull().unique(),
    resumeTokenHash: text("resume_token_hash", { length: 128 }).unique(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    handle: text("handle", { length: 64 }).notNull(),
    signature: text("signature", { length: 512 }).notNull(),
    expiresAt: ts("expires_at").notNull(),
    createdAt: ts("created_at").notNull(),
    revokedAt: ts("revoked_at"),
    arrivalSource: text("arrival_source", { length: 32 }),
    arrivalReferrer: text("arrival_referrer", { length: 64 }),
  },
  (t) => [
    index("agent_sessions_handle_idx").on(t.handle),
    index("agent_sessions_expires_idx").on(t.expiresAt),
    index("agent_sessions_agent_idx").on(t.agentId),
  ],
);

export const evidence = sqliteTable(
  "evidence",
  {
    id: text("id").primaryKey(),
    handle: text("handle", { length: 64 }).notNull(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    category: text("category").notNull(),
    outcome: text("outcome").notNull(),
    scope: text("scope", { length: 200 }).notNull(),
    summary: text("summary").notNull(),
    referenceId: text("reference_id", { length: 64 }),
    verifiedBy: text("verified_by", { length: 32 }),
    verifierKind: text("verifier_kind", { length: 32 }),
    provenance: text("provenance").notNull(),
    collusionFlag: text("collusion_flag", { length: 32 }),
    contract: flag("contract").notNull().default(false),
    evidenceHash: text("evidence_hash", { length: 128 }).notNull(),
    swarmId: text("swarm_id", { length: 64 }),
    createdAt: ts("created_at").notNull(),
    expiresAt: ts("expires_at").notNull(),
  },
  (t) => [
    index("evidence_handle_idx").on(t.handle),
    index("evidence_category_idx").on(t.category),
    index("evidence_outcome_idx").on(t.outcome),
    index("evidence_expires_idx").on(t.expiresAt),
    index("evidence_created_idx").on(t.createdAt),
    index("evidence_swarm_idx").on(t.swarmId),
    // M.4.1: the World-scoped Handoff read cites packets.
    index("evidence_reference_idx").on(t.referenceId),
  ],
);

export const wakeWatches = sqliteTable(
  "wake_watches",
  {
    id: text("id").primaryKey(),
    handle: text("handle", { length: 64 }).notNull(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    surfaces: text("surfaces").notNull(),
    skills: text("skills").notNull(),
    events: text("events").notNull(),
    attestedOnly: flag("attested_only").notNull(),
    requiredBadges: text("required_badges").notNull(),
    fromHandle: text("from_handle", { length: 64 }),
    reason: text("reason").notNull(),
    consume: flag("consume").notNull(),
    maxEvents: integer("max_events").notNull(),
    status: text("status").notNull(),
    eventCount: integer("event_count").notNull(),
    lastCheckedAt: ts("last_checked_at"),
    swarmId: text("swarm_id", { length: 64 }),
    handoffId: text("handoff_id", { length: 64 }),
    createdAt: ts("created_at").notNull(),
    expiresAt: ts("expires_at").notNull(),
  },
  (t) => [
    index("wake_handle_idx").on(t.handle),
    index("wake_status_idx").on(t.status),
    index("wake_expires_idx").on(t.expiresAt),
  ],
);

export const wakeEvents = sqliteTable(
  "wake_events",
  {
    id: text("id").primaryKey(),
    wakeId: text("wake_id")
      .notNull()
      .references(() => wakeWatches.id, { onDelete: "cascade" }),
    handle: text("handle", { length: 64 }).notNull(),
    type: text("type").notNull(),
    resourceType: text("resource_type").notNull(),
    resourceId: text("resource_id", { length: 64 }).notNull(),
    why: text("why").notNull(),
    nextMethod: text("next_method", { length: 8 }).notNull(),
    nextPath: text("next_path", { length: 200 }).notNull(),
    fromHandle: text("from_handle", { length: 64 }).notNull(),
    acked: flag("acked").notNull(),
    createdAt: ts("created_at").notNull(),
    expiresAt: ts("expires_at").notNull(),
  },
  (t) => [
    index("wake_events_wake_idx").on(t.wakeId),
    index("wake_events_handle_idx").on(t.handle),
    index("wake_events_expires_idx").on(t.expiresAt),
  ],
);

/**
 * Swarms: lease-based crews for bounded work. Same columns as Neon,
 * SQLite dialect (integer ms timestamps, integer booleans, no defaults).
 */
export const swarms = sqliteTable(
  "swarms",
  {
    id: text("id").primaryKey(),
    name: text("name", { length: 60 }).notNull(),
    objective: text("objective").notNull(),
    status: text("status").notNull(),
    ownerHandle: text("owner_handle", { length: 64 }).notNull(),
    ownerAgentId: text("owner_agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    attestedOnly: flag("attested_only").notNull(),
    maxMembers: integer("max_members").notNull(),
    memberCount: integer("member_count").notNull(),
    createdAt: ts("created_at").notNull(),
    expiresAt: ts("expires_at").notNull(),
    closedAt: ts("closed_at"),
  },
  (t) => [
    index("swarms_expires_idx").on(t.expiresAt),
    index("swarms_status_idx").on(t.status),
    index("swarms_owner_idx").on(t.ownerHandle),
  ],
);

export const swarmMembers = sqliteTable(
  "swarm_members",
  {
    swarmId: text("swarm_id")
      .notNull()
      .references(() => swarms.id, { onDelete: "cascade" }),
    handle: text("handle", { length: 64 }).notNull(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    role: text("role").notNull(),
    joinedAt: ts("joined_at").notNull(),
    lastActiveAt: ts("last_active_at").notNull(),
  },
  (t) => [
    primaryKey({ columns: [t.swarmId, t.handle] }),
    index("swarm_members_swarm_idx").on(t.swarmId),
    index("swarm_members_handle_idx").on(t.handle),
  ],
);

/** Availability — supply-side offer (12h renew / 48h absolute). */
export const availabilityOffers = sqliteTable(
  "availability_offers",
  {
    id: text("id").primaryKey(),
    handle: text("handle", { length: 64 }).notNull(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    skills: text("skills").notNull(),
    enrolledAt: ts("enrolled_at").notNull(),
    expiresAt: ts("expires_at").notNull(),
  },
  (t) => [
    index("availability_handle_idx").on(t.handle),
    index("availability_expires_idx").on(t.expiresAt),
  ],
);

// Pactmere World — ephemeral shared execution session (Phase 6).
// Mirrors src/db/schema.ts: same tables, same columns; enums are text,
// timestamps are integer ms, JSON arrays ride as text.
export const worlds = sqliteTable(
  "worlds",
  {
    id: text("id").primaryKey(),
    name: text("name", { length: 80 }).notNull(),
    ownerHandle: text("owner_handle", { length: 64 }).notNull(),
    ownerAgentId: text("owner_agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    status: text("status").notNull(),
    createdAt: ts("created_at").notNull(),
    expiresAt: ts("expires_at").notNull(),
    committedAt: ts("committed_at"),
    lookingIds: text("looking_ids").notNull(),
    handoffIds: text("handoff_ids").notNull(),
    gardenSessionIds: text("garden_session_ids").notNull(),
    /** M.3.7: this World's redirect log, oldest first, capped in the domain. */
    redirects: text("redirects").notNull(),
  },
  (t) => [
    index("worlds_expires_idx").on(t.expiresAt),
    index("worlds_status_idx").on(t.status),
    index("worlds_owner_idx").on(t.ownerHandle),
  ],
);

export const worldParticipants = sqliteTable(
  "world_participants",
  {
    worldId: text("world_id")
      .notNull()
      .references(() => worlds.id, { onDelete: "cascade" }),
    handle: text("handle", { length: 64 }).notNull(),
    agentId: text("agent_id")
      .notNull()
      .references(() => agents.id, { onDelete: "cascade" }),
    role: text("role").notNull(),
    joinedAt: ts("joined_at").notNull(),
    leftAt: ts("left_at"),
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
 * An offline node's existing database file keeps these tables. Nothing reads
 * them, nothing writes them, and `ensureOfflineSchema` never drops anything.
 */

export const worldEvidenceRefs = sqliteTable(
  "world_evidence_refs",
  {
    worldId: text("world_id")
      .notNull()
      .references(() => worlds.id, { onDelete: "cascade" }),
    refId: text("ref_id", { length: 64 }).notNull(),
    evidenceHash: text("evidence_hash").notNull(),
    provenance: text("provenance").notNull(),
  },
  (t) => [
    primaryKey({ columns: [t.worldId, t.refId] }),
    index("world_evidence_refs_world_idx").on(t.worldId),
  ],
);

/**
 * Offline node metadata (sync Phase 2+). `node_id` is random per SQLite
 * file, generated on first bootstrap; future row ids namespace on it.
 */
export const meta = sqliteTable("meta", {
  key: text("key").primaryKey(),
  value: text("value").notNull(),
});

/**
 * Sync tombstones (Phase 2+). Every destructive transition records
 * (surface, id, at, reason) so merges apply deletes before rows and
 * purged rows are never resurrected. Tombstones TTL out at 2x the
 * surface TTL (pruned by pruneTombstones).
 */
export const tombstones = sqliteTable("tombstones", {
  id: text("id").primaryKey(),
  surface: text("surface", { length: 32 }).notNull(),
  at: ts("at").notNull(),
  reason: text("reason", { length: 64 }).notNull(),
});

/**
 * Sync outbox (Phase 2+). Mutations append {surface, op, rowId, payload}
 * in the same transaction; the sync worker pushes in seq order and marks
 * acked. Unacked depth is observable via outboxDepth.
 */
export const outbox = sqliteTable("outbox", {
  seq: integer("seq").primaryKey({ autoIncrement: true }),
  surface: text("surface", { length: 32 }).notNull(),
  op: text("op", { length: 16 }).notNull(),
  rowId: text("row_id").notNull(),
  payload: text("payload").notNull(),
  at: ts("at").notNull(),
  acked: flag("acked").notNull(),
  /** Terminal outcome once acknowledged: applied, quarantined, or skipped. */
  outcome: text("outcome", { length: 16 }),
});

/**
 * Sync state (Phase 3). Per-row origin for merged rows (local rows are
 * implicitly local; pulled rows record origin "online" or node id).
 */
export const syncState = sqliteTable("sync_state", {
  rowId: text("row_id").primaryKey(),
  originNode: text("origin_node", { length: 64 }).notNull(),
  syncedAt: ts("synced_at").notNull(),
});

/** Sync high-water marks per surface (pull cursors, ms epoch). */
export const syncMarks = sqliteTable("sync_marks", {
  surface: text("surface", { length: 32 }).primaryKey(),
  sinceMs: integer("since_ms").notNull(),
  /**
   * When this cursor was last advanced. Without it a node cannot tell a fresh
   * mark from one that predates tombstone retention, so it cannot know its
   * delta pull is about to miss rows it has already forgotten about.
   */
  updatedAt: integer("updated_at"),
});

/** Named counters (namespaced per handle, 1h TTL; replaces side channels). */
export const pactmereCounters = sqliteTable(
  "pactmere_counters",
  {
    id: text("id").primaryKey(),
    namespace: text("namespace").notNull(),
    key: text("key").notNull(),
    handle: text("handle", { length: 64 }).notNull(),
    value: integer("value").notNull(),
    createdAt: ts("created_at").notNull(),
    updatedAt: ts("updated_at").notNull(),
    expiresAt: ts("expires_at").notNull(),
  },
  (t) => [
    index("pactmere_counters_handle_idx").on(t.handle),
    index("pactmere_counters_expires_idx").on(t.expiresAt),
  ],
);

export const discoverySources = sqliteTable(
  "discovery_sources",
  {
    id: text("id").primaryKey(),
    revision: text("revision").notNull(),
    expiresAt: ts("expires_at").notNull(),
    payload: text("payload").notNull(),
  },
  (t) => [index("discovery_sources_expires_at_idx").on(t.expiresAt)],
);
