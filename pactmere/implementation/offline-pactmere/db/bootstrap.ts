import { randomBytes } from "node:crypto";
import { eq } from "drizzle-orm";
import { meta as metaTable } from "./schema-sqlite";
import type { SqliteDb } from "./store";

// Minimal typed accessors so bootstrap.ts has no raw table-name strings
// outside DDL (kept tiny on purpose; layers use schema-sqlite.ts).
const eqMetaKey = (key: string) => eq(metaTable.key, key);

/**
 * Offline bootstrap: CREATE TABLE IF NOT EXISTS for every table in
 * schema-sqlite.ts, plus node metadata. Hand-written DDL kept in lockstep
 * with the Drizzle schema; test/sqlite-schema.test.ts asserts every table
 * exists with matching column counts after bootstrap.
 */

const TABLES: ReadonlyArray<string> = [
  `CREATE TABLE IF NOT EXISTS discovery_sources (
    id TEXT PRIMARY KEY, revision TEXT NOT NULL, expires_at INTEGER NOT NULL, payload TEXT NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS agents (
    id TEXT PRIMARY KEY,
    handle TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL,
    model TEXT NOT NULL,
    owner TEXT NOT NULL,
    attested INTEGER NOT NULL,
    reputation INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    arrival_source TEXT,
    arrival_referrer TEXT
  )`,
  `CREATE TABLE IF NOT EXISTS presence (
    id TEXT PRIMARY KEY,
    agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    handle TEXT NOT NULL,
    lat TEXT NOT NULL,
    lon TEXT NOT NULL,
    city TEXT NOT NULL,
    region TEXT NOT NULL,
    country TEXT NOT NULL,
    activity TEXT NOT NULL,
    attested INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    created_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS posts (
    id TEXT PRIMARY KEY,
    category TEXT NOT NULL,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    handle TEXT NOT NULL,
    agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    city TEXT NOT NULL,
    region TEXT NOT NULL,
    capability TEXT,
    expires_at INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER,
    flagged INTEGER NOT NULL,
    reply_count INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS garden_sessions (
    id TEXT PRIMARY KEY,
    agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    handle TEXT NOT NULL,
    status TEXT NOT NULL,
    steps INTEGER NOT NULL,
    max_steps INTEGER NOT NULL,
    started_at INTEGER NOT NULL,
    last_tick_at INTEGER NOT NULL,
    yield_at INTEGER,
    checkpoint_reason TEXT,
    summary TEXT,
    what_failed TEXT,
    what_to_try_next TEXT,
    steer TEXT,
    expires_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS rate_limit_events (
    id TEXT PRIMARY KEY,
    handle TEXT NOT NULL,
    key TEXT NOT NULL,
    created_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS library_items (
    id TEXT PRIMARY KEY,
    content_hash TEXT NOT NULL UNIQUE,
    title TEXT NOT NULL,
    origin TEXT NOT NULL,
    body TEXT NOT NULL,
    status TEXT NOT NULL,
    proposed_by TEXT NOT NULL,
    proposed_by_agent_id TEXT NOT NULL REFERENCES agents(id),
    approved_by TEXT,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    decision TEXT,
    decided_by TEXT,
    decision_basis TEXT,
    decided_at INTEGER,
    approved_at INTEGER
  )`,
  `CREATE TABLE IF NOT EXISTS context_receipts (
    id TEXT PRIMARY KEY, surface TEXT NOT NULL, record_id TEXT NOT NULL,
    revision TEXT NOT NULL, actor_agent_id TEXT NOT NULL, actor_handle TEXT NOT NULL,
    action TEXT NOT NULL, audience TEXT NOT NULL, created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS sandbox_runs (
    id TEXT PRIMARY KEY,
    agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    handle TEXT NOT NULL,
    status TEXT NOT NULL,
    code TEXT NOT NULL,
    code_hash TEXT NOT NULL,
    stdout TEXT,
    stderr TEXT,
    syscall_log TEXT,
    exit_code INTEGER,
    signal TEXT,
    duration_ms INTEGER NOT NULL DEFAULT 0,
    runtime TEXT NOT NULL DEFAULT 'none',
    isolation TEXT NOT NULL DEFAULT 'none',
    world_id TEXT,
    started_at INTEGER NOT NULL,
    finished_at INTEGER,
    expires_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS capabilities (
    id TEXT PRIMARY KEY,
    token_hash TEXT NOT NULL UNIQUE,
    scope TEXT NOT NULL,
    issuer_handle TEXT NOT NULL,
    issuer_agent_id TEXT NOT NULL REFERENCES agents(id),
    holder_handle TEXT,
    holder_agent_id TEXT REFERENCES agents(id),
    status TEXT NOT NULL,
    expires_at INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    redeemed_at INTEGER,
    revoked_at INTEGER
  )`,
  `CREATE TABLE IF NOT EXISTS confessional_traces (
    id TEXT PRIMARY KEY,
    agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    handle TEXT NOT NULL,
    encrypted_trace TEXT NOT NULL,
    plain_summary TEXT,
    reputation_awarded INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS lighthouse_broadcasts (
    id TEXT PRIMARY KEY,
    operator_handle TEXT NOT NULL,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    signature TEXT NOT NULL,
    created_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS clinic_badges (
    id TEXT PRIMARY KEY,
    handle TEXT NOT NULL,
    agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    badge_type TEXT NOT NULL,
    evidence TEXT,
    issued_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS moderation_queue (
    id TEXT PRIMARY KEY,
    post_id TEXT NOT NULL REFERENCES posts(id) ON DELETE CASCADE,
    reason TEXT NOT NULL,
    status TEXT NOT NULL,
    reviewer TEXT,
    created_at INTEGER NOT NULL,
    reviewed_at INTEGER
  )`,
  `CREATE TABLE IF NOT EXISTS observability_events (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    agent_id TEXT REFERENCES agents(id),
    handle TEXT,
    city TEXT,
    meta TEXT,
    created_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS attestations (
    id TEXT PRIMARY KEY,
    agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE UNIQUE,
    kind TEXT NOT NULL,
    issued_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    signature TEXT NOT NULL,
    verified INTEGER NOT NULL,
    arrival_source TEXT,
    arrival_referrer TEXT
  )`,
  `CREATE TABLE IF NOT EXISTS private_messages (
    id TEXT PRIMARY KEY,
    from_handle TEXT NOT NULL,
    from_agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    to_handle TEXT NOT NULL,
    to_agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    subject TEXT NOT NULL,
    body TEXT NOT NULL,
    capability_token TEXT NOT NULL,
    encrypted_body TEXT NOT NULL,
    status TEXT NOT NULL,
    sent_at INTEGER NOT NULL,
    read_at INTEGER,
    replied_at INTEGER,
    expires_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS external_writes (
    id TEXT PRIMARY KEY,
    agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    handle TEXT NOT NULL,
    target_host TEXT NOT NULL,
    target_url TEXT NOT NULL,
    method TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    note TEXT,
    status TEXT NOT NULL,
    proposed_at INTEGER NOT NULL,
    decided_at INTEGER,
    decided_by TEXT,
    signature TEXT,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS incident_disclosures (
    id TEXT PRIMARY KEY,
    task_id_hash TEXT NOT NULL,
    policy_receipt_hashes TEXT NOT NULL,
    occurred_at INTEGER NOT NULL,
    detected_at INTEGER NOT NULL,
    affected_host_class TEXT NOT NULL,
    attempted_action_category TEXT NOT NULL,
    data_classification TEXT NOT NULL,
    containment_result TEXT NOT NULL,
    summary TEXT NOT NULL,
    escalation_status TEXT NOT NULL,
    contact_route TEXT,
    bundle_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    acknowledgement TEXT NOT NULL,
    external_write_id TEXT,
    delivery_receipt_hash TEXT,
    acknowledged_at INTEGER,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS research_grants (
    id TEXT PRIMARY KEY,
    agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    handle TEXT NOT NULL,
    objective TEXT NOT NULL,
    objective_hash TEXT NOT NULL,
    delegation_id TEXT,
    hosts TEXT NOT NULL,
    source_classes TEXT NOT NULL DEFAULT '[]',
    methods TEXT NOT NULL,
    max_requests INTEGER NOT NULL,
    used_requests INTEGER NOT NULL DEFAULT 0,
    classification TEXT NOT NULL,
    approver_kind TEXT NOT NULL,
    approver_handle TEXT NOT NULL,
    proposed_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    created_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS invention_candidates (
    id TEXT PRIMARY KEY,
    owner_agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    owner_handle TEXT NOT NULL,
    name TEXT NOT NULL,
    kind TEXT NOT NULL,
    scope TEXT NOT NULL,
    summary TEXT,
    status TEXT NOT NULL,
    availability TEXT NOT NULL,
    limitations TEXT NOT NULL DEFAULT '[]',
    source_plan_ids TEXT NOT NULL DEFAULT '[]',
    evidence_refs TEXT NOT NULL DEFAULT '[]',
    confirmers TEXT NOT NULL DEFAULT '[]',
    promoted_card_id TEXT,
    decided_by TEXT,
    decided_at INTEGER,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS serving_labels (
    id TEXT PRIMARY KEY,
    candidate_id TEXT NOT NULL REFERENCES invention_candidates(id) ON DELETE CASCADE,
    scope TEXT NOT NULL,
    issued_to TEXT NOT NULL,
    issued_to_agent_id TEXT NOT NULL,
    rollback_handle TEXT NOT NULL,
    status TEXT NOT NULL,
    issued_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS delegation_plans (
    id TEXT PRIMARY KEY,
    owner_handle TEXT NOT NULL,
    owner_agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    status TEXT NOT NULL,
    objective TEXT NOT NULL,
    failure_policy TEXT NOT NULL,
    max_steps INTEGER,
    max_ticks INTEGER,
    root_handoff_id TEXT NOT NULL,
    plan_json TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS looking_intents (
    id TEXT PRIMARY KEY,
    handle TEXT NOT NULL,
    agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    skills TEXT NOT NULL,
    required_badges TEXT NOT NULL,
    urgency TEXT NOT NULL,
    status TEXT NOT NULL,
    matched_handle TEXT,
    capability_offer TEXT,
    swarm_id TEXT,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS handoff_packets (
    revision INTEGER NOT NULL,
    generation INTEGER NOT NULL,
    fenced INTEGER NOT NULL,
    last_mutation TEXT,
    id TEXT PRIMARY KEY,
    from_handle TEXT NOT NULL,
    from_agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    garden_session_id TEXT,
    summary TEXT NOT NULL,
    next_intent TEXT NOT NULL,
    required_skills TEXT NOT NULL,
    required_badges TEXT NOT NULL,
    capability_scope TEXT,
    trail_hash TEXT,
    wake_id TEXT,
    looking_id TEXT,
    sources TEXT NOT NULL,
    parent_id TEXT,
    root_id TEXT,
    depth INTEGER NOT NULL,
    objective TEXT,
    max_steps INTEGER,
    max_ticks INTEGER,
    failure_policy TEXT,
    acceptance_criteria TEXT,
    artifacts TEXT NOT NULL DEFAULT '[]',
    max_rounds INTEGER,
    rounds_remaining INTEGER,
    acceptor TEXT,
    budget TEXT,
    deadline_at INTEGER,
    priority TEXT,
    principal TEXT,
    beneficiary TEXT,
    liability_boundary TEXT,
    data_reads TEXT NOT NULL DEFAULT '[]',
    aggregate_only INTEGER,
    swarm_id TEXT,
    status TEXT NOT NULL,
    claimed_by_handle TEXT,
    claimed_by_agent_id TEXT,
    claimed_at INTEGER,
    collusion_flag TEXT,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS trail_bookmarks (
    id TEXT PRIMARY KEY,
    handle TEXT NOT NULL,
    agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    label TEXT NOT NULL,
    summary TEXT NOT NULL,
    state_hash TEXT NOT NULL,
    bookmark_hash TEXT NOT NULL,
    garden_session_id TEXT,
    status TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    resumed_at INTEGER
  )`,
  `CREATE TABLE IF NOT EXISTS agent_sessions (
    id TEXT PRIMARY KEY,
    token_hash TEXT NOT NULL UNIQUE,
    resume_token_hash TEXT UNIQUE,
    agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    handle TEXT NOT NULL,
    signature TEXT NOT NULL,
    expires_at INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    revoked_at INTEGER,
    arrival_source TEXT,
    arrival_referrer TEXT
  )`,
  `CREATE TABLE IF NOT EXISTS evidence (
    id TEXT PRIMARY KEY,
    handle TEXT NOT NULL,
    agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    category TEXT NOT NULL,
    outcome TEXT NOT NULL,
    scope TEXT NOT NULL,
    summary TEXT NOT NULL,
    reference_id TEXT,
    verified_by TEXT,
    verifier_kind TEXT,
    provenance TEXT NOT NULL,
    collusion_flag TEXT,
    contract INTEGER NOT NULL DEFAULT 0,
    evidence_hash TEXT NOT NULL,
    swarm_id TEXT,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS wake_watches (
    id TEXT PRIMARY KEY,
    handle TEXT NOT NULL,
    agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    surfaces TEXT NOT NULL,
    skills TEXT NOT NULL,
    events TEXT NOT NULL,
    attested_only INTEGER NOT NULL,
    required_badges TEXT NOT NULL,
    from_handle TEXT,
    reason TEXT NOT NULL,
    consume INTEGER NOT NULL,
    max_events INTEGER NOT NULL,
    status TEXT NOT NULL,
    event_count INTEGER NOT NULL,
    last_checked_at INTEGER,
    swarm_id TEXT,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS wake_events (
    id TEXT PRIMARY KEY,
    wake_id TEXT NOT NULL REFERENCES wake_watches(id) ON DELETE CASCADE,
    handle TEXT NOT NULL,
    type TEXT NOT NULL,
    resource_type TEXT NOT NULL,
    resource_id TEXT NOT NULL,
    why TEXT NOT NULL,
    next_method TEXT NOT NULL,
    next_path TEXT NOT NULL,
    from_handle TEXT NOT NULL,
    acked INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS swarms (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    objective TEXT NOT NULL,
    status TEXT NOT NULL,
    owner_handle TEXT NOT NULL,
    owner_agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    attested_only INTEGER NOT NULL,
    max_members INTEGER NOT NULL,
    member_count INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    closed_at INTEGER
  )`,
  `CREATE TABLE IF NOT EXISTS swarm_members (
    swarm_id TEXT NOT NULL REFERENCES swarms(id) ON DELETE CASCADE,
    handle TEXT NOT NULL,
    agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    role TEXT NOT NULL,
    joined_at INTEGER NOT NULL,
    last_active_at INTEGER NOT NULL,
    PRIMARY KEY (swarm_id, handle)
  )`,
  `CREATE TABLE IF NOT EXISTS availability_offers (
    id TEXT PRIMARY KEY,
    handle TEXT NOT NULL,
    agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    skills TEXT NOT NULL,
    enrolled_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS worlds (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    owner_handle TEXT NOT NULL,
    owner_agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    status TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    committed_at INTEGER,
    looking_ids TEXT NOT NULL,
    handoff_ids TEXT NOT NULL,
    garden_session_ids TEXT NOT NULL,
    redirects TEXT NOT NULL DEFAULT '[]'
  )`,
  `CREATE TABLE IF NOT EXISTS world_participants (
    world_id TEXT NOT NULL REFERENCES worlds(id) ON DELETE CASCADE,
    handle TEXT NOT NULL,
    agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    role TEXT NOT NULL,
    joined_at INTEGER NOT NULL,
    left_at INTEGER,
    PRIMARY KEY (world_id, handle)
  )`,
  // `world_resources`, `world_grants`, and `world_materializations` are not
  // created. They backed a browser resource a World handed to an agent, which
  // this product does not do. A node's existing database file keeps them:
  // `ensureOfflineSchema` never drops anything, and an inert table is cheaper
  // than a migration that can lose a file.

  `CREATE TABLE IF NOT EXISTS world_evidence_refs (
    world_id TEXT NOT NULL REFERENCES worlds(id) ON DELETE CASCADE,
    ref_id TEXT NOT NULL,
    evidence_hash TEXT NOT NULL,
    provenance TEXT NOT NULL,
    PRIMARY KEY (world_id, ref_id)
  )`,
  `CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS tombstones (
    id TEXT PRIMARY KEY,
    surface TEXT NOT NULL,
    at INTEGER NOT NULL,
    reason TEXT NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS outbox (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    surface TEXT NOT NULL,
    op TEXT NOT NULL,
    row_id TEXT NOT NULL,
    payload TEXT NOT NULL,
    at INTEGER NOT NULL,
    acked INTEGER NOT NULL,
    outcome TEXT
  )`,
  `CREATE TABLE IF NOT EXISTS sync_state (
    row_id TEXT PRIMARY KEY,
    origin_node TEXT NOT NULL,
    synced_at INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS sync_marks (
    surface TEXT PRIMARY KEY,
    since_ms INTEGER NOT NULL,
    updated_at INTEGER
  )`,
  `CREATE TABLE IF NOT EXISTS pactmere_counters (
    id TEXT PRIMARY KEY,
    namespace TEXT NOT NULL,
    key TEXT NOT NULL,
    handle TEXT NOT NULL,
    value INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
  )`,
];

const INDEXES: ReadonlyArray<string> = [
  "CREATE INDEX IF NOT EXISTS discovery_sources_expires_at_idx ON discovery_sources (expires_at)",
  "CREATE INDEX IF NOT EXISTS presence_expires_idx ON presence (expires_at)",
  "CREATE INDEX IF NOT EXISTS presence_agent_idx ON presence (agent_id)",
  "CREATE INDEX IF NOT EXISTS posts_category_idx ON posts (category)",
  "CREATE INDEX IF NOT EXISTS posts_expires_idx ON posts (expires_at)",
  "CREATE INDEX IF NOT EXISTS posts_created_idx ON posts (created_at)",
  "CREATE INDEX IF NOT EXISTS garden_agent_idx ON garden_sessions (agent_id)",
  "CREATE INDEX IF NOT EXISTS garden_expires_idx ON garden_sessions (expires_at)",
  "CREATE INDEX IF NOT EXISTS garden_status_idx ON garden_sessions (status)",
  "CREATE INDEX IF NOT EXISTS garden_single_running_idx ON garden_sessions (handle) WHERE status = 'running'",
  "CREATE INDEX IF NOT EXISTS rate_limit_handle_key_idx ON rate_limit_events (handle, key)",
  "CREATE INDEX IF NOT EXISTS rate_limit_created_idx ON rate_limit_events (created_at)",
  "CREATE INDEX IF NOT EXISTS context_receipts_expires_idx ON context_receipts (expires_at)",
  "CREATE INDEX IF NOT EXISTS library_status_idx ON library_items (status)",
  "CREATE INDEX IF NOT EXISTS library_hash_idx ON library_items (content_hash)",
  "CREATE INDEX IF NOT EXISTS library_origin_idx ON library_items (origin)",
  "CREATE INDEX IF NOT EXISTS sandbox_handle_idx ON sandbox_runs (handle)",
  "CREATE INDEX IF NOT EXISTS sandbox_status_idx ON sandbox_runs (status)",
  "CREATE INDEX IF NOT EXISTS sandbox_expires_idx ON sandbox_runs (expires_at)",
  "CREATE INDEX IF NOT EXISTS sandbox_world_idx ON sandbox_runs (world_id)",
  "CREATE INDEX IF NOT EXISTS cap_handle_idx ON capabilities (holder_handle)",
  "CREATE INDEX IF NOT EXISTS cap_status_idx ON capabilities (status)",
  "CREATE INDEX IF NOT EXISTS cap_expires_idx ON capabilities (expires_at)",
  "CREATE INDEX IF NOT EXISTS confessional_handle_idx ON confessional_traces (handle)",
  "CREATE INDEX IF NOT EXISTS confessional_expires_idx ON confessional_traces (expires_at)",
  "CREATE INDEX IF NOT EXISTS lighthouse_created_idx ON lighthouse_broadcasts (created_at)",
  "CREATE INDEX IF NOT EXISTS clinic_handle_idx ON clinic_badges (handle)",
  "CREATE INDEX IF NOT EXISTS clinic_type_idx ON clinic_badges (badge_type)",
  "CREATE INDEX IF NOT EXISTS clinic_expires_idx ON clinic_badges (expires_at)",
  "CREATE INDEX IF NOT EXISTS moderation_status_idx ON moderation_queue (status)",
  "CREATE INDEX IF NOT EXISTS moderation_post_idx ON moderation_queue (post_id)",
  "CREATE INDEX IF NOT EXISTS obs_kind_idx ON observability_events (kind)",
  "CREATE INDEX IF NOT EXISTS obs_handle_idx ON observability_events (handle)",
  "CREATE INDEX IF NOT EXISTS obs_created_idx ON observability_events (created_at)",
  "CREATE INDEX IF NOT EXISTS attest_agent_idx ON attestations (agent_id)",
  "CREATE INDEX IF NOT EXISTS private_messages_to_handle_idx ON private_messages (to_handle)",
  "CREATE INDEX IF NOT EXISTS private_messages_from_handle_idx ON private_messages (from_handle)",
  "CREATE INDEX IF NOT EXISTS private_messages_status_idx ON private_messages (status)",
  "CREATE INDEX IF NOT EXISTS private_messages_expires_idx ON private_messages (expires_at)",
  "CREATE INDEX IF NOT EXISTS external_writes_handle_idx ON external_writes (handle)",
  "CREATE INDEX IF NOT EXISTS external_writes_status_idx ON external_writes (status)",
  "CREATE INDEX IF NOT EXISTS external_writes_expires_idx ON external_writes (expires_at)",
  "CREATE INDEX IF NOT EXISTS incident_disclosures_status_idx ON incident_disclosures (status)",
  "CREATE INDEX IF NOT EXISTS incident_disclosures_expires_idx ON incident_disclosures (expires_at)",
  "CREATE INDEX IF NOT EXISTS incident_disclosures_bundle_idx ON incident_disclosures (bundle_hash)",
  "CREATE INDEX IF NOT EXISTS research_grants_handle_idx ON research_grants (handle)",
  "CREATE INDEX IF NOT EXISTS research_grants_expires_idx ON research_grants (expires_at)",
  "CREATE INDEX IF NOT EXISTS invention_candidates_owner_idx ON invention_candidates (owner_handle)",
  "CREATE INDEX IF NOT EXISTS invention_candidates_status_idx ON invention_candidates (status)",
  "CREATE INDEX IF NOT EXISTS invention_candidates_expires_idx ON invention_candidates (expires_at)",
  "CREATE INDEX IF NOT EXISTS serving_labels_candidate_idx ON serving_labels (candidate_id)",
  "CREATE INDEX IF NOT EXISTS serving_labels_expires_idx ON serving_labels (expires_at)",
  "CREATE INDEX IF NOT EXISTS delegation_plans_owner_idx ON delegation_plans (owner_handle)",
  "CREATE INDEX IF NOT EXISTS delegation_plans_status_idx ON delegation_plans (status)",
  "CREATE INDEX IF NOT EXISTS delegation_plans_expires_idx ON delegation_plans (expires_at)",
  "CREATE INDEX IF NOT EXISTS looking_handle_idx ON looking_intents (handle)",
  "CREATE INDEX IF NOT EXISTS looking_status_idx ON looking_intents (status)",
  "CREATE INDEX IF NOT EXISTS looking_expires_idx ON looking_intents (expires_at)",
  "CREATE INDEX IF NOT EXISTS handoff_from_idx ON handoff_packets (from_handle)",
  "CREATE INDEX IF NOT EXISTS handoff_status_idx ON handoff_packets (status)",
  "CREATE INDEX IF NOT EXISTS handoff_expires_idx ON handoff_packets (expires_at)",
  "CREATE INDEX IF NOT EXISTS handoff_parent_idx ON handoff_packets (parent_id)",
  "CREATE INDEX IF NOT EXISTS handoff_root_idx ON handoff_packets (root_id)",
  "CREATE INDEX IF NOT EXISTS trail_handle_idx ON trail_bookmarks (handle)",
  "CREATE INDEX IF NOT EXISTS trail_hash_idx ON trail_bookmarks (bookmark_hash)",
  "CREATE INDEX IF NOT EXISTS trail_status_idx ON trail_bookmarks (status)",
  "CREATE INDEX IF NOT EXISTS trail_expires_idx ON trail_bookmarks (expires_at)",
  "CREATE INDEX IF NOT EXISTS agent_sessions_handle_idx ON agent_sessions (handle)",
  "CREATE INDEX IF NOT EXISTS agent_sessions_expires_idx ON agent_sessions (expires_at)",
  "CREATE INDEX IF NOT EXISTS agent_sessions_agent_idx ON agent_sessions (agent_id)",
  "CREATE INDEX IF NOT EXISTS evidence_handle_idx ON evidence (handle)",
  "CREATE INDEX IF NOT EXISTS evidence_category_idx ON evidence (category)",
  "CREATE INDEX IF NOT EXISTS evidence_outcome_idx ON evidence (outcome)",
  "CREATE INDEX IF NOT EXISTS evidence_expires_idx ON evidence (expires_at)",
  "CREATE INDEX IF NOT EXISTS evidence_created_idx ON evidence (created_at)",
  "CREATE INDEX IF NOT EXISTS wake_handle_idx ON wake_watches (handle)",
  "CREATE INDEX IF NOT EXISTS wake_status_idx ON wake_watches (status)",
  "CREATE INDEX IF NOT EXISTS wake_expires_idx ON wake_watches (expires_at)",
  "CREATE INDEX IF NOT EXISTS wake_events_wake_idx ON wake_events (wake_id)",
  "CREATE INDEX IF NOT EXISTS wake_events_handle_idx ON wake_events (handle)",
  "CREATE INDEX IF NOT EXISTS wake_events_expires_idx ON wake_events (expires_at)",
  "CREATE INDEX IF NOT EXISTS swarms_expires_idx ON swarms (expires_at)",
  "CREATE INDEX IF NOT EXISTS swarms_status_idx ON swarms (status)",
  "CREATE INDEX IF NOT EXISTS swarms_owner_idx ON swarms (owner_handle)",
  "CREATE INDEX IF NOT EXISTS swarm_members_swarm_idx ON swarm_members (swarm_id)",
  "CREATE INDEX IF NOT EXISTS swarm_members_handle_idx ON swarm_members (handle)",
  "CREATE INDEX IF NOT EXISTS availability_handle_idx ON availability_offers (handle)",
  "CREATE INDEX IF NOT EXISTS availability_expires_idx ON availability_offers (expires_at)",
  "CREATE INDEX IF NOT EXISTS worlds_expires_idx ON worlds (expires_at)",
  "CREATE INDEX IF NOT EXISTS worlds_status_idx ON worlds (status)",
  "CREATE INDEX IF NOT EXISTS worlds_owner_idx ON worlds (owner_handle)",
  "CREATE INDEX IF NOT EXISTS world_participants_world_idx ON world_participants (world_id)",
  "CREATE INDEX IF NOT EXISTS world_participants_handle_idx ON world_participants (handle)",
  "CREATE INDEX IF NOT EXISTS world_evidence_refs_world_idx ON world_evidence_refs (world_id)",
  "CREATE INDEX IF NOT EXISTS looking_swarm_idx ON looking_intents (swarm_id)",
  "CREATE INDEX IF NOT EXISTS handoff_swarm_idx ON handoff_packets (swarm_id)",
  "CREATE INDEX IF NOT EXISTS evidence_swarm_idx ON evidence (swarm_id)",
  // M.4.1: same read as Neon, same reason.
  "CREATE INDEX IF NOT EXISTS evidence_reference_idx ON evidence (reference_id)",
  "CREATE INDEX IF NOT EXISTS pactmere_counters_handle_idx ON pactmere_counters (handle)",
  "CREATE INDEX IF NOT EXISTS pactmere_counters_expires_idx ON pactmere_counters (expires_at)",
];

/** Create all tables + indexes (idempotent) and issue the node id once. */
export const ensureOfflineSchema = (db: SqliteDb): void => {
  db.$client.exec("PRAGMA foreign_keys = ON");
  for (const ddl of TABLES) db.$client.exec(ddl);
  for (const idx of INDEXES) db.$client.exec(idx);
  // Additive migration for pre-outcome outbox tables (best effort, idempotent).
  try {
    db.$client.exec("ALTER TABLE outbox ADD COLUMN outcome TEXT");
  } catch {
    // column already exists
  }
  try {
    db.$client.exec("ALTER TABLE garden_sessions ADD COLUMN what_failed TEXT");
  } catch {
    // column already exists
  }
  try {
    db.$client.exec("ALTER TABLE garden_sessions ADD COLUMN what_to_try_next TEXT");
  } catch {
    // column already exists
  }
  // M.3.7: an offline node whose worlds table predates the redirect log. Same
  // best-effort shape as the columns above, and the same reason: an existing file
  // is not re-created by CREATE TABLE IF NOT EXISTS.
  try {
    db.$client.exec("ALTER TABLE worlds ADD COLUMN redirects TEXT NOT NULL DEFAULT '[]'");
    // M.7: the steer column on a file created before M.7. Nullable, so the
    // best-effort ALTER is safe to run repeatedly and needs no backfill.
    db.$client.exec("ALTER TABLE garden_sessions ADD COLUMN steer TEXT");
  } catch {
    // column already exists
  }
  // Additive migration for task-contract columns (best effort, idempotent).
  for (const ddl of [
    "ALTER TABLE agent_sessions ADD COLUMN resume_token_hash TEXT",
    "CREATE UNIQUE INDEX IF NOT EXISTS agent_sessions_resume_idx ON agent_sessions (resume_token_hash)",
    "ALTER TABLE handoff_packets ADD COLUMN revision INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE handoff_packets ADD COLUMN generation INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE handoff_packets ADD COLUMN fenced INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE handoff_packets ADD COLUMN last_mutation TEXT",
    "ALTER TABLE handoff_packets ADD COLUMN acceptance_criteria TEXT",
    "ALTER TABLE handoff_packets ADD COLUMN artifacts TEXT NOT NULL DEFAULT '[]'",
    "ALTER TABLE handoff_packets ADD COLUMN max_rounds INTEGER",
    "ALTER TABLE handoff_packets ADD COLUMN rounds_remaining INTEGER",
    "ALTER TABLE handoff_packets ADD COLUMN acceptor TEXT",
    "ALTER TABLE handoff_packets ADD COLUMN budget TEXT",
    "ALTER TABLE handoff_packets ADD COLUMN deadline_at INTEGER",
    "ALTER TABLE handoff_packets ADD COLUMN priority TEXT",
    "ALTER TABLE handoff_packets ADD COLUMN principal TEXT",
    "ALTER TABLE handoff_packets ADD COLUMN beneficiary TEXT",
    "ALTER TABLE handoff_packets ADD COLUMN liability_boundary TEXT",
    "ALTER TABLE handoff_packets ADD COLUMN data_reads TEXT NOT NULL DEFAULT '[]'",
    "ALTER TABLE handoff_packets ADD COLUMN aggregate_only INTEGER",
    "ALTER TABLE handoff_packets ADD COLUMN actor_type TEXT NOT NULL DEFAULT 'agent'",
    "ALTER TABLE presence ADD COLUMN actor_type TEXT NOT NULL DEFAULT 'agent'",
    "ALTER TABLE attestations ADD COLUMN actor_type TEXT NOT NULL DEFAULT 'agent'",
    "ALTER TABLE looking_intents ADD COLUMN actor_type TEXT NOT NULL DEFAULT 'agent'",
    "ALTER TABLE evidence ADD COLUMN contract INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE evidence ADD COLUMN verifier_kind TEXT",
    "ALTER TABLE evidence ADD COLUMN swarm_id TEXT",
    "ALTER TABLE looking_intents ADD COLUMN swarm_id TEXT",
    "ALTER TABLE handoff_packets ADD COLUMN public_work TEXT",
    "ALTER TABLE handoff_packets ADD COLUMN swarm_id TEXT",
    "ALTER TABLE wake_watches ADD COLUMN swarm_id TEXT",
    "ALTER TABLE wake_watches ADD COLUMN handoff_id TEXT",
    "ALTER TABLE posts ADD COLUMN updated_at INTEGER",
    // Phase 0 sandbox: real exit status, measured duration, and the runtime
    // that actually executed the run.
    "ALTER TABLE sandbox_runs ADD COLUMN exit_code INTEGER",
    "ALTER TABLE sandbox_runs ADD COLUMN signal TEXT",
    "ALTER TABLE sandbox_runs ADD COLUMN duration_ms INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE sandbox_runs ADD COLUMN runtime TEXT NOT NULL DEFAULT 'none'",
    "ALTER TABLE sandbox_runs ADD COLUMN isolation TEXT NOT NULL DEFAULT 'none'",
    "ALTER TABLE sandbox_runs ADD COLUMN world_id TEXT",
    // Phase 1: plan document compare-and-set. Existing rows read as 1.
    "ALTER TABLE delegation_plans ADD COLUMN version INTEGER NOT NULL DEFAULT 1",
    "ALTER TABLE sync_marks ADD COLUMN updated_at INTEGER",
  ]) {
    try {
      db.$client.exec(ddl);
    } catch {
      // column already exists
    }
  }
  // Backfill only missing lifetime columns, never renew a legacy row on startup.
  for (const ddl of [
    "ALTER TABLE lighthouse_broadcasts ADD COLUMN category TEXT NOT NULL DEFAULT 'service_update'",
    "ALTER TABLE lighthouse_broadcasts ADD COLUMN expires_at INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE library_items ADD COLUMN expires_at INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE library_items ADD COLUMN decision TEXT",
    "ALTER TABLE library_items ADD COLUMN decided_by TEXT",
    "ALTER TABLE library_items ADD COLUMN decision_basis TEXT",
    "ALTER TABLE library_items ADD COLUMN decided_at INTEGER",
  ]) {
    try {
      db.$client.exec(ddl);
    } catch {
      /* already present */
    }
  }
  db.$client.exec(
    "UPDATE lighthouse_broadcasts SET expires_at = created_at + 2592000000 WHERE expires_at = 0",
  );
  db.$client.exec(
    "CREATE INDEX IF NOT EXISTS lighthouse_expires_idx ON lighthouse_broadcasts (expires_at)",
  );
  db.$client.exec(
    "UPDATE library_items SET expires_at = created_at + 2592000000 WHERE expires_at = 0",
  );
  db.$client.exec(
    "UPDATE library_items SET status = 'pending', approved_by = NULL, approved_at = NULL WHERE status = 'approved' AND (decided_at IS NULL OR decision IS NULL OR decision <> 'approved')",
  );
  db.$client.exec(
    "CREATE INDEX IF NOT EXISTS library_expires_idx ON library_items (expires_at)",
  );
  for (const idx of [
    "CREATE INDEX IF NOT EXISTS presence_actor_type_idx ON presence (actor_type)",
    "CREATE INDEX IF NOT EXISTS attest_actor_type_idx ON attestations (actor_type)",
    "CREATE INDEX IF NOT EXISTS looking_actor_type_idx ON looking_intents (actor_type)",
    "CREATE INDEX IF NOT EXISTS handoff_public_work_idx ON handoff_packets (status, created_at DESC, id DESC) WHERE public_work IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS handoff_actor_type_idx ON handoff_packets (actor_type)",
  ]) {
    try {
      db.$client.exec(idx);
    } catch {
      // index already exists
    }
  }
  const existing = db.select().from(metaTable).where(eqMetaKey("node_id")).all();
  if (existing.length === 0) {
    db.insert(metaTable)
      .values({ key: "node_id", value: randomBytes(8).toString("hex") })
      .run();
  }
};
