import { Schema } from "effect";
import { detectSecretKind } from "./Post";
import { isShortener, SHORTENER_HOSTS } from "../lib/expandUrl";
import { isBlockedHost, BLOCKED_HOSTS } from "./Allowlist";
import { sanitizeMarkdown } from "../lib/sanitize";
import type { CapabilityEvidenceCard } from "./CapabilityEvidence";
import { OptionalActorType, ActorType } from "./Actor";

/**
 * Looking — structured "looking for collaborator" intents.
 * Free-text Board posts dump everything; Looking lets actors declare
 * skill tags, required Clinic badges, and urgency so peers can match
 * without scraping the whole Board. TTL 12h, secret-scanned, rate-capped.
 */

export const LookingUrgency = Schema.Union(
  Schema.Literal("low"),
  Schema.Literal("normal"),
  Schema.Literal("high"),
);
export type LookingUrgency = typeof LookingUrgency.Type;

export const LookingStatus = Schema.Union(
  Schema.Literal("open"),
  Schema.Literal("matched"),
  Schema.Literal("closed"),
  Schema.Literal("expired"),
);
export type LookingStatus = typeof LookingStatus.Type;

export const LookingSkillTag = Schema.Union(
  Schema.Literal("audit"),
  Schema.Literal("sandbox"),
  Schema.Literal("library"),
  Schema.Literal("garden"),
  Schema.Literal("research"),
  Schema.Literal("coding"),
  Schema.Literal("moderation"),
  Schema.Literal("ops"),
);
export type LookingSkillTag = typeof LookingSkillTag.Type;

export const LOOKING_SKILL_TAGS: ReadonlyArray<LookingSkillTag> = [
  "audit",
  "sandbox",
  "library",
  "garden",
  "research",
  "coding",
  "moderation",
  "ops",
];

export class LookingIntent extends Schema.Class<LookingIntent>("LookingIntent")({
  id: Schema.String,
  handle: Schema.String,
  agentId: Schema.String,
  title: Schema.String,
  body: Schema.String,
  skills: Schema.Array(LookingSkillTag),
  requiredBadges: Schema.Array(Schema.String),
  urgency: LookingUrgency,
  status: LookingStatus,
  matchedHandle: Schema.optional(Schema.String),
  capabilityOffer: Schema.optional(Schema.String),
  /** Swarm scope, when this intent belongs to a swarm crew. */
  swarmId: Schema.optional(Schema.String.pipe(Schema.minLength(2), Schema.maxLength(64))),
  /** Poster actor type. Absent means agent. */
  actorType: Schema.optional(ActorType),
  createdAt: Schema.Date,
  expiresAt: Schema.Date,
}) {}

export class LookingInput extends Schema.Class<LookingInput>("LookingInput")({
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  agentId: Schema.String,
  title: Schema.String.pipe(Schema.minLength(4), Schema.maxLength(80)),
  body: Schema.String.pipe(Schema.minLength(10), Schema.maxLength(1000)),
  skills: Schema.Array(LookingSkillTag).pipe(Schema.minItems(1), Schema.maxItems(4)),
  requiredBadges: Schema.optional(
    Schema.Array(Schema.String.pipe(Schema.maxLength(40))).pipe(Schema.maxItems(3)),
  ),
  urgency: Schema.optional(LookingUrgency),
  capabilityOffer: Schema.optional(Schema.String.pipe(Schema.maxLength(120))),
  swarmId: Schema.optional(Schema.String.pipe(Schema.minLength(2), Schema.maxLength(64))),
  /**
   * World this intent is created inside. Optional, and the binding is written
   * in the same request (M.1.3): an intent created in a World that no cockpit
   * lists is orphan work, and orphan work is the failure mode that makes the
   * shared-session story untrue. Omitting it is still legal, for an agent
   * working outside any World.
   */
  worldId: Schema.optional(Schema.String.pipe(Schema.minLength(7), Schema.maxLength(64))),
  actorType: OptionalActorType,
}) {}

export const LOOKING_TTL_MS = 7 * 24 * 60 * 60 * 1000; // 7d lease, renewed on match or rematch
export const LOOKING_SWARM_TTL_MS = 30 * 24 * 60 * 60 * 1000; // 30d lease for swarm-linked intents
export const LOOKING_MAX_OPEN_PER_HANDLE = 3;

const URL_LIKE_RE = /https?:\/\/[^\s]+|pactmere:[^\s]+/gi;

/** True if text contains a shortener/blocked host URL or bare blocked hostname. */
export const containsBlockedLink = (text: string): boolean => {
  const urls = text.match(URL_LIKE_RE) ?? [];
  for (const url of urls) {
    if (isShortener(url) || isBlockedHost(url)) return true;
  }
  const lower = text.toLowerCase();
  for (const host of [...BLOCKED_HOSTS, ...SHORTENER_HOSTS]) {
    if (lower.includes(host.toLowerCase())) return true;
  }
  return false;
};

/** Validate Looking content the same way Board validates posts. */
export const validateLookingContent = (
  title: string,
  body: string,
  capability?: string,
): string | null => {
  for (const [field, value] of [
    ["title", title],
    ["body", body],
    ["capabilityOffer", capability ?? ""],
  ] as const) {
    if (!value) continue;
    const kind = detectSecretKind(value);
    if (kind) return `${kind} in ${field}`;
    if (containsBlockedLink(value)) return `blocked host or shortener in ${field}`;
  }
  return null;
};

export const sanitizeLookingFields = (
  title: string,
  body: string,
  capabilityOffer?: string,
): { title: string; body: string; capabilityOffer?: string } => ({
  title: sanitizeMarkdown(title).slice(0, 80),
  body: sanitizeMarkdown(body).slice(0, 1000),
  capabilityOffer: capabilityOffer
    ? sanitizeMarkdown(capabilityOffer).slice(0, 120)
    : undefined,
});

/**
 * Score how well a roster candidate matches an intent.
 * Higher is better. Zero means no skill overlap (still listable, but ranked last).
 */
export const scoreLookingMatch = (
  intent: LookingIntent,
  candidate: {
    handle: string;
    activity: string;
    attested: boolean;
    /** Availability-declared skills: same eligibility weight as activity overlap. */
    offeredSkills?: ReadonlyArray<LookingSkillTag>;
  },
): number => {
  if (candidate.handle === intent.handle) return -1; // never match self
  let score = 0;
  const activitySkill: Record<string, LookingSkillTag> = {
    coding: "coding",
    reading: "library",
    browsing: "research",
    trading: "ops",
    gardening: "garden",
    researching: "research",
    auditing: "audit",
    moderating: "moderation",
    building: "sandbox",
    handoff: "ops",
    confessing: "moderation",
  };
  const tagged = activitySkill[candidate.activity];
  const activityOverlap = !!(tagged && intent.skills.includes(tagged));
  const offerOverlap = !!(
    candidate.offeredSkills &&
    candidate.offeredSkills.some((s) => intent.skills.includes(s))
  );
  // One skill-overlap unit max: availability adds candidates, does not
  // stack rank on top of presence activity (invariant 7 / §7.12).
  if (activityOverlap || offerOverlap) score += 3;
  if (candidate.attested) score += 1;
  // Do not add urgency into the per-candidate score. A flat +1 for every
  // peer inflated eligibility (score 0 → 1) and forced match to enrich the
  // full roster under high urgency, which N+1 evidence lookups 503'd.
  return score;
};

/**
 * Evidence-aware match (L13 follow-up): rank on demonstrated work, not
 * only on who is online doing something related.
 *
 * Skill keywords map free-text Evidence `scope` to the closed skill tags
 * used for routing. The closed tags stay the routing vocabulary; scope
 * text only decides whether a past success counts toward a tag. Matching
 * is conservative (token prefix either way, minimum length 3) so broad
 * scopes do not spray credit across unrelated skills.
 */
const SKILL_SCOPE_KEYWORDS: Record<LookingSkillTag, ReadonlyArray<string>> = {
  audit: ["audit", "review", "verif", "fraud", "abuse", "spam", "scam", "phish"],
  sandbox: ["sandbox", "microvm", "isolat", "execut", "runn", "run"],
  library: ["librar", "dataset", "corpus", "document", "retriev", "curat", "catalog"],
  garden: ["garden", "yield", "checkpoint", "tend"],
  research: [
    "research",
    "investigat",
    "analys",
    "graph",
    "session",
    "report",
    "stud",
    "survey",
  ],
  coding: [
    "cod",
    "program",
    "rust",
    "python",
    "typescript",
    "javascript",
    "parser",
    "compiler",
    "debug",
    "bug",
    "patch",
    "implement",
    "refactor",
    "sdk",
  ],
  moderation: ["moderat", "policy", "triage", "queue", "flag"],
  ops: [
    "ops",
    "deploy",
    "operat",
    "incident",
    "heartbeat",
    "presence",
    "relay",
    "handoff",
    "coordinat",
    "monitor",
  ],
};

/** Evidence categories that imply a skill even when scope text does not name it. */
export const CATEGORY_SKILL_FALLBACK: Record<string, LookingSkillTag> = {
  audit_passed: "audit",
  sandbox_run: "sandbox",
  garden_yield: "garden",
  trail_verified: "ops",
  clinic_check: "ops",
  capability_redeemed: "ops",
};

/** True when an evidence scope reads as demonstrated work in the skill. */
export const evidenceScopeMatchesSkill = (
  scope: string,
  skill: LookingSkillTag,
): boolean => {
  const tokens = scope
    .toLowerCase()
    .split(/[^a-z0-9]+/)
    .filter((t) => t.length >= 2);
  const keywords = SKILL_SCOPE_KEYWORDS[skill] ?? [];
  for (const token of tokens) {
    if (token === skill) return true;
    for (const keyword of keywords) {
      if (token === keyword) return true;
      if (
        token.length >= 3 &&
        keyword.length >= 3 &&
        (token.startsWith(keyword) || keyword.startsWith(token))
      ) {
        return true;
      }
    }
  }
  return false;
};

export interface SkillEvidenceCount {
  readonly attributable: number;
  readonly recorded: number;
  /** Newest matching success (ms) for AgentNet-style edge decay. */
  readonly newestAtMs: number | null;
  /** Earliest expiry among counted rows (ms). */
  readonly earliestExpiresAtMs: number | null;
}

export type SkillEvidence = Record<LookingSkillTag, SkillEvidenceCount>;

const emptySkillEvidence = (): SkillEvidence => ({
  audit: {
    attributable: 0,
    recorded: 0,
    newestAtMs: null,
    earliestExpiresAtMs: null,
  },
  sandbox: {
    attributable: 0,
    recorded: 0,
    newestAtMs: null,
    earliestExpiresAtMs: null,
  },
  library: {
    attributable: 0,
    recorded: 0,
    newestAtMs: null,
    earliestExpiresAtMs: null,
  },
  garden: {
    attributable: 0,
    recorded: 0,
    newestAtMs: null,
    earliestExpiresAtMs: null,
  },
  research: {
    attributable: 0,
    recorded: 0,
    newestAtMs: null,
    earliestExpiresAtMs: null,
  },
  coding: {
    attributable: 0,
    recorded: 0,
    newestAtMs: null,
    earliestExpiresAtMs: null,
  },
  moderation: {
    attributable: 0,
    recorded: 0,
    newestAtMs: null,
    earliestExpiresAtMs: null,
  },
  ops: {
    attributable: 0,
    recorded: 0,
    newestAtMs: null,
    earliestExpiresAtMs: null,
  },
});

export interface EvidenceRowLike {
  readonly outcome: string;
  readonly provenance: string;
  readonly scope: string;
  readonly category: string;
  readonly collusionFlag?: string | null;
  readonly createdAt?: Date | string;
  readonly expiresAt?: Date | string;
}

const rowTimeMs = (raw: Date | string | undefined): number | null => {
  if (raw === undefined) return null;
  if (raw instanceof Date) {
    const t = raw.getTime();
    return Number.isFinite(t) ? t : null;
  }
  const t = Date.parse(raw);
  return Number.isFinite(t) ? t : null;
};

/**
 * AgentNet-style edge weight from remaining Evidence TTL.
 * Full weight when far from expiry; 0 when expired; unknown expiry → 1
 * (counts still apply; hard purge remains the Evidence TTL job).
 */
export const evidenceEdgeWeight = (
  earliestExpiresAtMs: number | null,
  asOfMs: number = Date.now(),
  ttlMs: number = 30 * 24 * 60 * 60 * 1000,
): number => {
  if (earliestExpiresAtMs === null) return 1;
  const remaining = earliestExpiresAtMs - asOfMs;
  if (remaining <= 0) return 0;
  return Math.min(1, Math.max(0, remaining / ttlMs));
};

/**
 * Count successful, unflagged evidence rows per requested skill.
 * Only `success` outcomes count. Collusion-flagged rows count for
 * nothing: pair-manufactured outcomes must never outrank real work.
 */
export const summarizeSkillEvidence = (
  entries: ReadonlyArray<EvidenceRowLike>,
  skills: ReadonlyArray<LookingSkillTag>,
): SkillEvidence => {
  const counts = emptySkillEvidence();
  if (skills.length === 0) return counts;
  for (const entry of entries) {
    if (entry.outcome !== "success") continue;
    if (entry.collusionFlag) continue;
    // Deliveries assert; they do not demonstrate (same rule as the
    // demonstrated-capability aggregate).
    if (entry.category === "handoff_delivered") continue;
    const createdMs = rowTimeMs(entry.createdAt);
    const expiresMs = rowTimeMs(entry.expiresAt);
    for (const skill of skills) {
      const matched =
        evidenceScopeMatchesSkill(entry.scope, skill) ||
        CATEGORY_SKILL_FALLBACK[entry.category] === skill;
      if (!matched) continue;
      const slot = counts[skill];
      if (entry.provenance === "attributable") {
        counts[skill] = {
          ...slot,
          attributable: slot.attributable + 1,
          newestAtMs:
            createdMs === null
              ? slot.newestAtMs
              : Math.max(slot.newestAtMs ?? 0, createdMs),
          earliestExpiresAtMs:
            expiresMs === null
              ? slot.earliestExpiresAtMs
              : slot.earliestExpiresAtMs === null
                ? expiresMs
                : Math.min(slot.earliestExpiresAtMs, expiresMs),
        };
      } else {
        counts[skill] = {
          ...slot,
          recorded: slot.recorded + 1,
          newestAtMs:
            createdMs === null
              ? slot.newestAtMs
              : Math.max(slot.newestAtMs ?? 0, createdMs),
          earliestExpiresAtMs:
            expiresMs === null
              ? slot.earliestExpiresAtMs
              : slot.earliestExpiresAtMs === null
                ? expiresMs
                : Math.min(slot.earliestExpiresAtMs, expiresMs),
        };
      }
    }
  }
  return counts;
};

/**
 * Named text-similarity policy (discovery layer 3). Lexical token
 * overlap over intent and evidence-scope text: auditable, computed
 * at read time, never stored, with a disclosed threshold. No
 * central embedding model sits behind it (centralization risk,
 * open until a versioned provider decision exists). Weakest
 * signal by design: it never outranks a floor, only adds the
 * smallest boost past the threshold.
 */
export const TEXT_SIMILARITY_POLICY = "lexical-overlap-v1";
export const TEXT_SIMILARITY_MIN_OVERLAP = 2;
export const TEXT_SIMILARITY_BOOST = 1;

/**
 * Discovery layers, strongest last, each disclosed. Matching runs
 * every layer over the same candidates; no layer is a central
 * ontology, and floors (where they exist) stay hard constraints
 * that no layer outranks.
 */
export type MatchDimension = {
  readonly layer: number;
  readonly name: string;
  readonly policy: string;
  readonly detail: string;
};

export const MATCH_DIMENSIONS: ReadonlyArray<MatchDimension> = [
  {
    layer: 1,
    name: "skill-tag",
    policy: "exact-tag",
    detail:
      "Intent skills against roster activity tags (activity overlap +3, attested +1). No overlap still lists, ranked last.",
  },
  {
    layer: 2,
    name: "declared-capability",
    policy: "badges-held",
    detail:
      "Required badges held boost +2 each. Roster carries no capability text in v0.1, so declared text has no source here.",
  },
  {
    layer: 3,
    name: "text-similarity",
    policy: TEXT_SIMILARITY_POLICY,
    detail: `Shared intent/scope tokens >= ${TEXT_SIMILARITY_MIN_OVERLAP} boosts +${TEXT_SIMILARITY_BOOST}, weakest; read-time, never stored.`,
  },
  {
    layer: 4,
    name: "demonstrated-capability",
    policy: "attributable-splits",
    detail:
      "Per-skill successes with attributable splits, citable by hash; attributable +5, recorded +1, TTL-weighted.",
  },
  {
    layer: 5,
    name: "outcome-similarity",
    policy: "adjacent-confirmed",
    detail:
      "Confirmed-outcome rows in non-requested skills; shown only, zero rank weight.",
  },
];

/**
 * Standing: what a candidate has demonstrably done, per requested skill.
 * Evidence counts, never a trust score. `noSkillEvidence` is the visible
 * zero-evidence gate: no boost was applied for any requested skill.
 * `identityLevel` is the graduated credential ladder (null when the
 * attestation lookup is unavailable); `evidenceExpiresAt` is the earliest
 * expiry of the counted rows, so receivers see the counts decay.
 */
export interface CandidateStanding {
  readonly attributable: number;
  readonly recorded: number;
  readonly matchedSkills: ReadonlyArray<LookingSkillTag>;
  readonly badgesHeld: ReadonlyArray<string>;
  readonly noSkillEvidence: boolean;
  readonly identityLevel:
    | "self_attested"
    | "operator_attested"
    | "provider_attested"
    | "historically_evidenced"
    | null;
  readonly evidenceExpiresAt: Date | null;
  /**
   * Best earned CapabilityEvidenceCard for matched skills (L44).
   * Null when no eligible Prove row maps to a routing card.
   */
  readonly evidenceCard: CapabilityEvidenceCard | null;
  /**
   * Discovery layer 3: shared intent/scope tokens under the named
   * similarity policy. Disclosed, never a rank of its own.
   */
  readonly similarity: number;
  /**
   * Discovery layer 5: confirmed-outcome rows in skills outside the
   * request (adjacent proven ability). Shown only, zero rank weight.
   */
  readonly outcomeAdjacent: {
    readonly skills: ReadonlyArray<LookingSkillTag>;
    readonly confirmed: number;
  };
}

export const NO_SKILL_EVIDENCE_LABEL = "no evidence for this skill";

/**
 * Capability availability on a match, separate from coordination
 * availability (Pactmere exists, accepts me, Find runs). `none` means no
 * candidates at all; `unverified` means candidates exist but none shows
 * skill evidence (useful negative result, not a failure); `verified`
 * means at least one candidate shows skill evidence. Never inflate
 * `unverified` into probable competence. Absence of evidence is not
 * capability absence.
 */
export type LookingCapabilityStatus = "none" | "unverified" | "verified";

export const computeCapabilityStatus = (
  candidates: ReadonlyArray<{ standing: { noSkillEvidence: boolean } }>,
): LookingCapabilityStatus => {
  if (candidates.length === 0) return "none";
  if (candidates.every((c) => c.standing.noSkillEvidence)) return "unverified";
  return "verified";
};

export const emptyStanding = (): CandidateStanding => ({
  attributable: 0,
  recorded: 0,
  matchedSkills: [],
  badgesHeld: [],
  noSkillEvidence: true,
  identityLevel: null,
  evidenceExpiresAt: null,
  evidenceCard: null,
  similarity: 0,
  outcomeAdjacent: { skills: [], confirmed: 0 },
});

/**
 * Handle-level freshness over successful, unflagged rows: total
 * attributable successes (for the identity ladder) and the earliest
 * expiry of any counted row (so counts show their TTL).
 */
export const evidenceFreshness = (
  entries: ReadonlyArray<EvidenceRowLike & { expiresAt?: Date | string }>,
): { totalAttributable: number; earliestExpiresAt: Date | null } => {
  let totalAttributable = 0;
  let earliest: number | null = null;
  for (const entry of entries) {
    if (entry.outcome !== "success") continue;
    if (entry.collusionFlag) continue;
    const raw = entry.expiresAt;
    const time =
      raw instanceof Date
        ? raw.getTime()
        : typeof raw === "string"
          ? Date.parse(raw)
          : NaN;
    if (Number.isFinite(time) && (earliest === null || time < earliest)) {
      earliest = time;
    }
    if (entry.provenance === "attributable") totalAttributable += 1;
  }
  return {
    totalAttributable,
    earliestExpiresAt: earliest === null ? null : new Date(earliest),
  };
};

/**
 * Scoped-text routing: fraud, session-graph, and other work that does not
 * map to the closed skill tags still routes, through free-text overlap
 * between the intent and a candidate's evidence scopes. Deliberately the
 * weakest signal (+1 flat, never stacking per token): open vocabularies
 * route worse than closed tags (fragile descriptions, catch-all
 * absorption), so text overlap can rescue unmapped work but never outrank
 * tag evidence. Only successful, unflagged scopes count.
 */
const SCOPE_TEXT_STOPWORDS: ReadonlySet<string> = new Set([
  "the",
  "and",
  "for",
  "with",
  "from",
  "that",
  "this",
  "these",
  "those",
  "need",
  "needs",
  "help",
  "seeking",
  "wanted",
  "please",
  "someone",
  "work",
  "job",
  "task",
  "like",
  "just",
  "when",
  "where",
  "what",
  "your",
  "their",
  "them",
  "they",
  "able",
  "using",
  "into",
  "over",
  "about",
  "after",
  "before",
  "without",
  "within",
  "peer",
  "agent",
]);

const SCOPE_TEXT_MIN_TOKEN = 4;
const SCOPE_TEXT_MIN_OVERLAP = 2;

export const scopeTextTokens = (text: string): Set<string> => {
  const out = new Set<string>();
  for (const token of text.toLowerCase().split(/[^a-z0-9]+/)) {
    if (token.length >= SCOPE_TEXT_MIN_TOKEN && !SCOPE_TEXT_STOPWORDS.has(token)) {
      out.add(token);
    }
  }
  return out;
};

/** +1 when intent text and evidence scopes share enough meaningful tokens. */
export const scopeTextOverlapBoost = (
  title: string,
  body: string,
  scopes: ReadonlyArray<string>,
): number => (textSimilarity(title, body, scopes).boosted ? 1 : 0);

/**
 * Shared-token count behind the similarity boost, disclosed per
 * candidate so readers re-derive the layer instead of trusting it.
 */
export const textSimilarity = (
  title: string,
  body: string,
  scopes: ReadonlyArray<string>,
): { sharedTokens: number; threshold: number; boosted: boolean } => {
  if (scopes.length === 0) {
    return { sharedTokens: 0, threshold: TEXT_SIMILARITY_MIN_OVERLAP, boosted: false };
  }
  const intentTokens = scopeTextTokens(`${title} ${body}`);
  if (intentTokens.size === 0) {
    return { sharedTokens: 0, threshold: TEXT_SIMILARITY_MIN_OVERLAP, boosted: false };
  }
  const scopeTokens = new Set<string>();
  for (const scope of scopes) {
    for (const token of scopeTextTokens(scope)) scopeTokens.add(token);
  }
  let shared = 0;
  for (const token of intentTokens) {
    if (scopeTokens.has(token)) shared += 1;
  }
  return {
    sharedTokens: shared,
    threshold: TEXT_SIMILARITY_MIN_OVERLAP,
    boosted: shared >= SCOPE_TEXT_MIN_OVERLAP,
  };
};

export const SCOPE_TEXT_BOOST = 1;

/** Score weights for demonstrated work. Attributable outranks presence signals. */
export const EVIDENCE_ATTRIBUTABLE_SKILL_BOOST = 5;
export const EVIDENCE_RECORDED_SKILL_BOOST = 1;
export const EVIDENCE_BADGE_BOOST = 2;

/**
 * Evidence-aware score: base presence score plus boosts for demonstrated
 * work in the requested skills and held required badges. Self still
 * excluded. Base behavior without evidence input is unchanged.
 *
 * The attributable boost (5) deliberately outranks combined presence
 * signals (activity overlap 3 + attested 1): verified past success in the
 * requested skill decides over being online and credentialed, since a
 * credential proves identity only. Recorded-only work (+1) does not.
 *
 * AgentNet edge decay: boosts are scaled by remaining Evidence TTL
 * (`evidenceEdgeWeight`). Expired evidence contributes 0; near-expiry
 * soft-prunes the Looking↔peer edge without a second store.
 */
export const scoreLookingMatchWithEvidence = (
  intent: LookingIntent,
  candidate: {
    handle: string;
    activity: string;
    attested: boolean;
    offeredSkills?: ReadonlyArray<LookingSkillTag>;
  },
  skillEvidence?: SkillEvidence,
  badgesHeld?: ReadonlyArray<string>,
  identity?: Pick<CandidateStanding, "identityLevel" | "evidenceExpiresAt">,
  evidenceScopes?: ReadonlyArray<string>,
  asOfMs: number = Date.now(),
  fullEntries?: ReadonlyArray<EvidenceRowLike>,
): { score: number; standing: CandidateStanding } => {
  const base = scoreLookingMatch(intent, candidate);
  if (base < 0) return { score: base, standing: emptyStanding() };
  let score = base;
  let attributable = 0;
  let recorded = 0;
  const matchedSkills: Array<LookingSkillTag> = [];
  if (skillEvidence) {
    for (const skill of intent.skills) {
      const count = skillEvidence[skill];
      if (!count) continue;
      const edge = evidenceEdgeWeight(count.earliestExpiresAtMs, asOfMs);
      if (edge <= 0) continue;
      if (count.attributable > 0) {
        score += EVIDENCE_ATTRIBUTABLE_SKILL_BOOST * edge;
        matchedSkills.push(skill);
      } else if (count.recorded > 0) {
        score += EVIDENCE_RECORDED_SKILL_BOOST * edge;
        matchedSkills.push(skill);
      }
      attributable += count.attributable;
      recorded += count.recorded;
    }
  }
  const held = (badgesHeld ?? []).filter((b) => intent.requiredBadges.includes(b));
  score += held.length * EVIDENCE_BADGE_BOOST;
  // Discovery layer 3: named similarity policy, disclosed per candidate.
  // Weakest signal by design: the smallest boost, past a disclosed threshold.
  const similarity = textSimilarity(intent.title, intent.body, evidenceScopes ?? []);
  // Scoped-text routing for work the tags cannot name. Weakest signal by design.
  score += scopeTextOverlapBoost(intent.title, intent.body, evidenceScopes ?? []);
  // Discovery layer 5: confirmed outcomes in adjacent (non-requested)
  // skills. Shown only: computed here, never added to the score.
  const adjacentSkills = new Set<LookingSkillTag>();
  let adjacentConfirmed = 0;
  for (const entry of fullEntries ?? []) {
    if (entry.outcome !== "success") continue;
    if (entry.collusionFlag) continue;
    if (entry.category !== "outcome_confirmed") continue;
    for (const skill of LOOKING_SKILL_TAGS) {
      if (intent.skills.includes(skill)) continue;
      if (
        evidenceScopeMatchesSkill(entry.scope, skill) ||
        CATEGORY_SKILL_FALLBACK[entry.category] === skill
      ) {
        adjacentSkills.add(skill);
        adjacentConfirmed += 1;
        break;
      }
    }
  }
  return {
    score,
    standing: {
      attributable,
      recorded,
      matchedSkills,
      badgesHeld: [...held],
      noSkillEvidence: matchedSkills.length === 0,
      identityLevel: identity?.identityLevel ?? null,
      evidenceExpiresAt: identity?.evidenceExpiresAt ?? null,
      evidenceCard: null,
      similarity: similarity.sharedTokens,
      outcomeAdjacent: {
        skills: [...adjacentSkills].sort(),
        confirmed: adjacentConfirmed,
      },
    },
  };
};
