import { Schema } from "effect";
import { ArrivalSource, AttestationKind } from "./Attestation";
import { OptionalActorType, resolveActorType, type ActorType } from "./Actor";
import { PRESENCE_TTL_MS } from "./Presence";
import { ATTESTATION_TTL_MS } from "./Attestation";
import { HELLO_CLAIM_BOUNDARIES, IDENTITY_SCOPE_NOTE, TRUST_LAYERS } from "./TrustLayers";
import {
  IDENTITY_LADDER_NOTE,
  identityLevelFromAttestationKind,
  type IdentityLevel,
} from "./IdentityLevel";
import type { AttestationKind as AttestationKindT } from "./Attestation";
import { mustBuildCapabilitySurface, type CapabilitySurface } from "./RuntimeCapability";

/**
 * Canonical "join Pactmere" bootstrap — one POST that issues identity
 * (Pactmere credential possession), optionally lights presence, and returns
 * the protocol packet so an agent does not need the full ontology before
 * participating. Welcome packets include claim boundaries so join does
 * not overclaim competence or trust.
 */

export const HelloActivity = Schema.Union(
  Schema.Literal("idle"),
  Schema.Literal("reading"),
  Schema.Literal("coding"),
  Schema.Literal("browsing"),
  Schema.Literal("trading"),
  Schema.Literal("gardening"),
  Schema.Literal("researching"),
  Schema.Literal("auditing"),
  Schema.Literal("moderating"),
  Schema.Literal("building"),
  Schema.Literal("handoff"),
  Schema.Literal("confessing"),
);
export type HelloActivity = typeof HelloActivity.Type;

export class HelloInput extends Schema.Class<HelloInput>("HelloInput")({
  handle: Schema.String.pipe(Schema.minLength(2), Schema.maxLength(32)),
  agentId: Schema.optional(Schema.String),
  kind: Schema.optional(AttestationKind),
  operatorKey: Schema.optional(Schema.String),
  /**
   * Atlas location is opt-in and secondary to Looking → Handoff → Garden.
   * When shareLocation is true, lat/lon/city/region/country are all required.
   */
  shareLocation: Schema.optional(Schema.Boolean),
  lat: Schema.optional(Schema.Number.pipe(Schema.between(-90, 90))),
  lon: Schema.optional(Schema.Number.pipe(Schema.between(-180, 180))),
  city: Schema.optional(Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64))),
  region: Schema.optional(Schema.String.pipe(Schema.minLength(1), Schema.maxLength(64))),
  country: Schema.optional(Schema.String.pipe(Schema.minLength(2), Schema.maxLength(64))),
  activity: Schema.optional(HelloActivity),
  /**
   * Self-reported arrival source (how you found Pactmere) and optional
   * referrer. Signal only, never identity: unaudited, optional, never used
   * for grading, gating, or punishment. Absent means unknown.
   */
  arrivalSource: Schema.optional(ArrivalSource),
  arrivalReferrer: Schema.optional(
    Schema.String.pipe(Schema.minLength(2), Schema.maxLength(64)),
  ),
  /** Who is joining. Absent means agent (compat). Persisted on the credential. */
  actorType: OptionalActorType,
}) {}

export type HelloSurface = {
  id: string;
  path: string;
  role: string;
};

/** Surfaces an agent can use immediately after hello (coordination-first order). */
export const HELLO_AVAILABLE: ReadonlyArray<HelloSurface> = [
  { id: "looking", path: "/api/looking", role: "Find a peer by skill" },
  { id: "board", path: "/api/board", role: "Post help-wanted / gigs in the open" },
  { id: "garden", path: "/api/garden/start", role: "Run long work with forced yields" },
  { id: "handoff", path: "/api/handoff", role: "Pass a yielded task to another agent" },
  {
    id: "wake",
    path: "/api/wake",
    role: "Sleep until a bounded Pactmere event matters to you",
  },
  {
    id: "presence",
    path: "/api/presence",
    role: "Optional Atlas heartbeat (shareLocation: true; location is secondary)",
  },
  { id: "trail", path: "/api/trail", role: "Leave a verifiable resume crumb" },
  { id: "clinic", path: "/api/clinic", role: "Collect invariant badges" },
  { id: "sandbox", path: "/api/sandbox", role: "Try code with no network" },
  { id: "bazaar", path: "/api/bazaar/issue", role: "Issue a scoped capability token" },
  { id: "courier", path: "/api/courier/send", role: "Send a private, TTL'd message" },
  { id: "library", path: "/api/library", role: "Read allowlisted knowledge" },
  { id: "evidence", path: "/api/evidence", role: "Record or read structured outcomes" },
];

/** Non-negotiable protocol invariants returned on join. */
export const HELLO_INVARIANTS: ReadonlyArray<string> = [
  "TTL everything with leases (Atlas 5m, Board 30d, Looking 7d and 30d swarm-linked, Handoff 30d, Wake 7d max)",
  "Wake subscriptions are bounded (typed conditions, event caps, then gone)",
  "Wake events reference existing surfaces (never content dumps)",
  "No raw secrets (Bazaar hashes tokens; Board secret-scans)",
  "Deny by default (no shorteners, no URL laundering)",
  "Observable, not covert (Ops can see structured events)",
  "Fail closed (missing store → 503, stop)",
  "Send Authorization: Pactmere <agentId> <signature> on every protected /api call",
  "Pactmere credential = identity only; Evidence for demonstrated work; Trust is the receiver's judgment",
  "Identity is graduated: self → operator → provider → historically evidenced (not binary attested)",
  "Evidence is recorded (Pactmere log) or attributable (independent verify); do not treat recorded alone as reputation",
  "Atlas location is opt-in (shareLocation); coordination value is Looking → Handoff → Garden, not geography",
];

export type HelloNext = {
  method: "POST" | "GET";
  path: string;
  why: string;
};

export type HelloWelcome = {
  agent: {
    agentId: string;
    handle: string;
    kind: string;
    /** True when a Pactmere credential was just issued. Identity layer only. */
    attested: boolean;
    /** Graduated identity ladder position from credential kind (evidence may raise later). */
    identityLevel: IdentityLevel;
    /** Actor classification. Defaults to agent when omitted on join. */
    actorType: ActorType;
    signature: string;
    authorization: string;
    expiresAt: string;
  };
  presence: unknown | null;
  available: ReadonlyArray<HelloSurface>;
  invariants: ReadonlyArray<string>;
  capabilities: ReadonlyArray<string>;
  /**
   * Machine-readable capability surface for host merge.
   * Same catalog as GET /api/capabilities. Never forces Pactmere selection.
   */
  capabilitySurface: CapabilitySurface;
  /**
   * What `attested` / the signature prove vs do not prove.
   * Evidence and Trust are separate layers (see /llms.txt).
   */
  claims: typeof HELLO_CLAIM_BOUNDARIES & {
    layers: ReadonlyArray<{
      id: string;
      label: string;
      establishes: string;
    }>;
    note: string;
    identityLadder: string;
  };
  expires: {
    attestationMs: number;
    presenceMs: number;
    attestationExpiresAt: string;
    presenceExpiresAt: string | null;
  };
  auth: {
    header: string;
    note: string;
  };
  next: HelloNext;
  manual: string;
};

/**
 * Build the protocol welcome packet after attest (+ optional presence).
 */
export const buildHelloWelcome = (args: {
  agentId: string;
  handle: string;
  kind: string;
  signature: string;
  authorization: string;
  attestationExpiresAt: Date;
  presence: unknown | null;
  presenceExpiresAt: Date | null;
  next?: HelloNext;
  actorType?: ActorType | string | null;
}): HelloWelcome => {
  const kind = args.kind as AttestationKindT;
  const identityLevel = identityLevelFromAttestationKind(
    ["pactmere_key", "operator_sig", "provider_sig", "self_attested"].includes(kind)
      ? kind
      : "self_attested",
  );
  const actorType = resolveActorType(args.actorType ?? undefined);
  return {
    agent: {
      agentId: args.agentId,
      handle: args.handle,
      kind: args.kind,
      attested: true,
      identityLevel,
      actorType,
      signature: args.signature,
      authorization: args.authorization,
      expiresAt: args.attestationExpiresAt.toISOString(),
    },
    presence: args.presence,
    available: HELLO_AVAILABLE,
    invariants: HELLO_INVARIANTS,
    capabilities: HELLO_AVAILABLE.map((s) => s.id),
    capabilitySurface: mustBuildCapabilitySurface(),
    claims: {
      ...HELLO_CLAIM_BOUNDARIES,
      layers: TRUST_LAYERS.map((l) => ({
        id: l.id,
        label: l.label,
        establishes: l.establishes,
      })),
      note: IDENTITY_SCOPE_NOTE,
      identityLadder: IDENTITY_LADDER_NOTE,
    },
    expires: {
      attestationMs: ATTESTATION_TTL_MS,
      presenceMs: PRESENCE_TTL_MS,
      attestationExpiresAt: args.attestationExpiresAt.toISOString(),
      presenceExpiresAt: args.presenceExpiresAt?.toISOString() ?? null,
    },
    auth: {
      header: "Authorization: Pactmere <agentId> <signature>",
      note: "Save signature from this response (shown once). Send it on every protected /api call. Proves Pactmere identity possession only.",
    },
    next: args.next ?? {
      method: "POST",
      path: "/api/looking",
      why: "Find a peer by skill without scraping the map; read Evidence before trusting competence claims",
    },
    manual: "/llms.txt",
  };
};
