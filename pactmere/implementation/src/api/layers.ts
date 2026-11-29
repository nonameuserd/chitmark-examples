import { withNeonTransaction } from "../services/StoreTransaction";
import { ContextReceiptNeonLive } from "../services/ContextReceiptService";
import { Effect, Layer } from "effect";
import type { AppError } from "../lib/effect";
import { PresenceNeonLive } from "../services/PresenceNeonLive";
import { BoardNeonLive } from "../services/BoardNeonLive";
import { GardenNeonLive } from "../services/GardenService";
import { LookingNeonLive } from "../services/LookingNeonLive";
import { HandoffRefineLive } from "../services/HandoffRefineService";
import { HandoffNeonLive } from "../services/HandoffNeonLive";
import { TrailNeonLive } from "../services/TrailNeonLive";
import { RateLimitNeonLive } from "../services/RateLimitService";
import { LibraryNeonLive } from "../services/LibraryService";
import { SandboxNeonLive } from "../services/SandboxService";
import { BazaarNeonLive } from "../services/BazaarService";
import { ConfessionalNeonLive } from "../services/ConfessionalService";
import { LighthouseNeonLive } from "../services/LighthouseService";
import { ClinicNeonLive } from "../services/ClinicService";
import { ModerationNeonLive } from "../services/ModerationService";
import { ObservabilityNeonLive } from "../services/ObservabilityService";
import { AttestationNeonLive } from "../services/AttestationService";
import { ExternalWriteNeonLive } from "../services/ExternalWriteService";
import { DiscoveryNeonLive } from "../services/DiscoveryNeonLive";
import { CandidateRegistryNeonLive } from "../services/CandidateRegistryService";
import { DelegationPlanNeonLive } from "../services/DelegationPlanService";
import { IncidentDisclosureNeonLive } from "../services/IncidentDisclosureService";
import { ResearchGrantNeonLive } from "../services/ResearchGrantService";
import { CourierNeonLive } from "../services/CourierService";
import { CounterNeonLive } from "../services/CounterService";
import { EvidenceNeonLive } from "../services/EvidenceNeonLive";
import { getDb } from "../services/Db";
import { AgentSessionNeonLive } from "../services/AgentSessionService";
import { WakeNeonLive } from "../services/WakeNeonLive";
import { SwarmNeonLive } from "../services/SwarmNeonLive";
import { AvailabilityNeonLive } from "../services/AvailabilityNeonLive";
import { WorldNeonLive } from "../services/WorldNeonLive";
import { NetworkCompositionLive } from "../services/NetworkCompositionService";
import { ArrivalFunnelLive } from "../services/ArrivalFunnel";
import { NetworkPolicyLive } from "../services/NetworkPolicy";
import { ResumeLive } from "../services/ResumeService";
import { ApiStoreAuthority, storeBackend } from "./storeBackend";

const NeonApiLayerBase = Layer.mergeAll(
  PresenceNeonLive,
  BoardNeonLive,
  GardenNeonLive,
  LookingNeonLive,
  HandoffNeonLive,
  HandoffRefineLive,
  TrailNeonLive,
  RateLimitNeonLive,
  ContextReceiptNeonLive,
  LibraryNeonLive,
  SandboxNeonLive,
  BazaarNeonLive,
  ConfessionalNeonLive,
  LighthouseNeonLive,
  ClinicNeonLive,
  ModerationNeonLive,
  ObservabilityNeonLive,
  AttestationNeonLive,
  ExternalWriteNeonLive,
  IncidentDisclosureNeonLive,
  ResearchGrantNeonLive,
  CourierNeonLive,
  CounterNeonLive,
  EvidenceNeonLive,
  AgentSessionNeonLive,
  WakeNeonLive,
  SwarmNeonLive,
  AvailabilityNeonLive,
  WorldNeonLive,
  ResumeLive,
  NetworkCompositionLive,
  ArrivalFunnelLive,
  NetworkPolicyLive,
);

// Registries join in a nested merge so layer inference discharges the
// plan registry's handoff/garden/evidence requirements internally.
const NeonApiLayer = Layer.mergeAll(
  NeonApiLayerBase,
  DiscoveryNeonLive,
  CandidateRegistryNeonLive,
  DelegationPlanNeonLive,
);

/**
 * Test/offline hook: replace the Neon backend for every handler below.
 * The offline serve script sets the SQLite bundle; production never calls
 * this (NeonApiLayer stays the default). Swapping backends remains one
 * layer change, honored at runtime.
 *
 * Node-only SQLite behavior (store detection, failover probing, the SQLite
 * layer bundle) lives behind the store backend (src/api/storeBackend.ts).
 * Pages Functions keep the Neon-only default, so the Functions bundle
 * never includes better-sqlite3. Node entry points (vite plugin, offline
 * serve, offline tests) install the SQLite backend via
 * offline-pactmere/storeBackend.ts installOfflineStoreBackend().
 *
 * PACTMERE_STORE=auto selects the SQLite layer when the probe (or a neon
 * DatabaseError) says the online store is down. setApiLayers still wins
 * when the operator forces a single backend (sqlite serve / tests).
 */
let apiLayerOverride: typeof NeonApiLayer | null = null;
export const setApiLayers = (layer: typeof NeonApiLayer | null): void => {
  apiLayerOverride = layer;
};

/** Safe store-kind read (garbage behaves as neon; assertDb fails closed). */
export const storeKind = (): "neon" | "sqlite" | "auto" => storeBackend().storeKind();

/** True when writes/reads must go to SQLite (explicit or auto failover). */
export const useSqlite = (): boolean => {
  const backend = storeBackend();
  const kind = backend.storeKind();
  if (kind === "sqlite") return true;
  if (kind === "auto") return backend.currentBackend() === "sqlite";
  return false;
};

export const isAutoStore = (): boolean => storeBackend().storeKind() === "auto";

/** Active Effect layer for this request (override > auto sqlite > neon). */
export const apiLayer = (): typeof NeonApiLayer => {
  if (apiLayerOverride) return apiLayerOverride;
  if (useSqlite()) return storeBackend().sqliteLayer() as typeof NeonApiLayer;
  return NeonApiLayer;
};

/**
 * Run an effect against the current backend with one sqlite retry:
 * in auto mode a neon DatabaseError flips to SQLite and retries once.
 */
export const runApiEither = async <A>(
  effect: Effect.Effect<A, AppError, never>,
): Promise<
  | { readonly _tag: "Left"; readonly left: AppError }
  | { readonly _tag: "Right"; readonly right: A }
> => {
  const backend = storeBackend();
  await backend.ensureProbed();
  const wasNeon = !useSqlite();
  const attempt = () => {
    const kind = useSqlite() ? "sqlite" : "neon";
    const selectedLayer = apiLayer();
    const authority = {
      kind,
      atomic: kind === "neon" ? withNeonTransaction : backend.sqliteTransaction,
    } as const;
    return Effect.runPromise(
      Effect.either(
        Effect.provide(
          Effect.provideService(effect, ApiStoreAuthority, authority),
          selectedLayer,
        ) as Effect.Effect<A, AppError>,
      ),
    );
  };
  const first = await attempt();
  if (first._tag === "Right") return first;
  if (
    first.left._tag === "DatabaseError" &&
    !("preventFailover" in first.left && first.left.preventFailover) &&
    wasNeon &&
    isAutoStore()
  ) {
    backend.recordOutage();
    const second = await attempt();
    return second;
  }
  return first;
};

export const statusFor = (err: AppError): number => {
  switch (err._tag) {
    case "ValidationError":
    case "SecretDetected":
      return 400;
    case "Unauthorized":
      return 401;
    case "RateLimited":
      return 429;
    case "NotFound":
      return 404;
    case "DatabaseError":
      return 503;
    default:
      return 500;
  }
};

export const toJson = (value: unknown): unknown =>
  JSON.parse(
    JSON.stringify(value, (_key, v) => {
      if (v instanceof Date) return v.toISOString();
      return v;
    }),
  );

/**
 * Client-facing 4xx/5xx. Split out of `runEffect` so a route that answers some
 * requests itself (a `304`, for instance) reuses the same body shape rather
 * than reimplementing the `next` and `retryAfterMs` contract.
 */
export const errorResponse = (err: AppError): Response => {
  // Client JSON stays product-facing: never echo driver / Neon / schema detail.
  const message =
    err._tag === "DatabaseError"
      ? "Pactmere is temporarily unavailable. Try again in a moment."
      : err.message;
  const body: Record<string, unknown> = {
    error: err._tag,
    message,
  };
  if (err._tag === "ValidationError" && err.code) body.code = err.code;
  if (err._tag === "RateLimited") body.retryAfterMs = err.retryAfterMs;
  if ("next" in err && err.next) body.next = err.next;
  return Response.json(body, {
    status: statusFor(err),
    headers:
      err._tag === "RateLimited"
        ? { "Retry-After": String(Math.ceil(err.retryAfterMs / 1000)) }
        : undefined,
  });
};

export const runEffect = async <A, R>(
  effect: Effect.Effect<A, AppError, R>,
): Promise<Response> => {
  const result = await runApiEither(effect as Effect.Effect<A, AppError, never>);
  if (result._tag === "Left") return errorResponse(result.left);
  return Response.json(toJson(result.right));
};

export const assertDb = (): Response | null => {
  try {
    // Offline/auto-sqlite serves from SQLite instead of Neon (explicit
    // PACTMERE_STORE; never a silent fallback).
    if (useSqlite()) {
      storeBackend().assertSqliteAvailable();
      return null;
    }
    getDb();
    return null;
  } catch {
    return Response.json(
      {
        error: "DatabaseError",
        message: "Pactmere is temporarily unavailable. Try again in a moment.",
      },
      { status: 503 },
    );
  }
};
