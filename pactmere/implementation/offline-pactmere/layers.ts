import { ContextReceiptSqliteLive } from "./services/ContextReceiptSqliteLive";
import { Layer } from "effect";
import { ResumeLive } from "../src/services/ResumeService";
import { HandoffRefineLive } from "../src/services/HandoffRefineService";
import { NetworkCompositionLive } from "../src/services/NetworkCompositionService";
import { ArrivalFunnelLive } from "../src/services/ArrivalFunnel";
import { NetworkPolicyLive } from "../src/services/NetworkPolicy";
import { PresenceSqliteLive } from "./services/PresenceSqliteLive";
import { BoardSqliteLive } from "./services/BoardSqliteLive";
import { GardenSqliteLive } from "./services/GardenSqliteLive";
import { RateLimitSqliteLive } from "./services/RateLimitSqliteLive";
import { LookingSqliteLive } from "./services/LookingSqliteLive";
import { HandoffSqliteLive } from "./services/HandoffSqliteLive";
import { WakeSqliteLive } from "./services/WakeSqliteLive";
import { TrailSqliteLive } from "./services/TrailSqliteLive";
import { EvidenceSqliteLive } from "./services/EvidenceSqliteLive";
import { LibrarySqliteLive } from "./services/LibrarySqliteLive";
import { SandboxSqliteLive } from "./services/SandboxSqliteLive";
import { BazaarSqliteLive } from "./services/BazaarSqliteLive";
import { CourierSqliteLive } from "./services/CourierSqliteLive";
import { ExternalWriteSqliteLive } from "./services/ExternalWriteSqliteLive";
import { IncidentDisclosureSqliteLive } from "./services/IncidentDisclosureSqliteLive";
import { ResearchGrantSqliteLive } from "./services/ResearchGrantSqliteLive";
import { DiscoverySqliteLive } from "./services/DiscoverySqliteLive";
import { CandidateRegistrySqliteLive } from "./services/CandidateRegistrySqliteLive";
import { DelegationPlanSqliteLive } from "./services/DelegationPlanSqliteLive";
import { ConfessionalSqliteLive } from "./services/ConfessionalSqliteLive";
import { LighthouseSqliteLive } from "./services/LighthouseSqliteLive";
import { ClinicSqliteLive } from "./services/ClinicSqliteLive";
import { ModerationSqliteLive } from "./services/ModerationSqliteLive";
import { ObservabilitySqliteLive } from "./services/ObservabilitySqliteLive";
import { AttestationSqliteLive } from "./services/AttestationSqliteLive";
import { CounterSqliteLive } from "./services/CounterSqliteLive";
import { AgentSessionSqliteLive } from "./services/AgentSessionSqliteLive";
import { SwarmSqliteLive } from "./services/SwarmSqliteLive";
import { AvailabilitySqliteLive } from "./services/AvailabilitySqliteLive";
import { WorldSqliteLive } from "./services/WorldSqliteLive";

/**
 * Offline Pactmere layer bundle (Phase 0).
 * Swapping memory ↔ Neon ↔ SQLite stays one layer change: provide this
 * bundle instead of the memory or Neon layers. Remaining surfaces follow
 * the same pattern (one *SqliteLive per service interface).
 */
export const OfflineApiLayers = Layer.mergeAll(
  PresenceSqliteLive,
  BoardSqliteLive,
  GardenSqliteLive,
  RateLimitSqliteLive,
  LookingSqliteLive,
  HandoffSqliteLive,
  WakeSqliteLive,
  TrailSqliteLive,
  EvidenceSqliteLive,
  ContextReceiptSqliteLive,
  LibrarySqliteLive,
  SandboxSqliteLive,
  BazaarSqliteLive,
  CourierSqliteLive,
  ExternalWriteSqliteLive,
  IncidentDisclosureSqliteLive,
  ResearchGrantSqliteLive,
  DiscoverySqliteLive,
  CandidateRegistrySqliteLive,
  DelegationPlanSqliteLive,
  ConfessionalSqliteLive,
  LighthouseSqliteLive,
  ClinicSqliteLive,
  ModerationSqliteLive,
  ObservabilitySqliteLive,
  AttestationSqliteLive,
  CounterSqliteLive,
  AgentSessionSqliteLive,
  SwarmSqliteLive,
  AvailabilitySqliteLive,
  WorldSqliteLive,
  ResumeLive,
  HandoffRefineLive,
  NetworkCompositionLive,
  ArrivalFunnelLive,
  NetworkPolicyLive,
);
