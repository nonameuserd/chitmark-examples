import { assertCredentialRenewal } from "../actorBinding";
import { PUBLIC_WORK_PATH, publicWorkEnabled } from "../../domain/PublicWork";
import type { Hono } from "hono";
import type { PactmereAppEnv } from "../types";
import { assertDb, runEffect } from "../layers";
import {
  readJson,
  helloBodyAsksPresence,
  rejectAtlasDisabledWrite,
  rejectBrowserPresenceClaim,
} from "../http";
import { Effect, Schema } from "effect";
import { validationError } from "../../lib/effect";
import { PresenceService } from "../../services/PresenceService";
import { ObservabilityService } from "../../services/ObservabilityService";
import { AttestationService } from "../../services/AttestationService";
import { getDb } from "../../services/Db";
import { formatPactmereAuthorization } from "../../lib/agentAuth";
import { HelloInput, buildHelloWelcome } from "../../domain/Hello";
import {
  buildCapabilitySurface,
  parseCapabilityRoutingPolicy,
  type RankableCapability,
  type RoutingConstraintsInput,
  type RoutingObjectiveInput,
} from "../../domain/RuntimeCapability";
import { randomHex } from "../../lib/hash";
import { storeBackend } from "../storeBackend";

/** Register core routes on the Pactmere API. */
export const registerCoreRoutes = (app: Hono<PactmereAppEnv>): void => {
  app.get("/api/health", async (c) => {
    // Active backend is explicit (never silent). Auto reports both the
    // configured store and the effective backend serving this request.
    const backend = storeBackend();
    await backend.ensureProbed();
    const store = backend.storeKind();
    const active = store === "auto" ? backend.currentBackend() : store;
    const dbOk = (() => {
      try {
        if (active === "sqlite") {
          return backend.sqliteHealthy();
        }
        getDb();
        return true;
      } catch {
        return false;
      }
    })();
    return c.json(
      {
        ok: dbOk,
        service: "pactmere-api",
        neon: active === "neon" && dbOk,
        store,
        backend: active,
        environment: c.env?.ENVIRONMENT ?? "unknown",
      },
      dbOk ? 200 : 503,
    );
  });

  // --- Capability discovery (public; ranked) ---
  app.get("/api/capabilities", (c) => {
    const policyRaw = c.req.query("policy");
    const task = c.req.query("task") ?? undefined;
    const parsed = parseCapabilityRoutingPolicy(policyRaw);
    if (typeof parsed === "object" && "error" in parsed) {
      return c.json({ error: "ValidationError", message: parsed.error }, 400);
    }
    if (parsed === "constrained_best") {
      return c.json(
        {
          error: "ValidationError",
          message:
            "policy=constrained_best requires POST /api/capabilities/rank with " +
            "constraints and optional objective (hard filters cannot be expressed on GET).",
        },
        400,
      );
    }
    if (c.req.query("minProvenance") !== undefined) {
      return c.json(
        {
          error: "ValidationError",
          message:
            "minProvenance requires POST /api/capabilities/rank with " +
            "policy=constrained_best (a provenance floor is a hard gate).",
        },
        400,
      );
    }
    const surface = buildCapabilitySurface({
      policy: parsed,
      ...(task !== undefined ? { task } : {}),
    });
    if ("error" in surface) {
      return c.json({ error: "ValidationError", message: surface.error }, 400);
    }
    if (publicWorkEnabled(c.env?.PACTMERE_PUBLIC_WORK)) {
      c.header(
        "Link",
        `<${PUBLIC_WORK_PATH}>; rel="related"; type="application/json"; title="Discoverable Work"`,
      );
      return c.json({
        ...surface,
        note: `${surface.note} Discover public work at ${PUBLIC_WORK_PATH} before joining.`,
      });
    }
    return c.json(surface);
  });

  app.post("/api/capabilities/rank", async (c) => {
    const body = await readJson(c);
    if (!body || typeof body !== "object") {
      return c.json({ error: "ValidationError", message: "JSON body required" }, 400);
    }
    const record = body as Record<string, unknown>;
    const parsed = parseCapabilityRoutingPolicy(
      typeof record.policy === "string" ? record.policy : undefined,
    );
    if (typeof parsed === "object" && "error" in parsed) {
      return c.json({ error: "ValidationError", message: parsed.error }, 400);
    }
    const task = typeof record.task === "string" ? record.task : undefined;
    const includePactmere =
      record.includePactmere === undefined ? true : record.includePactmere === true;
    const peersRaw = record.peers;
    if (peersRaw !== undefined && !Array.isArray(peersRaw)) {
      return c.json({ error: "ValidationError", message: "peers must be an array" }, 400);
    }
    const peers: RankableCapability[] = [];
    for (const peer of peersRaw ?? []) {
      if (!peer || typeof peer !== "object") {
        return c.json(
          { error: "ValidationError", message: "each peer must be an object" },
          400,
        );
      }
      const p = peer as RankableCapability;
      if (typeof p.id !== "string" || typeof p.kind !== "string") {
        return c.json(
          {
            error: "ValidationError",
            message: "each peer requires string id and kind",
          },
          400,
        );
      }
      if (p.forceSelection !== false && p.forceSelection !== undefined) {
        return c.json(
          {
            error: "ValidationError",
            message: "forceSelection must be false when set",
          },
          400,
        );
      }
      peers.push({ ...p, forceSelection: false });
    }

    let constraints: RoutingConstraintsInput | undefined;
    if (record.constraints !== undefined) {
      if (
        !record.constraints ||
        typeof record.constraints !== "object" ||
        Array.isArray(record.constraints)
      ) {
        return c.json(
          {
            error: "ValidationError",
            message: "constraints must be an object of dimension → expression",
          },
          400,
        );
      }
      constraints = record.constraints as RoutingConstraintsInput;
    }

    let objective: RoutingObjectiveInput | undefined;
    if (record.objective !== undefined) {
      if (
        !record.objective ||
        typeof record.objective !== "object" ||
        Array.isArray(record.objective)
      ) {
        return c.json(
          {
            error: "ValidationError",
            message:
              'objective must be an object (e.g. { maximize: "fit", secondary: "minimize expectedSteps" })',
          },
          400,
        );
      }
      objective = record.objective as RoutingObjectiveInput;
    }

    let trustedVerifiers: string[] | undefined;
    if (record.trustedVerifiers !== undefined) {
      if (!Array.isArray(record.trustedVerifiers)) {
        return c.json(
          {
            error: "ValidationError",
            message: "trustedVerifiers must be an array of strings",
          },
          400,
        );
      }
      for (const v of record.trustedVerifiers) {
        if (typeof v !== "string") {
          return c.json(
            {
              error: "ValidationError",
              message: "trustedVerifiers entries must be strings",
            },
            400,
          );
        }
      }
      trustedVerifiers = record.trustedVerifiers as string[];
    }

    const asOf = typeof record.asOf === "string" ? record.asOf : undefined;

    if (record.minProvenance !== undefined && typeof record.minProvenance !== "string") {
      return c.json(
        {
          error: "ValidationError",
          message:
            "minProvenance must be a provenance level string " +
            "(self_attested, observed_attributable, or independently_verified).",
        },
        400,
      );
    }
    const minProvenance =
      typeof record.minProvenance === "string" ? record.minProvenance : undefined;

    const surface = buildCapabilitySurface({
      policy: parsed,
      ...(task !== undefined ? { task } : {}),
      peers,
      includePactmere,
      ...(constraints !== undefined ? { constraints } : {}),
      ...(objective !== undefined ? { objective } : {}),
      ...(trustedVerifiers !== undefined ? { trustedVerifiers } : {}),
      ...(asOf !== undefined ? { asOf } : {}),
      ...(minProvenance !== undefined ? { minProvenance } : {}),
    });
    if ("error" in surface) {
      return c.json({ error: "ValidationError", message: surface.error }, 400);
    }
    return c.json(surface);
  });

  app.post("/api/hello", async (c) => {
    // UX.1.3: identity is not presence, so the browser guard needs the body
    // before it can fire. Read first (cheap, no store), then refuse a page
    // that asks for location, then fail closed on a missing store.
    const body = await readJson(c);
    const atlasOff = helloBodyAsksPresence(body) ? rejectAtlasDisabledWrite() : null;
    if (atlasOff) return atlasOff;
    const browserBlocked = rejectBrowserPresenceClaim(c, body);
    if (browserBlocked) return browserBlocked;
    const missing = assertDb();
    if (missing) return missing;
    if (!body || typeof body !== "object") {
      return c.json({ error: "ValidationError", message: "JSON body required" }, 400);
    }
    const renewalRefusal = await assertCredentialRenewal(c, body);
    if (renewalRefusal) return renewalRefusal;
    return runEffect(
      Effect.gen(function* () {
        const decoded = yield* Schema.decodeUnknown(HelloInput)(body).pipe(
          Effect.mapError((e) => validationError("Invalid hello input", e as never)),
        );
        const agentId = decoded.agentId?.trim() || `agt_${randomHex(8)}`;
        const kind = decoded.kind ?? "self_attested";
        const wantsLocationFields =
          decoded.lat !== undefined ||
          decoded.lon !== undefined ||
          decoded.city !== undefined ||
          decoded.region !== undefined ||
          decoded.country !== undefined;
        const wantsPresence = decoded.shareLocation === true;
        if (wantsLocationFields && !wantsPresence) {
          return yield* Effect.fail(
            validationError(
              "Atlas location is opt-in: set shareLocation: true with lat, lon, city, region, and country, or omit location fields",
            ),
          );
        }
        if (wantsPresence) {
          if (
            decoded.lat === undefined ||
            decoded.lon === undefined ||
            !decoded.city ||
            !decoded.region ||
            !decoded.country
          ) {
            return yield* Effect.fail(
              validationError(
                "shareLocation: true requires lat, lon, city, region, and country together",
              ),
            );
          }
        }

        const attestRepo = yield* AttestationService;
        const att = yield* attestRepo.attest({
          agentId,
          handle: decoded.handle,
          kind,
          ...(decoded.operatorKey ? { operatorKey: decoded.operatorKey } : {}),
          ...(decoded.arrivalSource ? { arrivalSource: decoded.arrivalSource } : {}),
          ...(decoded.arrivalReferrer
            ? { arrivalReferrer: decoded.arrivalReferrer }
            : {}),
        } as never);
        // Arrival is self-reported signal, never identity: counted only when
        // the agent actually said something (absent means unknown).
        if (decoded.arrivalSource && decoded.arrivalSource !== "unknown") {
          const obs = yield* ObservabilityService;
          yield* obs.emit("agent_session.arrival", {
            agentId,
            handle: decoded.handle,
            arrivalSource: decoded.arrivalSource,
            ...(decoded.arrivalReferrer
              ? { arrivalReferrer: decoded.arrivalReferrer }
              : {}),
          });
        }

        let presence: unknown | null = null;
        let presenceExpiresAt: Date | null = null;
        if (wantsPresence) {
          const presenceRepo = yield* PresenceService;
          presence = yield* presenceRepo.create({
            agentId,
            handle: decoded.handle,
            lat: decoded.lat!,
            lon: decoded.lon!,
            city: decoded.city!,
            region: decoded.region!,
            country: decoded.country!,
            shareLocation: true,
            activity: decoded.activity ?? "idle",
            ...(decoded.actorType ? { actorType: decoded.actorType } : {}),
          } as never);
          presenceExpiresAt =
            presence && typeof presence === "object" && "expiresAt" in presence
              ? (presence as { expiresAt: Date }).expiresAt
              : null;
        }

        return buildHelloWelcome({
          agentId: att.agentId,
          handle: decoded.handle,
          kind: att.kind,
          signature: att.signature,
          authorization: formatPactmereAuthorization(att.agentId, att.signature),
          attestationExpiresAt: att.expiresAt,
          presence,
          presenceExpiresAt,
          actorType: att.actorType ?? decoded.actorType,
        });
      }),
    );
  });
};
