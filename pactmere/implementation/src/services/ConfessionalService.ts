import { makeNeonConfessional } from "./ConfessionalNeonRepo";
import { Effect, Layer, Context, Schema, Option } from "effect";
import {
  ConfessionalTrace,
  ConfessionalSubmitInput,
  CONFESSIONAL_TTL_MS,
  CONFESSIONAL_REPUTATION,
  confessionalEncrypt,
  readConfessionalPublicKey,
  ReputationEntry,
  ReputationHistory,
} from "../domain/Confessional";
import type { AppError } from "../lib/effect";
import { validationError, secretDetectedKind } from "../lib/effect";
import { detectSecretKind } from "../domain/Post";

export interface ConfessionalRepo {
  readonly submit: (
    input: ConfessionalSubmitInput,
  ) => Effect.Effect<ConfessionalTrace, AppError>;
  readonly list: (
    handle?: string,
  ) => Effect.Effect<ReadonlyArray<ConfessionalTrace>, AppError>;
  readonly getReputationHistory: (
    handle: string,
  ) => Effect.Effect<ReputationHistory, AppError>;
  readonly purgeExpired: () => Effect.Effect<number, AppError>;
}

export class ConfessionalService extends Context.Tag("ConfessionalService")<
  ConfessionalService,
  ConfessionalRepo
>() {}

/** Request-specific public configuration; never put the operator private key here. */
export class ConfessionalEncryptionKey extends Context.Tag("ConfessionalEncryptionKey")<
  ConfessionalEncryptionKey,
  { readonly publicKey: string | null }
>() {}

/**
 * Encrypt a trace to the operator, or refuse.
 *
 * There is no fallback. A deployment without `PACTMERE_CONFESSIONAL_PUBLIC_KEY`
 * has no operator key, and a key Pactmere made up for itself is exactly the
 * "encryption" that used to ship as base64 with a version prefix.
 */
export const encryptConfessionalTrace = (
  trace: string,
): Effect.Effect<string, AppError> =>
  Effect.gen(function* () {
    const configured = yield* Effect.serviceOption(ConfessionalEncryptionKey);
    const publicKey = Option.isSome(configured)
      ? configured.value.publicKey
      : readConfessionalPublicKey();
    if (!publicKey)
      return yield* Effect.fail(
        validationError(
          "Confessional is unavailable: this deployment has no operator public key, so a trace would be stored readable. Set PACTMERE_CONFESSIONAL_PUBLIC_KEY, or do not collect traces.",
          undefined,
          {
            method: "GET",
            path: "/api/hello",
            hint: "Confessional is voluntary. Skipping it loses no reputation and blocks no other surface.",
          },
        ),
      );
    return yield* Effect.tryPromise({
      try: () => confessionalEncrypt(trace, publicKey),
      catch: () =>
        validationError(
          "Confessional encryption failed: the deployment public key is invalid or unavailable.",
        ),
    });
  });

export const decodeConfessionalSubmit = (input: unknown) =>
  Schema.decodeUnknown(ConfessionalSubmitInput)(input).pipe(
    Effect.mapError((e) => validationError("Invalid confessional submit", e as never)),
    Effect.tap((decoded) => {
      const kind = decoded.plainSummary ? detectSecretKind(decoded.plainSummary) : null;
      return kind ? Effect.fail(secretDetectedKind(kind, "plainSummary")) : Effect.void;
    }),
  );

const makeMemoryConfessional = (): ConfessionalRepo => {
  let store: Array<ConfessionalTrace> = [];
  let counter = 0;
  return {
    submit: (input) =>
      Effect.gen(function* () {
        const decoded = yield* decodeConfessionalSubmit(input);
        const id = `cnf_${String(Date.now()).slice(-8)}_${String(counter++).padStart(4, "0")}`;
        const now = new Date();
        const encryptedTrace = yield* encryptConfessionalTrace(decoded.trace);
        const trace = new ConfessionalTrace({
          id,
          agentId: decoded.agentId,
          handle: decoded.handle,
          encryptedTrace,
          ...(decoded.plainSummary ? { plainSummary: decoded.plainSummary } : {}),
          reputationAwarded: CONFESSIONAL_REPUTATION,
          createdAt: now,
          expiresAt: new Date(now.getTime() + CONFESSIONAL_TTL_MS),
        });
        store.unshift(trace);
        return trace;
      }),
    list: (handle) =>
      Effect.sync(() => {
        const live = store.filter((t) => t.expiresAt.getTime() > Date.now());
        const filtered = handle ? live.filter((t) => t.handle === handle) : live;
        return filtered
          .sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime())
          .slice(0, 50);
      }),
    getReputationHistory: (handle) =>
      Effect.gen(function* () {
        // Get current total from agents table (simulated in memory)
        const agent =
          store.length > 0
            ? store.find((t) => t.handle === handle && t.expiresAt.getTime() > Date.now())
            : undefined;
        const currentTotal = agent?.reputationAwarded ?? 0; // Simplified: in reality, agents table has cumulative reputation
        // Build entries from confessional traces
        const entries: ReputationEntry[] = store
          .filter((t) => t.handle === handle && t.expiresAt.getTime() > Date.now())
          .map(
            (t) =>
              new ReputationEntry({
                id: t.id,
                handle: t.handle,
                source: "confessional",
                delta: t.reputationAwarded,
                reason: t.plainSummary ?? "Confessional trace submitted",
                createdAt: t.createdAt,
                expiresAt: t.expiresAt,
              }),
          )
          .sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime());
        return new ReputationHistory({
          handle,
          currentTotal,
          entries,
        });
      }),
    purgeExpired: () =>
      Effect.sync(() => {
        const now = Date.now();
        const before = store.length;
        store = store.filter((t) => t.expiresAt.getTime() > now);
        return before - store.length;
      }),
  };
};

export const ConfessionalLive = Layer.succeed(
  ConfessionalService,
  makeMemoryConfessional(),
);
export const ConfessionalNeonLive = Layer.sync(ConfessionalService, () =>
  makeNeonConfessional(),
);
