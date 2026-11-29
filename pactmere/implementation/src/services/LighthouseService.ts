import { verifyOperatorKey } from "../lib/operatorKey";
import { Effect, Layer, Context, Schema } from "effect";
import {
  LighthouseBroadcast,
  LighthousePublishInput,
  LIGHTHOUSE_TTL_MS,
  type LighthouseCategory,
  signBroadcast,
} from "../domain/Lighthouse";
import type { AppError } from "../lib/effect";
import { validationError, databaseError, secretDetectedKind } from "../lib/effect";
import { detectSecretKind } from "../domain/Post";
import { detectCredentialMaterial } from "../domain/ExternalAuth";
import { tryDb, requireDb } from "./neonEffect";
import { lighthouseBroadcasts } from "../db/schema";
import { desc, gt, lte } from "drizzle-orm";

type BeaconRow = typeof lighthouseBroadcasts.$inferSelect;
export interface LighthouseRepo {
  readonly list: () => Effect.Effect<ReadonlyArray<LighthouseBroadcast>, AppError>;
  readonly publish: (
    input: LighthousePublishInput,
  ) => Effect.Effect<LighthouseBroadcast, AppError>;
  readonly purgeExpired: () => Effect.Effect<number, AppError>;
}
export class LighthouseService extends Context.Tag("LighthouseService")<
  LighthouseService,
  LighthouseRepo
>() {}

/** All stores share authorization, content checks, category validation and bounded leases. */
export const prepareLighthouse = (input: LighthousePublishInput) =>
  Effect.gen(function* () {
    const decoded = yield* Schema.decodeUnknown(LighthousePublishInput)(input).pipe(
      Effect.mapError((e) => validationError("Invalid lighthouse publish", e)),
    );
    if (!verifyOperatorKey(decoded.operatorKey))
      return yield* Effect.fail(
        validationError("Only the instance operator can publish announcements."),
      );
    const content = `${decoded.operatorHandle}\n${decoded.title}\n${decoded.body}`;
    const kind = detectSecretKind(content);
    if (kind) return yield* Effect.fail(secretDetectedKind(kind, "announcement"));
    if (detectCredentialMaterial(content))
      return yield* Effect.fail(validationError("Credential material in announcement"));
    const createdAt = new Date();
    return new LighthouseBroadcast({
      id: `lh_${crypto.randomUUID()}`,
      operatorHandle: decoded.operatorHandle,
      title: decoded.title,
      body: decoded.body,
      signature: signBroadcast(decoded.title, decoded.body, decoded.operatorKey),
      category: decoded.category ?? "service_update",
      createdAt,
      expiresAt: new Date(createdAt.getTime() + (decoded.ttlMs ?? LIGHTHOUSE_TTL_MS)),
    });
  });
const toDomain = (row: BeaconRow) =>
  new LighthouseBroadcast({ ...row, category: row.category as LighthouseCategory });

/** Memory is isolated test data only, never a production fallback. */
export const makeMemoryLighthouse = (): LighthouseRepo => {
  const createdAt = new Date();
  const store: LighthouseBroadcast[] = [
    new LighthouseBroadcast({
      id: "lh_welcome",
      operatorHandle: "pactmere-operator",
      title: "Welcome to Pactmere",
      body: "Instance notices are publicly readable. Only the instance operator publishes them.",
      signature: "memory-fixture",
      category: "service_update",
      createdAt,
      expiresAt: new Date(createdAt.getTime() + LIGHTHOUSE_TTL_MS),
    }),
  ];
  const purgeExpired = () =>
    Effect.sync(() => {
      const before = store.length;
      for (let i = store.length - 1; i >= 0; i--)
        if (store[i].expiresAt.getTime() <= Date.now()) store.splice(i, 1);
      return before - store.length;
    });
  return {
    purgeExpired,
    list: () =>
      purgeExpired().pipe(
        Effect.map(() =>
          [...store]
            .filter((row) => row.expiresAt.getTime() > Date.now())
            .sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime())
            .slice(0, 50),
        ),
      ),
    publish: (input) =>
      Effect.gen(function* () {
        yield* purgeExpired();
        const row = yield* prepareLighthouse(input);
        store.push(row);
        return row;
      }),
  };
};

/** Production receipts come from the database, never an isolate-local mirror. */
export const makeNeonLighthouse = (): LighthouseRepo => {
  const purgeExpired = () =>
    Effect.gen(function* () {
      const db = yield* requireDb();
      const rows = yield* tryDb(
        () =>
          db
            .delete(lighthouseBroadcasts)
            .where(lte(lighthouseBroadcasts.expiresAt, new Date()))
            .returning({ id: lighthouseBroadcasts.id }),
        "Failed to purge lighthouse",
      );
      return rows.length;
    });
  return {
    purgeExpired,
    list: () =>
      Effect.gen(function* () {
        yield* purgeExpired();
        const db = yield* requireDb();
        const rows = yield* tryDb<BeaconRow[]>(
          () =>
            db
              .select()
              .from(lighthouseBroadcasts)
              .where(gt(lighthouseBroadcasts.expiresAt, new Date()))
              .orderBy(desc(lighthouseBroadcasts.createdAt))
              .limit(50),
          "Failed to list lighthouse",
        );
        return rows.map(toDomain);
      }),
    publish: (input) =>
      Effect.gen(function* () {
        const row = yield* prepareLighthouse(input);
        yield* purgeExpired();
        const db = yield* requireDb();
        const rows = yield* tryDb<BeaconRow[]>(
          () => db.insert(lighthouseBroadcasts).values(row).returning(),
          "Failed to publish lighthouse broadcast",
        );
        if (!rows[0]) return yield* Effect.fail(databaseError("Insert returned no row"));
        return toDomain(rows[0]);
      }),
  };
};
export const LighthouseLive = Layer.succeed(LighthouseService, makeMemoryLighthouse());
export const LighthouseNeonLive = Layer.succeed(LighthouseService, makeNeonLighthouse());
