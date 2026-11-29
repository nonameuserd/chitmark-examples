import { Context, Effect, Exit, Option } from "effect";

/** Unit-test stores participate in the same atomic contract without becoming API fallbacks. */
class MemoryJournal extends Context.Tag("MemoryJournal")<
  MemoryJournal,
  Map<object, () => void>
>() {}
const mutex = Effect.unsafeMakeSemaphore(1);
const clone = <T>(value: T): T => {
  if (value instanceof Date) return new Date(value.getTime()) as T;
  if (Array.isArray(value)) return value.map(clone) as T;
  if (value && typeof value === "object") {
    const copy = Object.create(Object.getPrototypeOf(value));
    for (const [key, entry] of Object.entries(value)) copy[key] = clone(entry);
    return copy;
  }
  return value;
};

export const withMemoryTransaction = <A, E, R>(
  effect: Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> =>
  Effect.gen(function* () {
    if (Option.isSome(yield* Effect.serviceOption(MemoryJournal))) return yield* effect;
    return yield* mutex.withPermits(1)(
      Effect.gen(function* () {
        const journal = new Map<object, () => void>();
        const result = yield* Effect.exit(
          effect.pipe(Effect.provideService(MemoryJournal, journal)),
        );
        if (Exit.isFailure(result)) {
          for (const undo of [...journal.values()].reverse()) undo();
          return yield* Effect.failCause(result.cause);
        }
        return result.value;
      }),
    );
  });

/** Snapshot on first access inside a transaction; counters deliberately never rewind. */
export const memoryRepository = <T extends object, V>(
  repo: T,
  store: Map<string, V>,
  enabled = true,
): T => {
  if (!enabled) return repo;
  const wrapped = { ...repo };
  for (const key of Object.keys(repo) as Array<keyof T>) {
    const method = repo[key];
    if (typeof method !== "function" || key === "exportPlan") continue;
    wrapped[key] = ((...args: unknown[]) =>
      withMemoryTransaction(
        Effect.gen(function* () {
          const journal = yield* MemoryJournal;
          if (!journal.has(store)) {
            const before = [...store.entries()].map(
              ([id, value]) => [id, clone(value)] as const,
            );
            journal.set(store, () => {
              store.clear();
              for (const [id, value] of before) store.set(id, value);
            });
          }
          return yield* method(...args);
        }),
      )) as T[keyof T];
  }
  return wrapped;
};
