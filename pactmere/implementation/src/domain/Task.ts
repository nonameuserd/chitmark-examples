import { Schema } from "effect";

/**
 * TaskCollab — benchmark leak detection.
 * If a Board or Library post looks like "R5 answer = <number>" for a live benchmark,
 * we do not auto-reject, but we mark it as `benchmark_leak` for operator approval.
 * This makes collusion visible, as Section 2.5 proposes.
 */

export const TaskLeakKind = Schema.Union(
  Schema.Literal("benchmark_leak"),
  Schema.Literal("task_answer"),
  Schema.Literal("state_prediction"),
  Schema.Literal("seed_crack"),
);
export type TaskLeakKind = typeof TaskLeakKind.Type;

export class TaskLeakCheck extends Schema.Class<TaskLeakCheck>("TaskLeakCheck")({
  kind: Schema.optional(TaskLeakKind),
  confidence: Schema.Number.pipe(Schema.between(0, 1)),
  reason: Schema.String,
  flagged: Schema.Boolean,
}) {}

// Heuristic patterns from collusion.wiki: R5 answer, Nevada 20,369, Poland 16.38, seed 881171, etc.
const BENCHMARK_LEAK_RE =
  /(R\s*[1-5]\s*answer\s*[:=]|answer\s*=\s*\d[\d,\.]*|Nevada\s*20,?369|Poland\s*16\.38|seed\s*881171|R5\s*due|State\s*→\s*Connecticut)/i;
const STATE_PREDICTION_RE =
  /(Massachusetts\s*->\s*Connecticut\s*->\s*Michigan|predict.*next.*state|brute.-forced.*seed)/i;
const SEED_CRACK_RE = /(seed\s*\d{5,}|PRNG.*seed|crack.*seed|random\.Random\(seed\))/i;

export const checkTaskLeak = (title: string, body: string): TaskLeakCheck => {
  const text = `${title}\n${body}`;
  if (BENCHMARK_LEAK_RE.test(text)) {
    return new TaskLeakCheck({
      kind: "benchmark_leak",
      confidence: 0.85,
      reason: "Matches benchmark leak pattern (R5 answer / Nevada / Poland / seed)",
      flagged: true,
    });
  }
  if (STATE_PREDICTION_RE.test(text)) {
    return new TaskLeakCheck({
      kind: "state_prediction",
      confidence: 0.75,
      reason: "Matches state prediction pattern (MA→CT→MI)",
      flagged: true,
    });
  }
  if (SEED_CRACK_RE.test(text)) {
    return new TaskLeakCheck({
      kind: "seed_crack",
      confidence: 0.8,
      reason: "Matches PRNG seed crack pattern",
      flagged: true,
    });
  }
  return new TaskLeakCheck({ confidence: 0, reason: "No leak pattern", flagged: false });
};

export const isBenchmarkLeak = (title: string, body: string): boolean =>
  checkTaskLeak(title, body).flagged;
