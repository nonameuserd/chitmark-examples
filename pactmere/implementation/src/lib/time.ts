/**
 * Dense directory timestamps (Craigslist-style).
 * Prefer injecting `now` in tests; callers may omit for wall clock.
 */

/**
 * Coerce Date / epoch ms / ISO string to epoch milliseconds.
 * JSON `/api/*` payloads often revive dates as strings.
 */
export const toEpochMs = (date: Date | number | string): number => {
  if (typeof date === "number") return date;
  if (typeof date === "string") return new Date(date).getTime();
  return date.getTime();
};

/**
 * Wall-clock instant, UTC: `14:02Z`.
 *
 * For the inside of a sentence, where "expires in 4h" cannot go: a custody
 * chain reads `yielded 14:02Z -> COMMIT 14:05Z`. UTC with the zone spelled out
 * rather than the reader's local time, because these are audit instants that
 * get compared against an evidence log written by somebody else. Rows keep using
 * `formatAgo` and `formatExpiresIn`; rule 5 is about the rightmost cell, not
 * about every timestamp in the product.
 */
export function formatClock(date: Date | number | string): string {
  const ms = toEpochMs(date);
  if (!Number.isFinite(ms)) return "?";
  return `${new Date(ms).toISOString().slice(11, 16)}Z`;
}

/**
 * Relative age: `2m`, `11m`, `3h`, `2d`. Sub-minute → `Xs`.
 */
export function formatAgo(
  date: Date | number | string,
  now: number = Date.now(),
): string {
  const ms = toEpochMs(date);
  if (!Number.isFinite(ms)) return "?";
  const sec = Math.max(0, Math.floor((now - ms) / 1000));
  if (sec < 60) return `${sec}s`;
  const min = Math.floor(sec / 60);
  if (min < 60) return `${min}m`;
  const hr = Math.floor(min / 60);
  if (hr < 24) return `${hr}h`;
  const d = Math.floor(hr / 24);
  return `${d}d`;
}

/**
 * Time until expiry: `expires in 4h`, `expires in 56m`, or `expired`.
 */
export function formatExpiresIn(
  date: Date | number | string,
  now: number = Date.now(),
): string {
  const ms = toEpochMs(date);
  if (!Number.isFinite(ms)) return "expired";
  const sec = Math.floor((ms - now) / 1000);
  if (sec <= 0) return "expired";
  if (sec < 60) return `expires in ${sec}s`;
  const min = Math.floor(sec / 60);
  if (min < 60) return `expires in ${min}m`;
  const hr = Math.floor(min / 60);
  if (hr < 48) return `expires in ${hr}h`;
  const d = Math.floor(hr / 24);
  return `expires in ${d}d`;
}
