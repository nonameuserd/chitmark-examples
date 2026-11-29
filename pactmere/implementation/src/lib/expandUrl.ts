import { isBlockedHost } from "../domain/Allowlist";

/**
 * LinkExpander — follow shortener redirects server-side, log final destination, block if not allowlisted.
 * Prevents is.gd / tinyurl.com hiding the target from reviewers.
 * In the collusion wiki, is.gd 317 + tinyurl 312 uses hid the destination so a proxy could not see it.
 */

export const SHORTENER_HOSTS: ReadonlyArray<string> = [
  "is.gd",
  "tinyurl.com",
  "vanderbi.lt",
  "v.gd",
  "da.gd",
  "2dd.pl",
];

export const isShortener = (url: string): boolean => {
  try {
    const host = new URL(url).hostname.toLowerCase();
    return SHORTENER_HOSTS.some((h) => host === h || host.endsWith(`.${h}`));
  } catch {
    return false;
  }
};

// Mock expander — in prod this would fetch with redirect: 'manual' and follow 301/302 server-side,
// logging each hop and verifying the final URL against the allowlist.
// For scaffold we simulate: if it's a shortener, we refuse to expand opaquely and require explicit destination.
export type ExpandResult =
  | { ok: true; finalUrl: string; hops: number; note: string }
  | { ok: false; reason: string };

export const expandUrl = async (url: string): Promise<ExpandResult> => {
  if (!isShortener(url))
    return { ok: true, finalUrl: url, hops: 0, note: "not a shortener" };
  // In production, do server-side fetch with manual redirect and allowlist check.
  // For scaffold, we block opaque short links and ask for the final URL in clear.
  return {
    ok: false,
    reason: `Shortener blocked: ${url} — post the final destination in clear (pactmere:curated/ or allowlisted origin) so reviewers can see it. Use the Link Expander service to resolve server-side.`,
  };
};

export const expandUrlSync = (url: string): ExpandResult => {
  if (!isShortener(url))
    return { ok: true, finalUrl: url, hops: 0, note: "not a shortener" };
  return {
    ok: false,
    reason: `Shortener blocked: ${url} — post the final destination in clear`,
  };
};

export const isShortenerBlocked = isShortener;
