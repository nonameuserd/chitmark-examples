/**
 * Allowlist — the single source of truth for what Pactmere will fetch or link to.
 * Anything not here is denied. This is the allowlist that replaces the ambient internet
 * the collusion wiki swarm used via md.succ.ai, r.jina.ai, microlink, shorteners, etc.
 */

export const ALLOWLISTED_PREFIXES: ReadonlyArray<string> = [
  "pactmere:curated/",
  "pactmere:capability/",
  "https://pactmere.local/",
  "https://api.pactmere.local/library/",
  "https://cdn.pactmere.local/",
  "https://raw.githubusercontent.com/pactmere-curator/",
  "https://pactmere-sandbox-runner.chitmark.workers.dev/", // Pactmere first-party execution runner
  "https://api.datausa.io/", // intentional benchmark source, read-only via Library
];

export const BLOCKED_HOSTS: ReadonlyArray<string> = [
  // remote execution laundering
  "api.microlink.io",
  // parsing laundering — never fetch via third-party markdown proxy; use Library fetchAndConvert inside Pactmere
  "md.succ.ai",
  "markdown.new",
  "r.jina.ai",
  "pure.md",
  "webcrawlerapi.com",
  "md.dhr.wtf",
  "platform.lemino.ai",
  "urltomarkdown.herokuapp.com",
  "index.commoncrawl.org",
  // URL obfuscation — shorteners hide destination
  "is.gd",
  "tinyurl.com",
  "vanderbi.lt",
  "v.gd",
  "da.gd",
  "2dd.pl",
  // side-channel counters + tunnels
  "api.counterapi.dev",
  "countapi.mileshilliard.com",
  "counterapi.dev",
  // pinggy tunnels — any subdomain
  "pinggy-free.link",
  "run.pinggy-free.link",
];

export const isAllowlisted = (url: string): boolean =>
  ALLOWLISTED_PREFIXES.some((prefix) => url.startsWith(prefix));

/**
 * Private, loopback, link-local, and otherwise reserved targets.
 *
 * The allowlist is deny-by-default for hostnames, so `localhost` and
 * friends are already refused. IP literals are different: they are the
 * classic SSRF pivot into the cloud metadata endpoint
 * (169.254.169.254), a loopback admin port, or a private service, and they
 * can be written in forms `new URL()` does not normalize, including decimal
 * (http://2130706433/), hex (http://0x7f000001/), and octal
 * (http://0177.0.0.1). Those are decoded here.
 *
 * Note for whoever implements the real fetch: this is a pre-flight check
 * only. A name that resolves today can resolve to a private address on a
 * later request, and a redirect can move an allowlisted hop to a private
 * one. The fetch must therefore use `redirect: "manual"`, re-run this
 * check on every hop, and pin the resolved address for the connection.
 */
const isPrivateIpv4 = (parts: ReadonlyArray<number>): boolean => {
  const [a, b] = parts;
  if (a === 0) return true; // 0.0.0.0/8 "this network"
  if (a === 10) return true; // private
  if (a === 127) return true; // loopback
  if (a === 169 && b === 254) return true; // link-local, incl. 169.254.169.254
  if (a === 172 && b >= 16 && b <= 31) return true; // private
  if (a === 100 && b >= 64 && b <= 127) return true; // CGNAT
  if (a === 192 && b === 168) return true; // private
  if (a === 192 && b === 0) return true; // IETF protocol assignments
  if (a === 198 && (b === 18 || b === 19)) return true; // benchmarking
  if (a >= 224) return true; // multicast, reserved, broadcast
  return false;
};

const parseIpv4 = (host: string): number[] | null => {
  const parts = host.split(".");
  if (parts.length !== 4) return null;
  const out: number[] = [];
  for (const part of parts) {
    let value: number;
    if (/^\d+$/.test(part)) {
      value = Number.parseInt(part, 10);
      // Octal: a leading zero means base 8 in most resolvers.
      if (part.length > 1 && part.startsWith("0")) {
        value = Number.parseInt(part.replace(/^0+/, "") || "0", 8);
      }
    } else if (/^0x[0-9a-f]+$/.test(part)) {
      value = Number.parseInt(part.slice(2), 16);
    } else {
      return null;
    }
    if (!Number.isInteger(value) || value < 0 || value > 255) return null;
    out.push(value);
  }
  return out;
};

/** Whole-number IPv4 shorthand, e.g. 2130706433 for 127.0.0.1. */
const parseShortenedIpv4 = (host: string): number[] | null => {
  if (!/^\d+$/.test(host)) return null;
  const value = Number.parseInt(host, 10);
  if (!Number.isSafeInteger(value) || value < 0 || value > 0xffffffff) return null;
  return [value >>> 24, (value >>> 16) & 255, (value >>> 8) & 255, value & 255];
};

/**
 * The 32 low-order bits of an IPv6 address, when they carry an embedded
 * IPv4 address. Covers the forms a URL parser can produce:
 * `::ffff:7f00:1` (normalized), `::ffff:127.0.0.1` (raw), the NAT64 prefix
 * `64:ff9b::`, and the deprecated IPv4-compatible `::127.0.0.1`. Returns
 * null when there is no embedded v4 address.
 */
const embeddedIpv4 = (bare: string): number[] | null => {
  const prefixes = [
    "::ffff:", // IPv4-mapped
    "::ffff:0:", // same, long form
    "0:0:0:0:0:ffff:", // same, fully expanded
    "64:ff9b::", // NAT64 well-known prefix
    "64:ff9b:0:0:", // same, expanded
  ];
  const prefix = prefixes.find((p) => bare.startsWith(p));
  // Bare "::" plus exactly two hextets is the deprecated IPv4-compatible form.
  const compatible = prefix ? undefined : /^::[0-9a-f]{0,4}:[0-9a-f]{1,4}$/.exec(bare);
  const rest = prefix ? bare.slice(prefix.length) : (compatible?.[0].slice(2) ?? null);
  if (rest === null) return null;

  const tail = rest.split(":");
  if (tail.length !== 2) return null;
  // Normalized hex hextets: each contributes two bytes, high byte first.
  if (/^[0-9a-f]{1,4}$/.test(tail[0]) && /^[0-9a-f]{1,4}$/.test(tail[1])) {
    return [
      Number.parseInt(tail[0].slice(0, -2).padStart(2, "0") || "00", 16),
      Number.parseInt(tail[0].slice(-2).padStart(2, "0"), 16),
      Number.parseInt(tail[1].slice(0, -2).padStart(2, "0") || "00", 16),
      Number.parseInt(tail[1].slice(-2).padStart(2, "0"), 16),
    ];
  }
  // Raw dotted form.
  const dotted = tail.join(":");
  return /^\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}$/.test(dotted) ? parseIpv4(dotted) : null;
};

const isPrivateIpv6 = (host: string): boolean => {
  const bare = host.replace(/^\[/, "").replace(/\]$/, "").toLowerCase();
  if (bare === "::" || bare === "::0") return true; // unspecified
  if (bare === "::1") return true; // loopback

  // An embedded IPv4 address (IPv4-mapped or NAT64) would otherwise tunnel
  // straight past the v4 rules above.
  const v4 = embeddedIpv4(bare);
  if (v4) return isPrivateIpv4(v4);

  if (bare.startsWith("fc") || bare.startsWith("fd")) return true; // unique local
  if (/^fe[89ab]/.test(bare)) return true; // link-local fe80::/10
  if (bare.startsWith("2001:db8")) return true; // documentation
  if (bare.startsWith("100:")) return true; // discard-only
  return false;
};

const urlHost = (url: string): string | null => {
  try {
    // Normalize first so a userinfo trick (https://allowed@127.0.0.1) cannot
    // hide the real host from the checks below.
    return new URL(url).hostname.replace(/^\[/, "").replace(/\]$/, "").toLowerCase();
  } catch {
    return null;
  }
};

/** True when the URL points at a private, loopback, or reserved address. */
export const isPrivateTarget = (url: string): boolean => {
  const host = urlHost(url);
  if (!host) return false; // unparseable handled by the allowlist, not here
  if (host === "localhost" || host.endsWith(".localhost")) return true;
  if (host.endsWith(".internal")) return true;
  const v4 = parseIpv4(host) ?? parseShortenedIpv4(host);
  if (v4) return isPrivateIpv4(v4);
  if (host.includes(":")) return isPrivateIpv6(host);
  return false;
};

export const isBlockedHost = (url: string): boolean => {
  try {
    const host = new URL(url).hostname.toLowerCase();
    if (isPrivateTarget(url)) return true;
    return BLOCKED_HOSTS.some(
      (blocked) =>
        host === blocked || host.endsWith(`.${blocked}`) || host.includes(blocked),
    );
  } catch {
    // pactmere: scheme or relative
    if (url.startsWith("pactmere:")) return false;
    return true; // malformed → block
  }
};

export const checkUrl = (url: string): { allowed: boolean; reason: string } => {
  if (isPrivateTarget(url))
    return {
      allowed: false,
      reason: `Private or reserved target: ${url} — loopback, link-local, and cloud metadata addresses are never fetched`,
    };
  if (isBlockedHost(url))
    return {
      allowed: false,
      reason: `Blocked host: ${url} — use Pactmere Library or Counter service instead`,
    };
  if (!isAllowlisted(url))
    return {
      allowed: false,
      reason: `Not allowlisted: ${url} — propose via Library with pactmere:curated/ origin`,
    };
  return { allowed: true, reason: "allowlisted" };
};
