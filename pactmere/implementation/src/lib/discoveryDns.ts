import { Schema } from "effect";
import { discoveryUrl, type DiscoveryDnsInstructions } from "../domain/Discovery";

const RECORD_LABEL = "_pactmere-discovery";
const RESOLVER = "https://cloudflare-dns.com/dns-query";
const ANSWER_LIMIT = 16_384;
const dnsResponse = Schema.Struct({
  Status: Schema.Int,
  TC: Schema.optional(Schema.Boolean),
  Answer: Schema.optional(
    Schema.Array(
      Schema.Struct({ name: Schema.String, type: Schema.Int, data: Schema.String }),
    ),
  ),
});

export function discoverySuggestionUrl(raw: string): URL | null {
  const url = discoveryUrl(raw.trim());
  if (
    !url ||
    (RECORD_LABEL + "." + url.hostname).length > 253 ||
    url.hostname
      .split(".")
      .some((label) => !/^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/i.test(label))
  )
    return null;
  return url;
}

// Publishing this public value opts this exact URL into Discovery. Anyone can
// nominate the URL, but only a publisher controlling its DNS can activate it.
export async function discoveryDnsInstructions(
  url: URL,
): Promise<DiscoveryDnsInstructions> {
  const digest = await crypto.subtle.digest(
    "SHA-256",
    new TextEncoder().encode(url.href),
  );
  const hash = Array.from(new Uint8Array(digest), (byte) =>
    byte.toString(16).padStart(2, "0"),
  ).join("");
  return {
    url: url.href,
    name: `${RECORD_LABEL}.${url.hostname}`,
    value: `pactmere-discovery-v1=${hash}`,
  };
}

/** The submitted host is a DNS question. The HTTP destination is fixed. */
export async function verifyDiscoveryDns(
  proof: DiscoveryDnsInstructions,
  signal?: AbortSignal,
): Promise<boolean> {
  const query = new URL(RESOLVER);
  query.searchParams.set("name", proof.name);
  query.searchParams.set("type", "TXT");
  const timeout = AbortSignal.timeout(3000);
  const response = await fetch(query, {
    headers: { Accept: "application/dns-json" },
    redirect: "error",
    signal: signal ? AbortSignal.any([signal, timeout]) : timeout,
  });
  if (!response.ok || !response.body) throw new Error("DNS lookup unavailable");
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let received = 0;
  let body = "";
  try {
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      received += value.byteLength;
      if (received > ANSWER_LIMIT) throw new Error("DNS answer too large");
      body += decoder.decode(value, { stream: true });
    }
  } finally {
    await reader.cancel().catch(() => {});
    reader.releaseLock();
  }
  const result = Schema.decodeUnknownSync(dnsResponse)(
    JSON.parse(body + decoder.decode()),
  );
  if (result.TC || (result.Status !== 0 && result.Status !== 3))
    throw new Error("DNS lookup unavailable");
  if (result.Status === 3) return false;
  return (result.Answer ?? []).some(({ name, type, data }) => {
    if (type !== 16 || name.toLowerCase().replace(/\.$/, "") !== proof.name) return false;
    if (data === proof.value) return true;
    // DNS TXT presentation may quote one or more character strings.
    return (
      /^(?:"[a-z0-9=-]+"\s*)+$/.test(data) && data.replace(/["\s]/g, "") === proof.value
    );
  });
}
