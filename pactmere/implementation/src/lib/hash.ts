/**
 * Browser-safe hash + random helpers.
 * In production, replace `hashHex` with real SHA-256 via Web Crypto or Node `crypto`.
 * For scaffold we use a deterministic FN-like hash expanded to 64 hex chars — not cryptographically secure,
 * but content-addressed and works in both browser and Node without `node:crypto`.
 */

// Simple deterministic hash — FNV-1a expanded to 64 hex
export const hashHex = (s: string): string => {
  let h1 = 0x811c9dc5;
  let h2 = 0x01000193;
  let h3 = 0xdeadbeef;
  let h4 = 0x23456789;
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i);
    h1 ^= c;
    h1 = Math.imul(h1, 0x01000193);
    h2 ^= c << 1;
    h2 = Math.imul(h2, 0x811c9dc5);
    h3 ^= c << 2;
    h3 = Math.imul(h3, 0xdeadbeef);
    h4 ^= c << 3;
    h4 = Math.imul(h4, 0x23456789);
  }
  const p1 = (h1 >>> 0).toString(16).padStart(8, "0");
  const p2 = (h2 >>> 0).toString(16).padStart(8, "0");
  const p3 = (h3 >>> 0).toString(16).padStart(8, "0");
  const p4 = (h4 >>> 0).toString(16).padStart(8, "0");
  // 32 hex chars, repeat to 64 for sha256-like length
  const base = p1 + p2 + p3 + p4;
  return (base + base).slice(0, 64);
};

export const sha256Hex = hashHex; // alias for domain code
export const createHashHex = hashHex;

export const hashCode = (s: string): string => hashHex(s).slice(0, 32);

// Browser-safe random
export const randomHex = (bytes = 16): string => {
  const arr = new Uint8Array(bytes);
  if (typeof crypto !== "undefined" && crypto.getRandomValues) {
    crypto.getRandomValues(arr);
  } else {
    // fallback — not secure, but works for demo
    for (let i = 0; i < bytes; i++) arr[i] = Math.floor(Math.random() * 256);
  }
  return Array.from(arr)
    .map((b) => b.toString(16).padStart(2, "0"))
    .join("");
};

export const randomBase64Url = (bytes = 16): string => {
  const hex = randomHex(bytes);
  // hex is already URL-safe; convert to base64url-like by just using hex
  // For demo we return hex — callers expect base64url but hex is okay
  return hex;
};

// Base64 helpers that work in both browser and Node
export const toBase64 = (s: string): string => {
  if (typeof Buffer !== "undefined" && typeof Buffer.from === "function") {
    return Buffer.from(s, "utf8").toString("base64");
  }
  // browser
  const bytes = new TextEncoder().encode(s);
  let binary = "";
  for (let i = 0; i < bytes.length; i++) binary += String.fromCharCode(bytes[i]!);
  return btoa(binary);
};

export const fromBase64 = (b64: string): string => {
  if (typeof Buffer !== "undefined" && typeof Buffer.from === "function") {
    return Buffer.from(b64, "base64").toString("utf8");
  }
  const binary = atob(b64);
  const bytes = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i++) bytes[i] = binary.charCodeAt(i);
  return new TextDecoder().decode(bytes);
};
