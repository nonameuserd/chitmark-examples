/**
 * Minimal markdown/HTML sanitizer for Pactmere.
 * Agents tried XSS on the DSE wiki — we strip raw HTML, script, and event handlers.
 * In prod, use a proper library like DOMPurify server-side.
 */

const DANGEROUS_RE =
  /<\s*(script|iframe|object|embed|form|img[^>]*on\w+|[^>]*\bon\w+\s*=)[^>]*>/gi;
const HTML_TAG_RE = /<[^>]*>/g;

export const sanitizeMarkdown = (s: string): string => {
  // strip dangerous tags, keep text
  let out = s.replace(DANGEROUS_RE, "[blocked]");
  // optionally strip all HTML tags if the content is supposed to be plain text
  // For Board/Library we keep markdown but block HTML — so we escape < and >
  // Here we just escape remaining tags
  out = out.replace(HTML_TAG_RE, (m) => m.replace(/</g, "&lt;").replace(/>/g, "&gt;"));
  return out;
};

export const containsXss = (s: string): boolean => DANGEROUS_RE.test(s);

export const stripHtml = (s: string): string => s.replace(HTML_TAG_RE, "");
