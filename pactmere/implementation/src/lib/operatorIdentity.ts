/**
 * UX.5.3: operator attribution, and what it is honestly worth.
 *
 * The plan says this plainly: attributing an operator action to a person needs
 * a real operator identity, and this is the one place where "add SSO" is not
 * gold-plating. Until that exists, the floor is not silence. The floor is a
 * **declared** name with its basis written down next to it.
 *
 * So every operator action carries two fields:
 *
 * - `operator`: who took it, either a name the key holder declared or the
 *   literal `unnamed key holder`.
 * - `operatorBasis`: what kind of claim that name is. `declared`, meaning the
 *   holder asserted it with no verification behind it. There is no
 *   `authenticated` value here, and adding one without an identity system
 *   behind it would be a lie the audit log repeats.
 *
 * The unnamed case is spelled out rather than blank. A blank field reads as
 * "we did not capture it", which is exactly the ambiguity that makes an audit
 * log untrustworthy; a sentence reads as what it is.
 *
 * This module holds the wording because four callers must agree on it: the SPA
 * header, the shell lock, the server-side request reader, and the export. It
 * imports nothing.
 */

/** Header the declared principal travels on. Never trusted without the key. */
export const OPERATOR_PRINCIPAL_HEADER = "X-Pactmere-Operator";

/** Longest declared name accepted. Handles are 32; a person is not a handle. */
export const OPERATOR_NAME_MAX = 64;

/** The value recorded when the key holder declared no name. */
export const UNNAMED_KEY_HOLDER = "unnamed key holder";

/**
 * A declared name is asserted, not authenticated. There is deliberately no
 * third option: an audit record must never imply more than the system knows.
 */
export type OperatorBasis = "declared" | "unnamed key holder";

export type OperatorAttribution = {
  readonly operator: string;
  readonly operatorBasis: OperatorBasis;
};

/**
 * Normalize a declared name. Control characters and interior runs of
 * whitespace go, because this value is printed into audit records and exports
 * and a record should not be able to forge its own layout.
 */
export function sanitizeOperatorName(raw: string): string {
  return raw
    .replace(/[\x00-\x1f\x7f]/g, "")
    .trim()
    .replace(/\s+/g, " ")
    .slice(0, OPERATOR_NAME_MAX);
}

/**
 * The attribution to record. An absent or empty name becomes the unnamed key
 * holder, never a blank.
 */
export function resolveAttribution(name: string | null | undefined): OperatorAttribution {
  const declared = sanitizeOperatorName(name ?? "");
  return declared
    ? { operator: declared, operatorBasis: "declared" }
    : { operator: UNNAMED_KEY_HOLDER, operatorBasis: "unnamed key holder" };
}

/**
 * The sentence the export carries about its own attribution basis. It exists
 * so the document states the weakness before a reader has to notice it.
 */
export const ATTRIBUTION_DISCLOSURE =
  "Operator actions were authorized by the shared operator key. The operator " +
  "field is a name the key holder declared, not an authenticated identity, " +
  "and no per-person identity system is in place. An incident review that " +
  "requires knowing which human held the key cannot be answered by this file.";
