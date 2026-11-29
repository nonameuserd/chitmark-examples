import { Effect } from "effect";
import { WorldLedgerRow, worldShellOf, type WorldShell } from "../domain/World";
import { deriveWorldVerdict, worldAdmission } from "../domain/EnterprisePactmere";
import { identityLevelFromAttestationKind } from "../domain/IdentityLevel";
import type { AttestationKind } from "../domain/Attestation";
import { AttestationService } from "./AttestationService";
import { WorldService } from "./WorldService";
import { configuredPolicy, deploymentView } from "../lib/deployment";
import { type AppError } from "../lib/effect";

/**
 * UX.2.1: the ledger read.
 *
 * A composed read rather than a fourth `WorldRepo` method, and the reasoning is
 * the one `buildWorldSnapshot` already set: the World row knows what it is, and
 * nothing about it. Who the owner *is* lives in attestation state; whether the
 * World would be allowed here lives in deployment policy. Putting either on
 * `WorldRepo` would make every World layer depend on a second domain, and a
 * layer that forgot one would return a shell quietly claiming something it
 * never checked.
 *
 * Three reads, then a projection:
 *
 *   - `WorldService.list` gives the shells, already ordered and capped by the
 *     store (50, newest first).
 *   - `AttestationService.getKindsByHandles` resolves every distinct owner in
 *     one query. Not a loop: this read is polled every five seconds by every
 *     open tab, and fifty single-row lookups is a query per World per tick.
 *   - the World's own row answers every verdict input, so there is no grant
 *     read to batch (Worlds have no grants)
 *     one query (UX.6.2), because the verdict needs the World's own policy and
 *     not a pointer to it.
 *
 * M.2.2 added a fourth fact, `admission`, and it is the only one that needed no
 * new read: whether a World can be entered is a function of its own shell plus
 * the deployment policy, both already in hand. A fourth query here would have
 * been paid by every open tab every five seconds to compute a comparison.
 *
 * `unknown` identity is a value, not a failure. A handle with no live
 * credential is common (expired, or a name nobody joined with) and the ledger
 * renders it. A *failed* attestation read is not swallowed: that is a database
 * error, and it propagates, because a list that rendered fifty rows of
 * `unknown` after a broken query would be a lie behind a 200.
 *
 * UX.6.2: the verdict is **per World**, not one answer for the fleet. It was
 * fleet-wide before because it could only say `UNK`, and one `UNK` for fifty
 * rows was honest. A per-World answer can differ between two Worlds in the same
 * deployment (one has a grant outside the allowlist, one does not), and a
 * single fleet-wide verdict would have had to hide that.
 */
export type WorldLedgerDeps = WorldService | AttestationService;

export const buildWorldLedgerRows = (): Effect.Effect<
  ReadonlyArray<WorldLedgerRow>,
  AppError,
  WorldLedgerDeps
> =>
  Effect.gen(function* () {
    const worlds = yield* WorldService;
    const attestations = yield* AttestationService;
    const shells = yield* worlds.list();
    if (shells.length === 0) return [];

    const kinds = yield* attestations.getKindsByHandles(shells.map((s) => s.ownerHandle));
    const view = deploymentView();
    const policy = configuredPolicy(view);

    return shells.map((shell) =>
      composeRow({
        shell,
        ownerKind: kinds.get(shell.ownerHandle.trim().toLowerCase()),
        view,
        policy,
      }),
    );
  });

/**
 * M.2.4: the same composition for one World, for the join gate.
 *
 * A single-World read exists because the gate must not go through `list`: that
 * read is capped at 50 newest rows, so a World outside the page would have no
 * verdict, no denial, and a join that sailed through. "Not in the newest 50" is
 * not a policy answer and must never be read as one.
 *
 * It reuses `composeRow`, so the two surfaces cannot derive the row twice and
 * land on different facts. Three reads, batched the same way the list batches
 * them (one owner, one grant set), because a gate that costs five queries per
 * join attempt is a gate that will be skipped.
 */
export const buildWorldLedgerRow = (
  worldId: string,
): Effect.Effect<WorldLedgerRow, AppError, WorldLedgerDeps> =>
  Effect.gen(function* () {
    const worlds = yield* WorldService;
    const attestations = yield* AttestationService;
    const shell = worldShellOf(yield* worlds.get(worldId));
    const kinds = yield* attestations.getKindsByHandles([shell.ownerHandle]);
    const view = deploymentView();
    return composeRow({
      shell,
      ownerKind: kinds.get(shell.ownerHandle.trim().toLowerCase()),
      view,
      policy: configuredPolicy(view),
    });
  });

/**
 * One row, from facts already in hand.
 *
 * Split out so the page read and the single read cannot drift: the verdict is
 * derived once here and handed to both the `verdict` column and the `admission`
 * hint, so the two can never be derived from different inputs.
 */
const composeRow = (input: {
  shell: WorldShell;
  ownerKind: AttestationKind | undefined;
  view: ReturnType<typeof deploymentView>;
  policy: ReturnType<typeof configuredPolicy>;
}): WorldLedgerRow => {
  const { shell, view, policy } = input;
  const ownerIdentity = ownerIdentityOf(input.ownerKind);
  const verdict = verdictFor({
    shell,
    ownerIdentity,
    view,
    policy,
  });
  return new WorldLedgerRow({
    // A ledger row is a shell plus three composed facts, so the shell's own
    // fields are copied rather than restated. `worldShellOf` stays the one
    // place that decides what a shell contains.
    ...shell,
    ownerIdentity,
    verdict,
    // M.2.2. Pure, from the shell the read already has plus the policy the
    // verdict already resolved, so enterability costs no fourth query on a read
    // every open tab polls every five seconds. `participantCount` is the
    // active-only count (`worldShellOf` filters `leftAt`), which is the count the
    // cap is enforced against, so the list cannot say a full World has room
    // because a departed participant still has a row.
    admission: worldAdmission({
      policy,
      world: {
        status: shell.status,
        expiresAt: shell.expiresAt,
        activeParticipants: shell.participantCount,
        verdict,
      },
    }),
    createdAt: shell.createdAt,
    expiresAt: shell.expiresAt,
  });
};

/**
 * The one call that decides a row's verdict, so the fleet and a single row
 * cannot disagree.
 *
 * The derivation reads `policyUnconfigured` and answers `UNK` before it touches
 * the policy, so the reason ("no deployment policy configured, 5 fields
 * unconfigured") is something it computes rather than something it is told. The
 * `policy` argument is therefore only reached once every field was answered.
 */
const verdictFor = (input: {
  shell: WorldShell;
  ownerIdentity: WorldLedgerRow["ownerIdentity"];
  view: ReturnType<typeof deploymentView>;
  policy: ReturnType<typeof configuredPolicy>;
}): WorldLedgerRow["verdict"] =>
  deriveWorldVerdict({
    policyUnconfigured: input.view.policyUnconfigured,
    // Non-null is not asserted here: when it is null, `policyConfigured` is
    // empty of configured fields and the derivation returns before it reads it.
    // The cast is confined to this one call so a future reader cannot reach it.
    policy: input.policy ?? input.view.policy!,
    world: {
      // The lease the World actually got, from its own row, rather than the
      // default: "would this have been allowed" is about the lease this World
      // holds, not the one a policy might have granted.
      ttlMs: input.shell.expiresAt.getTime() - input.shell.createdAt.getTime(),
      attestationFloorMet:
        input.ownerIdentity !== "unknown" && input.ownerIdentity !== "self_attested",
      ownerIdentity: input.ownerIdentity,
    },
  });

/** Unknown is a rendered value, not a throw. See the note above. */
const ownerIdentityOf = (
  kind: AttestationKind | undefined,
): WorldLedgerRow["ownerIdentity"] =>
  kind === undefined ? "unknown" : identityLevelFromAttestationKind(kind);
