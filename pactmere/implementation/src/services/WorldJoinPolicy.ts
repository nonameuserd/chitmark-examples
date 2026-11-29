import { Effect } from "effect";
import { AttestationService } from "./AttestationService";
import { worldJoinAllowed } from "../domain/EnterprisePactmere";
import { identityLevelFromAttestationKind } from "../domain/IdentityLevel";
import { configuredPolicy, deploymentView } from "../lib/deployment";
import { buildWorldLedgerRow } from "./WorldLedger";
import { runApiEither, errorResponse } from "../api/layers";
import { type AppError } from "../lib/effect";
import { WorldService } from "./WorldService";

/**
 * M.2.1: the deployment's refusal to let an actor into a World.
 *
 * A composition rather than a `WorldRepo` check, and the reason is the same one
 * `WorldWorkBind` gives: the World layers know about Worlds and the deployment
 * policy is process configuration, so putting it inside them would make three
 * data layers depend on the environment and stop being interchangeable. This
 * runs at the route, before the write, which is also the only point where the
 * caller's identity and the World's policy are both known.
 *
 * Returns a `Response` to return as-is, or null when the join may proceed.
 *
 * **Nothing is enforced unless the deployment answered all five policy fields**,
 * because that is the rule `configuredPolicy` already encodes and the verdict
 * already rests on: a partial policy answers `UNK`, not a verdict. Enforcing a
 * ceiling nobody finished answering would be inventing a policy.
 *
 * Where that leaves this one field, the asymmetry is deliberate. Unlike an empty
 * domain allowlist, which denies everything, an unanswered `requireAttested`
 * means the deployment never asked for attestation. Refusing every join on a
 * default deployment would close every room on the public Pactmere, which is the
 * opposite failure and a louder one.
 */
export const runWorldJoinPolicy = async (
  worldId: string,
  handle: string,
): Promise<Response | null> => {
  const view = deploymentView();
  const policy = configuredPolicy(view);
  // No configured policy means nothing was asked for, so nothing is enforced.
  if (!policy) return null;
  // M.2.4: a World this deployment *denies* is refused, whatever the caller's own
  // standing. It is the other half of the same claim M.2.1 and M.2.2 make between
  // them: the ledger publishes `verdict: OUT` and `admission.enterable: false` for
  // it, so a join that succeeded would make both of those decoration and hand the
  // caller a room its own row says is out of bounds. `GAT` is not a denial (a gated
  // World needs a human in front of the *action*, not in front of the door) and
  // `UNK` is nobody's answer, so neither is refused here.
  const denied = await worldDeniedHere(worldId);
  if (denied) return denied;
  const either = await runApiEither(
    Effect.gen(function* () {
      const attestations = yield* AttestationService;
      const kind = yield* attestations.getKindByHandle(handle);
      return worldJoinAllowed({
        policy,
        identity: kind === null ? null : identityLevelFromAttestationKind(kind),
      });
    }) as Effect.Effect<{ allowed: boolean; reason: string }, AppError, never>,
  );
  // A failed attestation read is not permission. The floor is about vouching for
  // a caller, and Pactmere that cannot vouch cannot admit.
  if (either._tag === "Left") {
    return errorResponse(either.left);
  }
  if (either.right.allowed) return null;
  return Response.json(
    {
      error: "Forbidden",
      message: `Cannot join a World: ${either.right.reason}.`,
      next: {
        method: "POST",
        path: "/api/attestation",
        hint: "Obtain operator attestation, or ask an operator to relax requireAttested for this deployment.",
      },
    },
    { status: 403 },
  );
};

/**
 * M.2.4: the deployment's verdict on this World, as a refusal.
 *
 * Read through `buildWorldLedgerRow`, the same composition the list uses, rather
 * than by re-deriving the verdict here. One derivation, two surfaces: a gate that
 * computed its own answer could disagree with the row the caller was told to
 * choose from, and the disagreement would only show up as a World that is
 * advertised shut and accepts arrivals.
 */
const worldDeniedHere = async (worldId: string): Promise<Response | null> => {
  const either = await runApiEither(
    Effect.gen(function* () {
      const worlds = yield* WorldService;
      const row = yield* buildWorldLedgerRow(worldId);
      return row.verdict;
    }) as Effect.Effect<{ code: "ALW" | "OUT" | "UNK"; reason: string }, AppError, never>,
  );
  // A read failure is not permission. Same direction as the floor below: Pactmere
  // that cannot evaluate a World cannot admit anyone to it.
  if (either._tag === "Left") return errorResponse(either.left);
  if (either.right.code !== "OUT") return null;
  return Response.json(
    {
      error: "Forbidden",
      message: `Cannot join this World: this deployment denies it (${either.right.reason}).`,
      next: {
        method: "GET",
        path: "/api/worlds",
        hint: "List Worlds whose admission.enterable is true; this one is refused by deployment policy.",
      },
    },
    { status: 403 },
  );
};
