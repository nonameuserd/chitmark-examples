import { Effect } from "effect";
import { BazaarService } from "./BazaarService";
import { validationError } from "../lib/effect";
import type { PrivateMessageInput } from "../domain/Courier";

/** The recipient grants inbox deposit permission; the token text grants nothing. */
export const authorizeCourierSend = (input: PrivateMessageInput) =>
  Effect.gen(function* () {
    const bazaar = yield* BazaarService;
    const capability = yield* bazaar.verifyToken(input.capabilityToken);
    if (
      capability.expiresAt.getTime() <= Date.now() ||
      (capability.status !== "escrowed" && capability.status !== "redeemed") ||
      capability.scope !== `message:agent:${input.toHandle}` ||
      capability.issuerHandle !== input.toHandle ||
      capability.issuerAgentId !== input.toAgentId ||
      (capability.holderAgentId !== undefined &&
        capability.holderAgentId !== input.fromAgentId) ||
      (capability.holderHandle !== undefined &&
        capability.holderHandle !== input.fromHandle)
    ) {
      return yield* Effect.fail(
        validationError("Capability does not authorize this sender and recipient"),
      );
    }
  });
