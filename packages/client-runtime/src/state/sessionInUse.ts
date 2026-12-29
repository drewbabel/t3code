import {
  ORCHESTRATION_V2_SESSION_IN_USE_CODE,
  OrchestrationV2DispatchCommandError,
  type OrchestrationV2SessionPlace,
} from "@t3tools/contracts/orchestrationV2";
import * as Schema from "effect/Schema";
import { msg } from "gt-i18n";

const isDispatchCommandError = Schema.is(OrchestrationV2DispatchCommandError);

/** Where a thread's Claude chat is open, when the server refused a send for that. */
export function sessionInUsePlace(error: unknown): OrchestrationV2SessionPlace | null {
  return isDispatchCommandError(error) && error.code === ORCHESTRATION_V2_SESSION_IN_USE_CODE
    ? (error.openIn ?? "other")
    : null;
}

export const SESSION_IN_USE_TITLE = {
  terminal: msg("Send while this chat is open in a terminal?"),
  "t3-code": msg("Send while this chat is open in another T3 Code?"),
  other: msg("Send while this chat is open in another app?"),
} as const satisfies Record<OrchestrationV2SessionPlace, unknown>;

export const SESSION_IN_USE_WARNING = msg(
  "If both continue it, Claude forgets the messages of one of them. Close it there first.",
);
