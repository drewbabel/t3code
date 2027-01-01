import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import * as Effect from "effect/Effect";

import * as McpToolAccess from "../../McpToolAccess.ts";
import { MessageToolkit } from "./tools.ts";

const handlers = {
  send_to_user: McpToolAccess.actsAsCaller((input) =>
    input.message !== undefined
      ? Effect.succeed({
          sentMessage: input.message,
          message: "Shown to the user. Don't repeat it.",
        })
      : input.answered === true
        ? Effect.succeed({ message: "Marked. Now give the answer in your reply." })
        : Effect.fail(
            new OrchestratorMcpFailure({
              code: "invalid_request",
              message: "Pass `message`, `answered: true`, or both.",
            }),
          ),
  ),
} satisfies McpToolAccess.Handlers<typeof MessageToolkit.tools>;

export const layer = McpToolAccess.toLayer(MessageToolkit, handlers);
