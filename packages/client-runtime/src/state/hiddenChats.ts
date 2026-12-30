import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import {
  providerInstanceShowsChats,
  type ProviderInstanceId,
} from "@t3tools/contracts/providerInstance";
import type { ServerSettings } from "@t3tools/contracts/settings";

/** Whether a chat runs on one of the accounts whose chats are hidden. */
export function isHiddenChat(
  hiddenInstanceIds: ReadonlyArray<ProviderInstanceId> | undefined,
  { instanceId }: Pick<ModelSelection, "instanceId">,
): boolean {
  return hiddenInstanceIds?.includes(instanceId) ?? false;
}

/** Whether a new chat may start on this account when nobody asked for it. */
export function picksAutomatically(
  settings: Pick<ServerSettings, "providerInstances"> | null | undefined,
  { instanceId }: Pick<ModelSelection, "instanceId">,
): boolean {
  return providerInstanceShowsChats(settings?.providerInstances[instanceId]);
}
