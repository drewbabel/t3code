import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import {
  providerInstanceShowsChats,
  type ProviderInstanceId,
} from "@t3tools/contracts/providerInstance";
import type { ServerSettings } from "@t3tools/contracts/settings";
import type { LimitAccount, LimitPresentations } from "@t3tools/shared/usageLimits";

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

/** The usage accounts in their order, with those whose chats are hidden after the others. */
export function hiddenAccountsLast(
  presentations: LimitPresentations,
  accounts: ReadonlyArray<LimitAccount>,
): ReadonlyArray<LimitAccount> {
  const isHidden = ({ namedBy }: LimitAccount) =>
    namedBy !== undefined &&
    !picksAutomatically(presentations.get(namedBy.environmentId)?.serverConfig?.settings, namedBy);
  return [...accounts].sort((left, right) => Number(isHidden(left)) - Number(isHidden(right)));
}
