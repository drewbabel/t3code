import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { ProviderOptionSelection } from "@t3tools/contracts/model";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { getProviderOptionStatedValue } from "@t3tools/shared/model";

import { providerModelKey } from "./modelOrdering.ts";

export interface AccountCycleTarget {
  readonly instanceId: ProviderInstanceId;
  readonly model: string | null;
  readonly blockedReason: string | null;
}

// Blocked accounts come last
export function nextAccountTarget<Target extends AccountCycleTarget>(
  targets: ReadonlyArray<Target>,
  currentInstanceId: ProviderInstanceId,
): Target | null {
  const index = targets.findIndex((target) => target.instanceId === currentInstanceId);
  const others = [...targets.slice(index + 1), ...targets.slice(0, Math.max(index, 0))].filter(
    (target) => target.model !== null,
  );
  return others.find((target) => target.blockedReason === null) ?? others[0] ?? null;
}

export function nextFavoriteModel<Model extends { readonly slug: string }>(
  models: ReadonlyArray<Model>,
  favoriteModelKeys: ReadonlySet<string>,
  instanceId: ProviderInstanceId,
  currentModel: string,
): Model | null {
  const favorites = models.filter((model) =>
    favoriteModelKeys.has(providerModelKey(instanceId, model.slug)),
  );
  const index = favorites.findIndex((model) => model.slug === currentModel);
  return favorites[(index + 1) % favorites.length] ?? null;
}

export function statedModelOptions(
  selection: ModelSelection,
  reported: ModelSelection | null | undefined,
): ReadonlyArray<ProviderOptionSelection> {
  const ids = new Set(
    [...(selection.options ?? []), ...(reported?.options ?? [])].map((option) => option.id),
  );
  return [...ids].flatMap((id) => {
    const value = getProviderOptionStatedValue(id, selection, reported);
    return value === undefined ? [] : [{ id, value }];
  });
}
