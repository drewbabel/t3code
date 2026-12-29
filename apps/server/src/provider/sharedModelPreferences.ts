import {
  defaultInstanceIdForDriver,
  ProviderDriverKind,
  ProviderInstanceId,
  type ProviderInstanceConfig,
} from "@t3tools/contracts/providerInstance";
import { ClaudeSettings, type ServerSettings } from "@t3tools/contracts/settings";
import { mergeProviderInstanceEnvironment } from "@t3tools/provider-core/server/instanceEnvironment";
import * as Effect from "effect/Effect";
import * as Equal from "effect/Equal";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import { makeClaudeContinuationGroupKey } from "./Drivers/ClaudeHome.ts";

const CLAUDE_DRIVER = ProviderDriverKind.make("claudeAgent");
const DEFAULT_CLAUDE_INSTANCE = defaultInstanceIdForDriver(CLAUDE_DRIVER);
const decodeClaudeSettings = Schema.decodeUnknownOption(ClaudeSettings);

const instancesSharingFolder = Effect.fn("sharedModelPreferences.instancesSharingFolder")(
  function* (settings: ServerSettings) {
    const instances = new Map<ProviderInstanceId, ProviderInstanceConfig>([
      [DEFAULT_CLAUDE_INSTANCE, { driver: CLAUDE_DRIVER }],
    ]);
    for (const [id, instance] of Object.entries(settings.providerInstances)) {
      instances.set(ProviderInstanceId.make(id), instance);
    }
    const claudeInstances = [...instances].filter(([, { driver }]) => driver === CLAUDE_DRIVER);
    if (claudeInstances.length < 2) return [];
    const groups = new Map<string, Array<ProviderInstanceId>>();
    for (const [id, instance] of claudeInstances) {
      const config = Option.getOrNull(decodeClaudeSettings(instance.config ?? {}));
      const folderIsSecret = instance.environment?.some(
        ({ name, valueRedacted }) => name === "CLAUDE_CONFIG_DIR" && valueRedacted === true,
      );
      if (config === null || folderIsSecret) continue;
      const environment = yield* mergeProviderInstanceEnvironment(instance.environment);
      const key = yield* makeClaudeContinuationGroupKey(config, environment);
      groups.set(key, [...(groups.get(key) ?? []), id]);
    }
    return [...groups.values()].filter((ids) => ids.length > 1);
  },
);

const modelLists = (
  { favorites, providerModelPreferences }: ServerSettings,
  instanceId: ProviderInstanceId,
) => ({
  favorites: (favorites ?? []).flatMap(({ provider, model }) =>
    provider === instanceId ? [model] : [],
  ),
  hiddenModels: providerModelPreferences?.[instanceId]?.hiddenModels ?? [],
  modelOrder: providerModelPreferences?.[instanceId]?.modelOrder ?? [],
});

export const shareModelPreferences = Effect.fn("shareModelPreferences")(function* (
  previous: ServerSettings,
  next: ServerSettings,
) {
  if (next.favorites === null && next.providerModelPreferences === null) return next;
  let favorites = next.favorites;
  const preferences = { ...next.providerModelPreferences };
  for (const ids of yield* instancesSharingFolder(next)) {
    const shared = (key: keyof ReturnType<typeof modelLists>) => {
      const lists = ids.map((id) => modelLists(next, id)[key]);
      const changed = lists.filter(
        (list, index) => !Equal.equals(modelLists(previous, ids[index]!)[key], list),
      );
      return [...new Set((changed.length > 0 ? changed : lists).flat())];
    };
    if (favorites !== null) {
      const models = shared("favorites");
      const kept = favorites.filter(
        ({ provider, model }) => !ids.includes(provider) || models.includes(model),
      );
      const missing = ids.flatMap((provider) =>
        models
          .filter((model) => !kept.some((it) => it.provider === provider && it.model === model))
          .map((model) => ({ provider, model })),
      );
      favorites = [...kept, ...missing];
    }
    if (ids.some((id) => preferences[id] !== undefined)) {
      const lists = { hiddenModels: shared("hiddenModels"), modelOrder: shared("modelOrder") };
      for (const id of ids) preferences[id] = lists;
    }
  }
  return {
    ...next,
    favorites,
    providerModelPreferences: next.providerModelPreferences === null ? null : preferences,
  };
});
