import {
  nextAccountTarget,
  nextFavoriteModel,
  statedModelOptions,
} from "@t3tools/client-runtime/model-cycling";
import { providerModelKey } from "@t3tools/client-runtime/model-ordering";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import type { UnifiedSettings } from "@t3tools/contracts/settings";
import { useGT } from "gt-react";

import { readEnvironmentModelPreferences } from "../../hooks/useSettings";
import { useStableCallback } from "../../hooks/useStableCallback";
import { announce } from "../../lib/announce";
import { type AppModelOption, resolveAppModelSelectionForInstance } from "../../modelSelection";
import { isProviderInstancePickerReady, type ProviderInstanceEntry } from "../../providerInstances";
import { toastManager } from "../ui/toast";
import type { ChatComposerProps } from "./ChatComposer";
import {
  resolveModelPickerSelectedModel,
  shouldIncludeModelPickerOption,
} from "./ModelPickerContent";
import { matchesLockedProvider } from "./ProviderModelPicker.logic";

export function useComposerModelCycle(input: {
  readonly disabled: boolean;
  readonly environmentId: EnvironmentId;
  readonly settings: UnifiedSettings;
  readonly providerStatuses: ReadonlyArray<ServerProvider>;
  readonly instanceEntries: ReadonlyArray<ProviderInstanceEntry>;
  readonly modelOptionsByInstance: ReadonlyMap<ProviderInstanceId, ReadonlyArray<AppModelOption>>;
  readonly selection: ModelSelection;
  readonly reportedSelection: ModelSelection | null | undefined;
  readonly lockedProvider: ProviderDriverKind | null;
  readonly lockedContinuationGroupKey: string | null | undefined;
  readonly getModelDisabledReason: ChatComposerProps["getModelDisabledReason"];
  readonly onProviderModelSelect: ChatComposerProps["onProviderModelSelect"];
  readonly clearMultipleModels: () => void;
}) {
  const gt = useGT();
  const { instanceId: currentInstanceId, model: currentModel } = input.selection;

  const announceModel = (instanceId: ProviderInstanceId, model: string) => {
    const name = input.modelOptionsByInstance
      .get(instanceId)
      ?.find((option) => option.slug === model)?.name;
    announce(gt`Model: ${{ name: name ?? model }}`, "model-picker");
  };

  const cycleAccount = () => {
    if (input.disabled) return;
    const targets = input.instanceEntries.map((entry) => {
      const model = isProviderInstancePickerReady(entry)
        ? resolveAppModelSelectionForInstance(
            entry.instanceId,
            input.settings,
            input.providerStatuses,
            currentModel,
          )
        : null;
      const blockedReason = !matchesLockedProvider(
        entry,
        input.lockedProvider,
        input.lockedContinuationGroupKey,
      )
        ? gt`${{ provider: entry.displayName }} is unavailable in this thread. Start a new thread to switch providers.`
        : model === null
          ? null
          : input.getModelDisabledReason(entry.instanceId, model);
      return { instanceId: entry.instanceId, name: entry.displayName, model, blockedReason };
    });
    const next = nextAccountTarget(targets, currentInstanceId);
    if (!next || next.model === null) return;
    if (next.blockedReason !== null) {
      toastManager.add({ id: "composer-cycle", type: "warning", title: next.blockedReason });
      return;
    }
    input.clearMultipleModels();
    input.onProviderModelSelect(next.instanceId, next.model, {
      focusComposer: false,
      ...(next.model === currentModel
        ? { modelOptions: statedModelOptions(input.selection, input.reportedSelection) }
        : {}),
    });
    announce(next.name, "model-picker-account");
    announceModel(next.instanceId, next.model);
  };

  const cycleFavoriteModel = () => {
    if (input.disabled) return;
    const entry = input.instanceEntries.find(
      (candidate) => candidate.instanceId === currentInstanceId,
    );
    if (!entry || !isProviderInstancePickerReady(entry)) return;
    const options = input.modelOptionsByInstance.get(currentInstanceId) ?? [];
    const shownModel =
      resolveModelPickerSelectedModel({
        driverKind: entry.driverKind,
        model: currentModel,
        options,
      })?.slug ?? currentModel;
    const { favorites } = readEnvironmentModelPreferences(input.environmentId);
    const next = nextFavoriteModel(
      options.filter((option) =>
        shouldIncludeModelPickerOption({
          entry,
          option,
          activeInstanceId: currentInstanceId,
          activeModel: shownModel,
        }),
      ),
      new Set(favorites.map((favorite) => providerModelKey(favorite.provider, favorite.model))),
      currentInstanceId,
      shownModel,
    );
    if (!next) {
      toastManager.add({
        id: "composer-cycle",
        type: "info",
        title: gt`No favorite models in ${{ account: entry.displayName }}. Star models in the model picker.`,
      });
      return;
    }
    if (next.slug === shownModel) return;
    input.clearMultipleModels();
    input.onProviderModelSelect(currentInstanceId, next.slug, { focusComposer: false });
    announceModel(currentInstanceId, next.slug);
  };

  return {
    cycleAccount: useStableCallback(cycleAccount),
    cycleFavoriteModel: useStableCallback(cycleFavoriteModel),
  };
}
