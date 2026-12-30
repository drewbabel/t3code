import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import type { AtomCommandResult } from "@t3tools/client-runtime/state/runtime";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import { EnvironmentId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ANTIGRAVITY_DEFAULT_MODEL } from "@t3tools/contracts/model";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import { DEFAULT_UNIFIED_SETTINGS, type UnifiedSettings } from "@t3tools/contracts/settings";
import { createModelSelection } from "@t3tools/shared/model";
import * as Cause from "effect/Cause";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import { expect, it, vi } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

const mocks = vi.hoisted(() => ({
  setModelSelection: null as ((value: unknown) => Promise<AtomCommandResult<void, unknown>>) | null,
  favorites: [] as Array<{ provider: string; model: string }>,
}));

vi.mock(import("../../hooks/useSettings"), async (importOriginal) => ({
  ...(await importOriginal()),
  readEnvironmentModelPreferences: (() => ({ favorites: mocks.favorites })) as never,
}));

vi.mock(import("../../state/use-orchestration-command"), async (importOriginal) => ({
  ...(await importOriginal()),
  useOrchestrationCommand: (() => (value: unknown) => mocks.setModelSelection?.(value)) as never,
}));

vi.mock(import("../../state/threads"), async (original) => {
  const actual = await original();
  return {
    ...actual,
    environmentThreadShells: {
      ...actual.environmentThreadShells,
      threadShellAtom: ((ref: { threadId: string }) => shellAtom(ref.threadId)) as never,
    },
  };
});

import { render } from "../../../test/render";
import { queuedRunEditDraftId, useComposerDraftStore } from "../../composerDraftStore";
import { AppAtomRegistryProvider, appAtomRegistry } from "../../rpc/atomRegistry";
import { getAppModelOptionsForInstance } from "../../modelSelection";
import { deriveProviderInstanceEntries } from "../../providerInstances";
import { toastManager } from "../ui/toast";
import { useComposerModelCycle } from "./useComposerModelCycle";
import { useComposerSelection } from "./useComposerSelection";

// Kept alive so a shell set before the hook mounts is still there when it saves a pick.
const shellAtom = Atom.family((_threadId: string) => Atom.make<unknown>(null).pipe(Atom.keepAlive));

function setup() {
  const setModelSelection = vi.fn<(value: unknown) => Promise<AtomCommandResult<void, unknown>>>();
  mocks.setModelSelection = setModelSelection;
  mocks.favorites = [];
  return { setModelSelection };
}

const environmentId = EnvironmentId.make("environment-local");
const cursor = ProviderInstanceId.make("cursor");
const stored = createModelSelection(cursor, "claude-opus-5-5", [{ id: "effort", value: "medium" }]);

const providers: ReadonlyArray<ServerProvider> = [
  {
    instanceId: cursor,
    driver: ProviderDriverKind.make("cursor"),
    enabled: true,
    installed: true,
    version: null,
    status: "ready",
    auth: { status: "authenticated" },
    checkedAt: "2026-01-01T00:00:00.000Z",
    models: [{ slug: "auto-smart", name: "Auto", isCustom: false, capabilities: {} }],
    slashCommands: [],
    skills: [],
  },
];

// The hook reads only the thread's identity and stored selection.
function cursorThread(id: string) {
  return { environmentId, id: ThreadId.make(id), modelSelection: stored } as EnvironmentThreadShell;
}

function Picker(props: {
  thread: EnvironmentThreadShell;
  runtime: Parameters<typeof useComposerSelection>[0]["activeRuntime"];
  model?: string;
  settings?: UnifiedSettings;
  providers?: ReadonlyArray<ServerProvider>;
  draftTarget?: Parameters<typeof useComposerSelection>[0]["composerDraftTarget"];
}) {
  const { onProviderModelSelectStable } = useComposerSelection({
    environmentId,
    composerDraftTarget: props.draftTarget ?? scopeThreadRef(environmentId, props.thread.id),
    draftThread: null,
    activeThread: props.thread,
    activeRuntime: props.runtime,
    activeProjectSettings: { settings: { newWorktreesStartFromOrigin: false } },
    settings: props.settings ?? DEFAULT_UNIFIED_SETTINGS,
    providerStatuses: props.providers ?? providers,
    lockedProvider: null,
    supportsProviderSwitchingViaHandoff: true,
    multipleModelSelections: null,
    runtimeMode: "full-access",
    isLocalDraftThread: false,
    canOverrideServerThreadEnvMode: false,
    setPendingServerThreadEnvModeEntry: () => {},
    setPendingServerThreadStartFromOriginByThreadId: () => {},
    scheduleComposerFocus: () => {},
  });
  return (
    <button
      type="button"
      onClick={() =>
        onProviderModelSelectStable(
          props.thread.modelSelection.instanceId,
          props.model ?? stored.model,
        )
      }
    >
      Pick the model
    </button>
  );
}

it("saves a re-picked model again when its first save failed", async () => {
  const { setModelSelection } = setup();
  setModelSelection
    .mockResolvedValueOnce(AsyncResult.failure(Cause.fail(new Error("offline"))))
    .mockResolvedValue(AsyncResult.success(undefined));
  const thread = cursorThread("thread-cursor-retry");
  appAtomRegistry.set(shellAtom(thread.id), thread);
  await using _screen = await render(
    <AppAtomRegistryProvider>
      <Picker thread={thread} runtime={null} model="auto-smart" />
    </AppAtomRegistryProvider>,
  );
  const pick = page.getByRole("button", { name: "Pick the model" });
  await pick.click();
  await vi.waitFor(() => expect(setModelSelection).toHaveBeenCalledTimes(1));
  await pick.click();

  const autoSave = expect.objectContaining({
    input: {
      threadId: thread.id,
      modelSelection: expect.objectContaining({ instanceId: cursor, model: "auto-smart" }),
    },
  });
  await vi.waitFor(() => expect(setModelSelection.mock.calls).toEqual([[autoSave], [autoSave]]));
});

it("keeps a queued edit's model pick in its own draft", async () => {
  const { setModelSelection } = setup();
  const thread = cursorThread("thread-queued-edit");
  const threadRef = scopeThreadRef(environmentId, thread.id);
  const draftTarget = queuedRunEditDraftId(threadRef, RunId.make("queued-run"));
  await using _screen = await render(
    <Picker thread={thread} runtime={null} model="auto-smart" draftTarget={draftTarget} />,
  );
  await page.getByRole("button", { name: "Pick the model" }).click();
  const store = useComposerDraftStore.getState();
  expect(store.getComposerDraft(draftTarget)?.modelSelectionByProvider[cursor]?.model).toBe(
    "auto-smart",
  );
  expect(store.getComposerDraft(threadRef)).toBeNull();
  expect(setModelSelection).not.toHaveBeenCalled();
});

it("keeps a started thread's hidden model when its checked row is picked again", async () => {
  const { setModelSelection } = setup();
  setModelSelection.mockResolvedValue(AsyncResult.success(undefined));
  const codex = ProviderInstanceId.make("codex");
  const sol = createModelSelection(codex, "gpt-6.1-sol", [{ id: "effort", value: "xhigh" }]);
  const thread = {
    environmentId,
    id: ThreadId.make("thread-hidden-model"),
    modelSelection: sol,
  } as EnvironmentThreadShell;
  const codexProviders: ReadonlyArray<ServerProvider> = [
    {
      ...providers[0]!,
      instanceId: codex,
      driver: ProviderDriverKind.make("codex"),
      models: [
        { slug: "gpt-6.1-sol", name: "Sol", isCustom: false, capabilities: {} },
        { slug: "gpt-6-astra", name: "Astra", isCustom: false, isDefault: true, capabilities: {} },
      ],
    },
  ];
  const settings: UnifiedSettings = {
    ...DEFAULT_UNIFIED_SETTINGS,
    providerModelPreferences: { [codex]: { hiddenModels: ["gpt-6.1-sol"], modelOrder: [] } },
  };
  appAtomRegistry.set(shellAtom(thread.id), thread);
  await using _screen = await render(
    <AppAtomRegistryProvider>
      <Picker
        thread={thread}
        runtime={null}
        model="gpt-6.1-sol"
        settings={settings}
        providers={codexProviders}
      />
    </AppAtomRegistryProvider>,
  );
  await page.getByRole("button", { name: "Pick the model" }).click();

  const draft = useComposerDraftStore
    .getState()
    .getComposerDraft(scopeThreadRef(environmentId, thread.id));
  expect(draft?.modelSelectionByProvider[codex]?.model).not.toBe("gpt-6-astra");
  for (const [call] of setModelSelection.mock.calls) {
    expect(call).not.toMatchObject({ input: { modelSelection: { model: "gpt-6-astra" } } });
  }
});

const [firstAccount, disabledAccount, secondAccount] = [
  ProviderInstanceId.make("claudeAgent"),
  ProviderInstanceId.make("codex"),
  ProviderInstanceId.make("claude_2"),
];
const claude = ProviderDriverKind.make("claudeAgent");
const accounts = [firstAccount, disabledAccount, secondAccount].map(
  (instanceId): ServerProvider => ({
    ...providers[0]!,
    instanceId,
    driver: claude,
    enabled: instanceId !== disabledAccount,
    models: ["opus", "sonnet", "haiku"].map((slug) => ({
      slug,
      name: slug,
      isCustom: false,
      capabilities: {
        optionDescriptors: [
          {
            id: "effort",
            label: "Effort",
            type: "select" as const,
            options: [
              { id: "low", label: "Low" },
              { id: "high", label: "High", isDefault: true },
            ],
          },
        ],
      },
    })),
  }),
);
const accountEntries = deriveProviderInstanceEntries(accounts);
const accountModels = new Map(
  accountEntries.map((entry) => [
    entry.instanceId,
    getAppModelOptionsForInstance(DEFAULT_UNIFIED_SETTINGS, entry),
  ]),
);

function CycleKeys(props: { thread: EnvironmentThreadShell; locked?: boolean }) {
  const target = scopeThreadRef(environmentId, props.thread.id);
  const draft = useComposerDraftStore((store) => store.getComposerDraft(target));
  const selection =
    (draft?.activeProvider && draft.modelSelectionByProvider[draft.activeProvider]) ||
    props.thread.modelSelection;
  const { onProviderModelSelectStable } = useComposerSelection({
    environmentId,
    composerDraftTarget: target,
    draftThread: null,
    activeThread: props.thread,
    activeRuntime: null,
    activeProjectSettings: { settings: { newWorktreesStartFromOrigin: false } },
    settings: DEFAULT_UNIFIED_SETTINGS,
    providerStatuses: accounts,
    lockedProvider: null,
    supportsProviderSwitchingViaHandoff: true,
    multipleModelSelections: null,
    runtimeMode: "full-access",
    isLocalDraftThread: true,
    canOverrideServerThreadEnvMode: false,
    setPendingServerThreadEnvModeEntry: () => {},
    setPendingServerThreadStartFromOriginByThreadId: () => {},
    scheduleComposerFocus: () => {},
  });
  const { cycleAccount, cycleFavoriteModel } = useComposerModelCycle({
    disabled: false,
    environmentId,
    settings: DEFAULT_UNIFIED_SETTINGS,
    providerStatuses: accounts,
    instanceEntries: accountEntries,
    modelOptionsByInstance: accountModels,
    selection,
    reportedSelection: null,
    lockedProvider: props.locked ? ProviderDriverKind.make("cursor") : null,
    lockedContinuationGroupKey: null,
    getModelDisabledReason: () => null,
    onProviderModelSelect: onProviderModelSelectStable,
    clearMultipleModels: () => {},
  });
  return (
    <>
      <output>
        {[
          selection.instanceId,
          selection.model,
          selection.options?.map((option) => option.value).join() ?? "default",
        ].join(" ")}
      </output>
      <button type="button" onClick={cycleAccount}>
        Next account
      </button>
      <button type="button" onClick={cycleFavoriteModel}>
        Next model
      </button>
    </>
  );
}

function accountThread(id: string) {
  const modelSelection = createModelSelection(firstAccount, "opus", [
    { id: "effort", value: "low" },
  ]);
  return { environmentId, id: ThreadId.make(id), modelSelection } as EnvironmentThreadShell;
}

it("cycles accounts with their model and effort, then only that account's favorites", async () => {
  setup();
  mocks.favorites = [
    { provider: secondAccount, model: "haiku" },
    { provider: secondAccount, model: "sonnet" },
    { provider: firstAccount, model: "opus" },
  ];
  await using _screen = await render(<CycleKeys thread={accountThread("thread-cycle")} />);
  const shown = page.getByRole("status");
  const nextModel = page.getByRole("button", { name: "Next model" });
  const nextAccount = page.getByRole("button", { name: "Next account" });

  await nextAccount.click();
  await expect.element(shown).toHaveTextContent("claude_2 opus low");
  await nextModel.click();
  await expect.element(shown).toHaveTextContent("claude_2 sonnet default");
  await nextModel.click();
  await expect.element(shown).toHaveTextContent("claude_2 haiku default");
  await nextModel.click();
  await expect.element(shown).toHaveTextContent("claude_2 sonnet default");
  await nextAccount.click();
  await expect.element(shown).toHaveTextContent("claudeAgent sonnet default");
});

it("leaves the selection alone when there is no favorite or no account to move to", async () => {
  setup();
  using toast = vi.spyOn(toastManager, "add");
  await using _screen = await render(<CycleKeys thread={accountThread("thread-stay")} locked />);
  await page.getByRole("button", { name: "Next model" }).click();
  await page.getByRole("button", { name: "Next account" }).click();

  expect(toast.mock.calls.map(([options]) => options.title)).toEqual([
    expect.stringMatching(/^No favorite models in .+\. Star models in the model picker\.$/),
    expect.stringMatching(/ is unavailable in this thread\./),
  ]);
  await expect.element(page.getByRole("status")).toHaveTextContent("claudeAgent opus low");
});

it("does not cycle to Antigravity's default model, which the picker leaves out", async () => {
  const antigravity = ProviderInstanceId.make("antigravity");
  const slugs = [ANTIGRAVITY_DEFAULT_MODEL, "gemini-flash", "gemini-pro"];
  const statuses: ServerProvider[] = [
    {
      ...providers[0]!,
      instanceId: antigravity,
      driver: ProviderDriverKind.make("antigravity"),
      models: slugs.map((slug) => ({ slug, name: slug, isCustom: false, capabilities: {} })),
    },
  ];
  const [entry] = deriveProviderInstanceEntries(statuses);
  mocks.favorites = slugs.map((model) => ({ provider: antigravity, model }));
  const onProviderModelSelect = vi.fn();
  function Keys() {
    const { cycleFavoriteModel } = useComposerModelCycle({
      disabled: false,
      environmentId,
      settings: DEFAULT_UNIFIED_SETTINGS,
      providerStatuses: statuses,
      instanceEntries: [entry!],
      modelOptionsByInstance: new Map([
        [antigravity, getAppModelOptionsForInstance(DEFAULT_UNIFIED_SETTINGS, entry!)],
      ]),
      selection: createModelSelection(antigravity, "gemini-pro"),
      reportedSelection: null,
      lockedProvider: null,
      lockedContinuationGroupKey: null,
      getModelDisabledReason: () => null,
      onProviderModelSelect,
      clearMultipleModels: () => {},
    });
    return (
      <button type="button" onClick={cycleFavoriteModel}>
        Next model
      </button>
    );
  }
  await using _screen = await render(<Keys />);
  await page.getByRole("button", { name: "Next model" }).click();

  expect(onProviderModelSelect.mock.calls.map(([, model]) => model)).toEqual(["gemini-flash"]);
});
