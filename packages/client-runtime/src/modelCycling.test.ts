import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { describe, expect, it } from "vite-plus/test";

import { nextAccountTarget, nextFavoriteModel, statedModelOptions } from "./modelCycling.ts";
import { providerModelKey } from "./modelOrdering.ts";

const first = ProviderInstanceId.make("claudeAgent");
const second = ProviderInstanceId.make("claude_2");
const third = ProviderInstanceId.make("claude_teams");
const disabled = ProviderInstanceId.make("codex");

const target = (
  instanceId: ProviderInstanceId,
  overrides: { readonly model?: null; readonly blockedReason?: string } = {},
) => ({ instanceId, model: "opus", blockedReason: null, ...overrides });

describe("nextAccountTarget", () => {
  it("steps in order, wraps, and skips an account that cannot run a model", () => {
    const targets = [
      target(first),
      target(disabled, { model: null }),
      target(second),
      target(third),
    ];
    const next = (from: ProviderInstanceId) => nextAccountTarget(targets, from)?.instanceId;

    expect([next(first), next(second), next(third)]).toEqual([second, third, first]);
    expect(nextAccountTarget([target(first)], first)).toBeNull();
  });

  it("passes over a blocked account and returns it only when nothing else is left", () => {
    const blocked = target(second, { blockedReason: "locked" });

    expect(nextAccountTarget([target(first), blocked, target(third)], first)?.instanceId).toBe(
      third,
    );
    expect(nextAccountTarget([target(first), blocked], first)).toBe(blocked);
  });
});

describe("nextFavoriteModel", () => {
  const models = ["opus", "sonnet", "haiku", "fable"].map((slug) => ({ slug }));
  const next = (favorites: ReadonlyArray<string>, current: string) =>
    nextFavoriteModel(models, new Set(favorites), second, current)?.slug ?? null;
  const starred = [providerModelKey(second, "haiku"), providerModelKey(second, "opus")];

  it("visits only this account's favorites, in list order, and wraps", () => {
    const withOtherAccount = [...starred, providerModelKey(first, "sonnet")];
    expect(next(withOtherAccount, "opus")).toBe("haiku");
    expect(next(withOtherAccount, "haiku")).toBe("opus");
  });

  it("starts at the first favorite when the current model is not one", () => {
    expect(next(starred, "fable")).toBe("opus");
  });

  it("has nowhere to go without favorites, and stays on a lone one", () => {
    expect(next([providerModelKey(first, "opus")], "opus")).toBeNull();
    expect(next([providerModelKey(second, "opus")], "opus")).toBe("opus");
  });
});

it("carries the effort a session reported unless the chat chose its own", () => {
  const selection = { instanceId: second, model: "opus" };
  const reported = { ...selection, options: [{ id: "effort", value: "high" }] };
  const chosen = [{ id: "effort", value: "low" }];

  expect(statedModelOptions(selection, reported)).toEqual(reported.options);
  expect(statedModelOptions({ ...selection, options: chosen }, reported)).toEqual(chosen);
});
