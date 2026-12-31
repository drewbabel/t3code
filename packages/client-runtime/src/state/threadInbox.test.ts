import { EnvironmentId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import { afterEach, beforeEach, describe, expect, it, vi } from "vite-plus/test";

import {
  createInboxReturnTracker,
  isThreadWorking,
  sortInboxThreadsByReturn,
} from "./threadInbox.ts";
import { resolveThreadListRowStatus, resolveThreadListStatus } from "./threadStatus.ts";

const environmentId = EnvironmentId.make("environment-1");

function thread(id: string, working: boolean) {
  return {
    id: ThreadId.make(id),
    environmentId,
    createdAt: "2026-06-01T00:00:00.000Z",
    unsettledAt: null,
    latestRun: null,
    hasActionableProposedPlan: false,
    hasPendingApprovals: false,
    hasPendingUserInput: false,
    interactionMode: "default" as const,
    runtime: working
      ? {
          status: "running" as const,
          activeRunId: null,
          providerInstanceId: ProviderInstanceId.make("codex"),
          providerName: "Codex",
          lastError: null,
          updatedAt: "2026-06-01T00:00:00.000Z",
        }
      : null,
  };
}

describe("createInboxReturnTracker", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    vi.setSystemTime(10_000);
  });
  afterEach(() => {
    vi.clearAllTimers();
    vi.useRealTimers();
  });
  it("stamps a thread when it stops working, but never on the first observation", () => {
    const tracker = createInboxReturnTracker();
    const first = tracker.observe([thread("a", true), thread("b", false)]);
    expect(first.returnedAt(thread("a", true))).toBeUndefined();
    expect(first.returnedAt(thread("b", false))).toBeUndefined();

    const held = tracker.observe([thread("a", false), thread("b", false)]);
    vi.advanceTimersByTime(2_000);
    const second = tracker.observe([thread("a", false), thread("b", false)]);
    expect(second.returnedAt(thread("a", false))).toBeDefined();
    expect(second.returnedAt(thread("b", false))).toBeUndefined();
    expect(tracker.returnedAt(thread("a", false))).toBe(second.returnedAt(thread("a", false)));
    // An earlier observation keeps its answer, so lists built from it stay valid.
    expect(held.isWorking(thread("a", false))).toBe(true);
    expect(held.returnedAt(thread("a", false))).toBeUndefined();
  });

  it("holds only placement, then expires and notifies without another shell event", () => {
    const tracker = createInboxReturnTracker();
    const notify = vi.fn();
    const unsubscribe = tracker.subscribe(notify);
    tracker.observe([thread("a", true)]);
    tracker.observe([thread("a", false)]);
    expect(isThreadWorking(thread("a", false))).toBe(false);
    expect(tracker.isWorking(thread("a", false))).toBe(true);
    vi.advanceTimersByTime(1_999);
    tracker.observe([thread("a", false)]);
    expect(tracker.isWorking(thread("a", false))).toBe(true);
    expect(tracker.returnedAt(thread("a", false))).toBeUndefined();
    vi.advanceTimersByTime(1);
    expect(tracker.isWorking(thread("a", false))).toBe(false);
    expect(tracker.returnedAt(thread("a", false))).toBe(12_000);
    expect(notify).toHaveBeenCalledTimes(1);
    unsubscribe();
  });

  it("cancels a transient return on resume and grants a fresh grace after the next finish", () => {
    const tracker = createInboxReturnTracker();
    tracker.observe([thread("a", false)]);
    expect(tracker.isWorking(thread("a", false))).toBe(false);
    tracker.observe([thread("a", true)]);
    expect(tracker.isWorking(thread("a", true))).toBe(true);
    tracker.observe([thread("a", false)]);
    vi.advanceTimersByTime(1_500);
    tracker.observe([thread("a", true)]);
    vi.advanceTimersByTime(1_000);
    expect(tracker.returnedAt(thread("a", true))).toBeUndefined();
    tracker.observe([thread("a", false)]);
    vi.advanceTimersByTime(1_999);
    expect(tracker.isWorking(thread("a", false))).toBe(true);
    vi.advanceTimersByTime(1);
    expect(tracker.returnedAt(thread("a", false))).toBe(14_500);
  });

  it.each([
    { hasPendingApprovals: true },
    { runtime: thread("a", true).runtime, pendingGuestMessageCount: 1 },
    { pinnedAt: "2026-06-01T00:00:01Z" },
  ])("ends a grace immediately for attention or manual placement: %j", (change) => {
    const tracker = createInboxReturnTracker();
    tracker.observe([thread("a", true)]);
    tracker.observe([thread("a", false)]);
    tracker.observe([{ ...thread("a", false), ...change }]);
    expect(tracker.isWorking(thread("a", false))).toBe(false);
    expect(tracker.returnedAt(thread("a", false))).toBe(10_000);
    expect(vi.getTimerCount()).toBe(0);
  });

  it("keeps manual placement until the next return, even above a thread moved to the top", () => {
    const moved = {
      ...thread("moved", false),
      activeOrderKey: "t",
      activeOrderAt: "2026-06-02T00:00:00Z",
    };
    const top = { ...moved, id: ThreadId.make("top"), activeOrderKey: "0n" };
    const middle = thread("middle", false);
    expect(sortInboxThreadsByReturn([moved, middle, top])).toEqual([top, middle, moved]);

    const returned = {
      ...moved,
      latestRun: {
        runId: RunId.make("next"),
        status: "completed" as const,
        assistantMessageId: null,
        requestedAt: "2026-06-02T01:00:00Z",
        startedAt: "2026-06-02T01:00:00Z",
        completedAt: "2026-06-02T01:00:01Z",
      },
    };
    expect(sortInboxThreadsByReturn([middle, top, returned])).toEqual([returned, top, middle]);

    const tracker = createInboxReturnTracker();
    vi.setSystemTime(Date.parse(returned.latestRun.completedAt) + 100);
    tracker.observe([{ ...moved, ...thread("moved", true) }]);
    tracker.observe([returned]);
    vi.advanceTimersByTime(2_000);
    expect(tracker.returnedAt(returned)).toBe(Date.parse(returned.latestRun.completedAt));

    // A move after the return wins, even when its server stamp reads older than the return.
    tracker.observe([{ ...returned, activeOrderAt: "2026-06-02T01:00:00Z" }]);
    expect(tracker.returnedAt(returned)).toBeUndefined();
  });

  it("stamps only stable returns and sorts them in their actual return order", () => {
    const tracker = createInboxReturnTracker();
    const a = { ...thread("a", false), createdAt: "1970-01-01T00:00:00Z" };
    const b = { ...thread("b", false), createdAt: "1970-01-01T00:00:00Z" };
    tracker.observe([thread("a", true), thread("b", true)]);
    tracker.observe([a, thread("b", true)]);
    vi.advanceTimersByTime(500);
    tracker.observe([a, b]);
    vi.advanceTimersByTime(1_500);
    expect(tracker.returnedAt(a)).toBe(12_000);
    expect(tracker.returnedAt(b)).toBeUndefined();
    vi.advanceTimersByTime(500);
    expect(sortInboxThreadsByReturn([a, b], tracker.returnedAt).map((entry) => entry.id)).toEqual([
      "b",
      "a",
    ]);
  });
});

describe("an answer the user has not opened", () => {
  const answered = (lastVisitedAt: string, laterRunAt?: string) => ({
    ...thread("answered", true),
    lastVisitedAt,
    source: {
      answeredAt: DateTime.makeUnsafe("2026-06-01T02:00:00.000Z"),
      pendingRuntimeRequest: null,
    },
    ...(laterRunAt === undefined
      ? {}
      : {
          latestRun: {
            runId: RunId.make("later"),
            assistantMessageId: null,
            status: "running" as const,
            requestedAt: laterRunAt,
            startedAt: laterRunAt,
            completedAt: null,
          },
        }),
  });
  const status = (input: ReturnType<typeof answered>) =>
    resolveThreadListRowStatus({
      ...input,
      source: { ...input.source, latestRunQuiet: false },
    });

  it("shows as answered outside Working until opened, through later runs", () => {
    for (const laterRunAt of [undefined, "2026-06-01T03:00:00.000Z"]) {
      const unseen = answered("2026-06-01T01:00:00.000Z", laterRunAt);
      expect([status(unseen), isThreadWorking(unseen)]).toEqual(["answered", false]);
      const seen = answered("2026-06-01T02:00:00.000Z", laterRunAt);
      expect([status(seen), isThreadWorking(seen)]).toEqual(["working", true]);
    }
  });

  const track = () => {
    vi.useFakeTimers();
    const tracker = createInboxReturnTracker();
    tracker.observe([{ ...thread("answered", true), lastVisitedAt: "2026-06-01T01:00:00.000Z" }]);
    return { tracker, [Symbol.dispose]: () => void vi.useRealTimers() };
  };

  it("leaves Working at the moment it shows as answered, and stays out as the reply goes on", () => {
    using t = track();
    const answer = answered("2026-06-01T01:00:00.000Z");
    const place = (row: typeof answer) => [
      status(row),
      t.tracker.observe([row], () => false).isWorking(row),
    ];
    expect(place(answer)).toEqual(["answered", false]);
    expect(place(answered("2026-06-01T01:00:00.000Z", "2026-06-01T02:00:01.000Z"))).toEqual([
      "answered",
      false,
    ]);
    vi.advanceTimersByTime(2_000);
    expect(place(answer)).toEqual(["answered", false]);
    const opened = answered("2026-06-01T02:00:00.000Z");
    expect(place(opened)).toEqual(["working", true]);
    const finished = { ...opened, runtime: null };
    expect(t.tracker.observe([finished], () => false).isWorking(finished)).toBe(true);
    vi.advanceTimersByTime(2_000);
    expect(t.tracker.isWorking(finished)).toBe(false);
  });

  it("holds a thread in view in Working until its visit lands", () => {
    using t = track();
    const answer = answered("2026-06-01T01:00:00.000Z");
    const opened = answered("2026-06-01T02:00:00.000Z");
    expect(t.tracker.observe([answer], () => true).isWorking(answer)).toBe(true);
    expect(t.tracker.observe([opened], () => true).isWorking(opened)).toBe(true);
    expect(vi.getTimerCount()).toBe(0);
    expect(t.tracker.returnedAt(opened)).toBeUndefined();
  });

  it("gives way to a question", () => {
    const asking = { ...answered("2026-06-01T01:00:00.000Z"), hasPendingUserInput: true };
    expect(status(asking)).toBe("input");
  });

  it("sorts by the answer, not by the runs after it", () => {
    const done = {
      ...thread("done", false),
      createdAt: "2026-06-01T02:30:00.000Z",
    };
    const order = (rows: ReadonlyArray<typeof done | ReturnType<typeof answered>>) =>
      sortInboxThreadsByReturn(rows).map((row) => row.id);
    expect(order([answered("2026-06-01T01:00:00.000Z", "2026-06-01T03:00:00.000Z"), done])).toEqual(
      ["done", "answered"],
    );
  });

  const at = (hour: number) => `2026-06-01T0${hour}:00:00.000Z`;
  const ended = (status: "completed" | "failed", requested: number, completed: number) => ({
    runId: RunId.make(`ran-${requested}`),
    assistantMessageId: null,
    status,
    requestedAt: at(requested),
    startedAt: at(requested),
    completedAt: at(completed),
  });
  it.each([
    ["completes", { runtime: null, latestRun: ended("completed", 3, 5) }, at(3)],
    ["fails", { runtime: null, latestRun: ended("failed", 3, 5) }, at(3)],
    ["asks a question", { hasPendingUserInput: true }, at(3)],
    // Its agents end without a run, so the answer is still the latest result.
    ["rests on its answer", { runtime: null }, null],
  ])("returns to the top when its work %s, and stays there once opened", (_name, change, runAt) => {
    vi.useFakeTimers();
    try {
      const tracker = createInboxReturnTracker();
      const list = (hour: number, rows: NonNullable<Parameters<typeof tracker.observe>[0]>) => {
        vi.setSystemTime(Date.parse(at(hour)));
        const { isWorking, returnedAt } = tracker.observe(rows);
        const active = rows.filter((row) => !isWorking(row));
        return sortInboxThreadsByReturn(active, returnedAt).map((row) => row.id);
      };
      const visited = at(1);
      const answer = { ...answered(visited), latestRun: ended("completed", 1, 2) };
      const working = { ...thread("answered", true), lastVisitedAt: visited };
      const done = { ...thread("done", false), latestRun: ended("completed", 1, 4) };
      list(1, [working, thread("done", true)]);
      list(2, [answer, thread("done", true)]);
      vi.advanceTimersByTime(2_000);
      expect(list(2, [answer, thread("done", true)])).toEqual(["answered"]);
      list(4, [answer, done]);
      vi.advanceTimersByTime(2_000);
      const running = runAt === null ? answer : answered(visited, runAt);
      expect(list(4, [running, done])).toEqual(["done", "answered"]);
      const stopped = { ...running, ...change };
      expect(list(5, [stopped, done])).toEqual(["answered", "done"]);
      const opened = { ...stopped, lastVisitedAt: at(6) };
      expect(list(6, [opened, done])).toEqual(["answered", "done"]);
      vi.advanceTimersByTime(2_000);
      expect(list(6, [opened, done])).toEqual(["answered", "done"]);
    } finally {
      vi.useRealTimers();
    }
  });
});

describe("sortInboxThreadsByReturn", () => {
  const at = (hour: number) => `2026-06-01T${String(hour).padStart(2, "0")}:00:00.000Z`;
  const ran = (hour: number) => ({
    runId: RunId.make(`run-${hour}`),
    status: "completed" as const,
    assistantMessageId: null,
    requestedAt: at(hour),
    startedAt: at(hour),
    completedAt: at(hour),
  });
  const group = { id: "group", name: "Group" };

  it("holds a group at the place its origin had when the group formed", () => {
    // A move saved before the origin's last return no longer holds.
    const origin = {
      ...thread("origin", false),
      createdAt: at(9),
      latestRun: ran(11),
      activeOrderKey: "m",
      activeOrderAt: at(10),
      group,
    };
    const other = { ...thread("other", false), createdAt: at(10) };
    const child = { ...thread("child", false), createdAt: at(12), group };
    const order = (threads: (typeof origin | typeof other)[]) =>
      sortInboxThreadsByReturn(threads).map((entry) => entry.id);
    expect(order([origin, other, child])).toEqual(["origin", "child", "other"]);
    // The origin's next run neither lifts it above a newer row nor drops it to its creation.
    const newer = { ...thread("newer", false), createdAt: at(13) };
    expect(order([{ ...origin, latestRun: ran(14) }, other, child, newer])).toEqual([
      "newer",
      "origin",
      "child",
      "other",
    ]);
    const idle = { ...origin, id: ThreadId.make("idle"), latestRun: null, activeOrderKey: null };
    expect(order([idle, other, child])).toEqual(["other", "idle", "child"]);
  });
});

describe("resolveThreadListStatus", () => {
  const runtime = {
    status: "running" as const,
    activeRunId: null,
    providerInstanceId: ProviderInstanceId.make("codex"),
    providerName: "Codex",
    lastError: null,
    updatedAt: "2026-03-09T10:00:00.000Z",
  };
  const idle = { hasPendingApprovals: false, hasPendingUserInput: false, runtime: null };

  it("prioritizes awaiting input over a running runtime, below approval", () => {
    expect(
      resolveThreadListStatus({
        ...idle,
        hasPendingUserInput: true,
        runtime,
        blockedOnThreadWait: true,
      }),
    ).toBe("input");
    expect(
      resolveThreadListStatus({
        ...idle,
        hasPendingApprovals: true,
        hasPendingUserInput: true,
        blockedOnThreadWait: true,
        runtime,
      }),
    ).toBe("approval");
  });

  it("reports worktree setup as preparing, and failed only while the latest run failed", () => {
    expect(
      resolveThreadListStatus({
        ...idle,
        runtime: { ...runtime, status: "preparing" as const },
      }),
    ).toBe("preparing");
    expect(
      resolveThreadListStatus({
        ...idle,
        runtime: { ...runtime, status: "failed" as const, lastError: "boom" },
      }),
    ).toBe("failed");
    expect(
      resolveThreadListStatus({
        ...idle,
        runtime: { ...runtime, status: "completed" as const, lastError: "persisted" },
      }),
    ).toBe("ready");
    expect(
      resolveThreadListStatus({
        ...idle,
        runtime: { ...runtime, status: "idle" as const, lastError: "persisted" },
      }),
    ).toBe("waiting");
  });
});
