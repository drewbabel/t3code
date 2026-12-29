import { describe, expect, it, vi } from "vite-plus/test";

import {
  createThreadNotificationGate,
  isSnoozedForNotification,
  RELEASED_COMPLETION_GRACE_MS,
  type ThreadNotificationObservation,
} from "./ThreadNotificationCoordinator.logic";

const working: ThreadNotificationObservation = {
  attention: null,
  requestId: null,
  settled: false,
  completedAt: null,
  heldCompletedAt: null,
  answeredAt: null,
  answerSeen: false,
  backgroundWake: false,
};
const completed = (at: number): ThreadNotificationObservation => ({
  ...working,
  settled: true,
  completedAt: at,
});
/** Background work holds a run that completed, after the user's message was answered. */
const held = (at: number, answeredAt = at): ThreadNotificationObservation => ({
  ...working,
  heldCompletedAt: at,
  answeredAt,
});
const waking: ThreadNotificationObservation = { ...working, backgroundWake: true };
const woke = (at: number): ThreadNotificationObservation => ({
  ...completed(at),
  backgroundWake: true,
});
const visible = { archived: false, quiet: false, snoozed: false };
const snoozed = { ...visible, snoozed: true };

function fakeTimers(): Disposable {
  vi.useFakeTimers();
  return { [Symbol.dispose]: () => void vi.useRealTimers() };
}

function harness() {
  const notify = vi.fn();
  const gate = createThreadNotificationGate<string>(notify);
  let prior: ThreadNotificationObservation | undefined;
  const observe = (next: ThreadNotificationObservation, options = visible) => {
    gate.observe("thread", prior, next, options);
    prior = next;
  };
  return { gate, notify, observe };
}

describe("createThreadNotificationGate", () => {
  it("skips a completion seen while snoozed, but still notifies attention", () => {
    const { notify, observe } = harness();
    observe(working);
    observe(completed(1), snoozed);
    observe({ ...completed(1) });
    expect(notify).not.toHaveBeenCalled();
    observe({ ...working, attention: "run-2:approval" }, snoozed);
    expect(notify.mock.calls).toEqual([["thread", "input"]]);
  });

  it("notifies a completion immediately and only once", () => {
    const { notify, observe } = harness();
    observe(working);
    observe(completed(1));
    expect(notify.mock.calls).toEqual([["thread", "completion"]]);
    observe({ ...completed(1) });
    observe(working);
    observe(completed(1));
    expect(notify).toHaveBeenCalledTimes(1);
  });

  it("notifies each newer completion immediately", () => {
    const { notify, observe } = harness();
    observe(working);
    observe(completed(1));
    observe(working);
    observe(completed(2));
    expect(notify.mock.calls).toEqual([
      ["thread", "completion"],
      ["thread", "completion"],
    ]);
    observe(completed(1));
    expect(notify).toHaveBeenCalledTimes(2);
  });

  it("notifies each attention once per stretch and still notifies the subsequent completion", () => {
    const { notify, observe } = harness();
    observe(working);
    const attention = { ...working, attention: "run-1:approval:a", requestId: "a" };
    observe(attention);
    expect(notify.mock.calls).toEqual([["thread", "input"]]);
    observe({ ...attention });
    expect(notify).toHaveBeenCalledTimes(1);
    observe({ ...attention, attention: "run-1:approval:b", requestId: "b" });
    observe(attention);
    expect(notify).toHaveBeenCalledTimes(2);
    observe(working);
    observe(attention);
    expect(notify).toHaveBeenCalledTimes(3);
    const subagent = { ...attention, attention: "run-1:approval:", requestId: null };
    observe(subagent);
    observe(attention);
    observe(subagent);
    expect(notify).toHaveBeenCalledTimes(5);
    observe(working);
    observe(completed(1));
    expect(notify.mock.calls).toEqual([
      ["thread", "input"],
      ["thread", "input"],
      ["thread", "input"],
      ["thread", "input"],
      ["thread", "input"],
      ["thread", "completion"],
    ]);
  });

  it("never notifies existing, archived or stopped completions, including when unarchived", () => {
    const { notify, observe } = harness();
    observe(completed(1));
    observe(working);
    observe(completed(2), { ...visible, quiet: true });
    observe(completed(2));
    observe(working);
    observe(completed(3), { ...visible, archived: true });
    observe(completed(3));
    expect(notify).not.toHaveBeenCalled();
    observe(working);
    observe(completed(4));
    expect(notify.mock.calls).toEqual([["thread", "completion"]]);
  });

  it("waits out the grace before notifying a wake's completion, and a final wake replaces it", () => {
    using _timers = fakeTimers();
    const { notify, observe } = harness();
    observe(working);
    observe(completed(1));
    // Held until the monitor left, or completing after it already had: either way unheld here.
    observe(waking);
    observe(woke(2));
    expect(notify).toHaveBeenCalledTimes(1);
    observe(working);
    vi.advanceTimersByTime(RELEASED_COMPLETION_GRACE_MS);
    expect(notify).toHaveBeenCalledTimes(1);
    observe(completed(3));
    vi.advanceTimersByTime(RELEASED_COMPLETION_GRACE_MS);
    expect(notify.mock.calls).toEqual([
      ["thread", "completion"],
      ["thread", "completion"],
    ]);
  });
});

describe("createThreadNotificationGate answers", () => {
  function answers() {
    const timers = fakeTimers();
    const { notify, ...rest } = harness();
    const elapse = () => vi.advanceTimersByTime(RELEASED_COMPLETION_GRACE_MS);
    const kinds = () => notify.mock.calls.map(([, kind]) => kind as string);
    return { ...rest, elapse, kinds, [Symbol.dispose]: () => timers[Symbol.dispose]() };
  }

  it("notifies an answer once through later runs, then the thread coming to rest", () => {
    using t = answers();
    t.observe(working);
    t.observe(held(1));
    t.observe({ ...working, answeredAt: 1 });
    t.elapse();
    expect(t.kinds()).toEqual(["answer"]);
    t.observe(held(2, 1));
    t.elapse();
    t.observe({ ...working, answeredAt: 1 });
    t.observe(completed(3));
    t.elapse();
    expect(t.kinds()).toEqual(["answer", "completion"]);
  });

  it("notifies the answer's own completion once its background work ends without a run", () => {
    using t = answers();
    t.observe(working);
    t.observe(held(1));
    t.elapse();
    t.observe(completed(1));
    t.elapse();
    expect(t.kinds()).toEqual(["answer", "completion"]);
  });

  it("notifies only the completion when the thread comes to rest within the grace", () => {
    using t = answers();
    t.observe(working);
    t.observe(held(1));
    t.observe(completed(1));
    t.elapse();
    expect(t.kinds()).toEqual(["completion"]);
  });

  it("lets a run started by the end of the background work replace the completion", () => {
    using t = answers();
    t.observe(working);
    t.observe(held(1));
    t.elapse();
    t.observe(completed(1));
    t.observe({ ...working, answeredAt: 1 });
    t.elapse();
    t.observe(completed(2));
    expect(t.kinds()).toEqual(["answer", "completion"]);
  });

  it("notifies each newer answer", () => {
    using t = answers();
    t.observe(working);
    t.observe(held(1));
    t.elapse();
    t.observe(working);
    t.observe(held(2));
    t.elapse();
    expect(t.kinds()).toEqual(["answer", "answer"]);
  });

  it("does not repeat an answer that a later message hid until it was cancelled", () => {
    using t = answers();
    t.observe(working);
    t.observe(held(1));
    t.elapse();
    t.observe(working);
    t.observe(held(1));
    t.elapse();
    expect(t.kinds()).toEqual(["answer"]);
  });

  it.each([
    ["first sighting", (t: ReturnType<typeof answers>) => t.observe(held(1))],
    [
      "one in a snoozed thread",
      (t: ReturnType<typeof answers>) => {
        t.observe(working);
        t.observe(held(1), snoozed);
      },
    ],
    [
      "one in an archived thread",
      (t: ReturnType<typeof answers>) => {
        t.observe(working);
        t.observe(held(1), { ...visible, archived: true });
      },
    ],
    [
      "one opened within the grace",
      (t: ReturnType<typeof answers>) => {
        t.observe(working);
        t.observe(held(1));
        t.observe({ ...held(1), answerSeen: true });
      },
    ],
    [
      "one already notified as completed",
      (t: ReturnType<typeof answers>) => {
        t.observe(completed(0));
        t.observe(completed(1), snoozed);
      },
    ],
  ])("never notifies %s, even when marked unread later", (_name, arrange) => {
    using t = answers();
    arrange(t);
    t.observe({ ...held(1) });
    t.elapse();
    expect(t.kinds()).toEqual([]);
  });

  it("pauses an answer while the snapshot is stale", () => {
    using t = answers();
    t.observe(working);
    t.observe(held(1));
    t.gate.pause();
    t.elapse();
    expect(t.kinds()).toEqual([]);
    t.observe(held(1));
    t.elapse();
    expect(t.kinds()).toEqual(["answer"]);
  });
});

describe("isSnoozedForNotification", () => {
  const snoozedAt = Date.parse("2026-01-01T11:00:00.000Z");
  const wakeAt = Date.parse("2026-01-01T12:00:00.000Z");
  const thread = {
    snoozedAt: new Date(snoozedAt).toISOString(),
    snoozedUntil: new Date(wakeAt).toISOString(),
    hasPendingApprovals: false,
    hasPendingUserInput: false,
  };
  const later = wakeAt + 60_000;

  it.each([
    ["during the snooze, processed after the wake", thread, wakeAt - 1, later, true],
    ["before the snooze, processed after the wake", thread, snoozedAt - 1, later, false],
  ])("a completion %s is suppressed: %s", (_name, shell, completedAt, now, expected) => {
    expect(isSnoozedForNotification(shell, completedAt, now)).toBe(expected);
  });
});
