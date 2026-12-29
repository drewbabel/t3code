import {
  effectiveSnoozed,
  type ThreadSnoozeShell,
} from "@t3tools/client-runtime/state/thread-settled";

export type ThreadNotificationKind = "input" | "answer" | "completion";

export interface ThreadNotificationObservation {
  /** Status and request key, or status and run without a request, while the thread needs attention. */
  readonly attention: string | null;
  /** The pending request's id, when it has one; null whenever attention is. */
  readonly requestId: string | null;
  /** The thread is idle and its latest run completed. */
  readonly settled: boolean;
  /** When the latest run completed, if it did. */
  readonly completedAt: number | null;
  /** When the latest run completed while background work still holds the thread's completion. */
  readonly heldCompletedAt: number | null;
  /** When the user's newest message was answered, while the thread goes on with other work. */
  readonly answeredAt: number | null;
  /** The user has opened the thread since that answer. */
  readonly answerSeen: boolean;
  /** The latest run answers a background-work progress wake, like a Monitor line. */
  readonly backgroundWake: boolean;
}

/** Matches the push relay's completion confirmation: a final wake can start right after a progress wake. */
export const RELEASED_COMPLETION_GRACE_MS = 5_000;

/**
 * Whether completion notifications are suppressed by snooze. A completion that landed
 * during the snooze stays suppressed even when its update is processed after the wake.
 */
export function isSnoozedForNotification(
  thread: ThreadSnoozeShell,
  completedAt: number | null,
  now: number,
): boolean {
  if (effectiveSnoozed(thread, { now: new Date(now).toISOString() })) return true;
  if (completedAt === null) return false;
  if (thread.snoozedAt != null && completedAt < Date.parse(thread.snoozedAt)) return false;
  return effectiveSnoozed(thread, { now: new Date(completedAt).toISOString() });
}

const RELEASED_KINDS = ["answer", "completion"] as const;
type ReleasedKind = (typeof RELEASED_KINDS)[number];

interface PendingRelease {
  readonly at: number;
  readonly timer: ReturnType<typeof setTimeout> | undefined;
}

export function createThreadNotificationGate<Key>(
  notify: (key: Key, kind: ThreadNotificationKind) => void,
) {
  // The newest answer and completion already notified, or deliberately skipped.
  const handled = { answer: new Map<Key, number>(), completion: new Map<Key, number>() };
  // Notifications waiting out the grace, by the time they report; no timer while paused.
  const releases = {
    answer: new Map<Key, PendingRelease>(),
    completion: new Map<Key, PendingRelease>(),
  };
  const release = (kind: ReleasedKind, key: Key, at: number) => {
    const timer = setTimeout(() => {
      releases[kind].delete(key);
      handled[kind].set(key, at);
      notify(key, kind);
    }, RELEASED_COMPLETION_GRACE_MS);
    releases[kind].set(key, { at, timer });
  };
  const isHandled = (kind: ReleasedKind, key: Key, at: number) =>
    at <= (handled[kind].get(key) ?? -Infinity);
  const skip = (kind: ReleasedKind, key: Key, at: number | null) => {
    if (at !== null && !isHandled(kind, key, at)) handled[kind].set(key, at);
  };
  const cancel = (kind: ReleasedKind, key: Key) => {
    clearTimeout(releases[kind].get(key)?.timer);
    releases[kind].delete(key);
  };
  /** Whether the release still waits for the same time, restarting a paused one. */
  const keepRelease = (kind: ReleasedKind, key: Key, at: number | null) => {
    const pending = releases[kind].get(key);
    if (pending === undefined || pending.at !== at) return false;
    if (pending.timer === undefined) release(kind, key, pending.at);
    return true;
  };
  // An answer waits, as its thread can still come to rest and notify as completed instead.
  // Later runs neither cancel nor repeat it.
  const observeAnswer = (key: Key, next: ThreadNotificationObservation, silenced: boolean) => {
    const at = next.answeredAt;
    const skipped = silenced || next.answerSeen;
    if (!skipped && keepRelease("answer", key, at)) return;
    cancel("answer", key);
    if (skipped) skip("answer", key, at);
    if (at === null || isHandled("answer", key, at) || isHandled("completion", key, at)) return;
    release("answer", key, at);
  };
  // Attention keys with a request id seen since the thread last stopped needing attention.
  const attended = new Map<Key, Set<string>>();
  const attend = (
    key: Key,
    prior: ThreadNotificationObservation | undefined,
    next: ThreadNotificationObservation,
  ): boolean => {
    if (next.attention === null) {
      attended.delete(key);
      return false;
    }
    if (next.requestId === null) return next.attention !== prior?.attention;
    const seen = attended.get(key);
    if (seen?.has(next.attention)) return false;
    if (seen) seen.add(next.attention);
    else attended.set(key, new Set([next.attention]));
    return true;
  };
  return {
    observe(
      key: Key,
      prior: ThreadNotificationObservation | undefined,
      next: ThreadNotificationObservation,
      options: { readonly archived: boolean; readonly quiet: boolean; readonly snoozed: boolean },
    ): void {
      observeAnswer(key, next, !prior || options.archived || options.snoozed);
      // The grace survives updates that keep the completion; anything else cancels it.
      const silenced = options.archived || options.quiet || options.snoozed;
      if (!silenced && keepRelease("completion", key, next.completedAt)) return;
      cancel("completion", key);
      // The first sighting, archived or snoozed threads, and stopped or silent runs never notify completion.
      if (!prior || silenced) skip("completion", key, next.completedAt);
      const fresh = attend(key, prior, next);
      if (!prior || options.archived) return;
      if (fresh) {
        notify(key, "input");
        return;
      }
      const at = next.completedAt;
      if (!next.settled || at === null || isHandled("completion", key, at)) return;
      // The end of background work can start a run of its own.
      if (next.backgroundWake || prior.heldCompletedAt === at) {
        release("completion", key, at);
        return;
      }
      handled.completion.set(key, at);
      notify(key, "completion");
    },
    /** Stops grace timers while the snapshot is stale; the next observation restarts or drops them. */
    pause(): void {
      for (const pending of Object.values(releases)) {
        for (const [key, { at, timer }] of pending) {
          clearTimeout(timer);
          pending.set(key, { at, timer: undefined });
        }
      }
    },
    /** Forgets threads that left the snapshot. */
    retain(keys: ReadonlySet<Key>): void {
      for (const kind of RELEASED_KINDS) {
        for (const key of handled[kind].keys()) if (!keys.has(key)) handled[kind].delete(key);
        for (const key of releases[kind].keys()) if (!keys.has(key)) cancel(kind, key);
      }
      for (const key of attended.keys()) if (!keys.has(key)) attended.delete(key);
    },
    clear(): void {
      for (const kind of RELEASED_KINDS) {
        for (const key of releases[kind].keys()) cancel(kind, key);
        handled[kind].clear();
      }
      attended.clear();
    },
  };
}
