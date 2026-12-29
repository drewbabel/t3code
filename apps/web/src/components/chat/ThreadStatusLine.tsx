import { snoozeRemainingLabel } from "@t3tools/client-runtime/state/thread-settled";
import { useGT, useMessages } from "gt-react";
import { AlarmClockIcon, CheckCircle2Icon } from "lucide-react";
import type { ReactNode } from "react";

import { useNowMinute } from "../../hooks/useNowMinute";
import { formatRelativeTimeLabel } from "@t3tools/client-runtime/relative-time";
import { ShortcutHint } from "../ShortcutHint";
import { InlineButton } from "../ui/button";
import { SharedTooltipTrigger } from "../ui/shared-tooltip";

export function ThreadStatusLine(props: {
  readonly icon: ReactNode;
  readonly label: string;
  readonly actionLabel: string;
  readonly actionDisabled?: boolean;
  readonly actionTooltip?: ReactNode;
  readonly onAction: () => void;
  // Set for clock-dependent labels to trigger updates.
  readonly clockMinute?: string;
}) {
  return (
    <div
      data-chat-thread-status-line="true"
      className="mx-auto flex w-full min-w-0 max-w-(--chat-content-max-width) items-center gap-1.5 px-1 pb-2 text-muted-foreground text-xs [&_svg]:size-3.5 [&_svg]:shrink-0"
    >
      {props.icon}
      <span className="min-w-0 truncate">{props.label}</span>
      <span aria-hidden="true">·</span>
      <SharedTooltipTrigger
        disabled={!props.actionTooltip || props.actionDisabled}
        render={<InlineButton disabled={props.actionDisabled} onClick={props.onAction} />}
        label={props.actionTooltip}
      >
        {props.actionLabel}
      </SharedTooltipTrigger>
    </div>
  );
}

export function SnoozedThreadStatusLine(props: {
  readonly snoozedUntil: string | null;
  readonly isUnsnoozing: boolean;
  readonly actionDisabled: boolean;
  readonly onAction: () => void;
}) {
  const gt = useGT();
  const messages = useMessages();
  const nowMinute = useNowMinute();
  // Same rounding as the sidebar's snoozed shelf, so both read the same hour.
  const label =
    snoozeRemainingLabel(props.snoozedUntil, { now: `${nowMinute}:00.000Z` }, messages) ??
    gt({ context: "thread status" })`Snoozed`;
  return (
    <ThreadStatusLine
      icon={<AlarmClockIcon />}
      label={label}
      clockMinute={nowMinute}
      actionLabel={props.isUnsnoozing ? gt`Waking...` : gt`Wake now`}
      actionDisabled={props.actionDisabled}
      onAction={props.onAction}
    />
  );
}

export function SettledThreadStatusLine(props: {
  readonly settledAt: string | null;
  readonly isUnsettling: boolean;
  readonly actionDisabled: boolean;
  readonly onAction: () => void;
}) {
  const gt = useGT();
  const messages = useMessages();
  const nowMinute = useNowMinute();
  const nowMs = Date.parse(`${nowMinute}:00.000Z`);
  return (
    <ThreadStatusLine
      icon={<CheckCircle2Icon />}
      label={
        props.settledAt
          ? gt`Settled ${{ time: formatRelativeTimeLabel(props.settledAt, messages, nowMs) }}`
          : gt({ context: "thread status" })`Settled`
      }
      clockMinute={nowMinute}
      actionLabel={props.isUnsettling ? gt`Un-settling...` : gt`Un-settle`}
      actionTooltip={
        <>
          {gt`Un-settle thread`}
          <ShortcutHint command="thread.settle" />
        </>
      }
      actionDisabled={props.actionDisabled}
      onAction={props.onAction}
    />
  );
}
