import { useAtomValue } from "@effect/atom-react";
import { useGT } from "gt-react";
import { MessagesSquareIcon, QuoteIcon, Volume2Icon } from "lucide-react";
import { shortcutLabelForCommand } from "../../keybindings";
import { primaryServerKeybindingsAtom } from "../../state/server";
import { Button } from "../ui/button";
import { SharedTooltipTrigger } from "../ui/shared-tooltip";
import { use, type ComponentPropsWithRef, type MouseEventHandler, type Ref } from "react";
import { HiddenThreadContext } from "./backgroundThread";

export function AssistantSelectionMenu({
  ref,
  className = "fixed",
  onBlur,
  onKeyUp,
  citeButtonRef,
  tooLong,
  onCite,
  onAskInSideChat,
  onRead,
  dismiss,
}: Pick<ComponentPropsWithRef<"div">, "ref" | "className" | "onBlur" | "onKeyUp"> & {
  citeButtonRef?: Ref<HTMLButtonElement>;
  tooLong: boolean;
  onCite: MouseEventHandler<HTMLButtonElement> | undefined;
  onAskInSideChat: (() => void) | undefined;
  onRead?: (() => void) | undefined;
  dismiss: () => void;
}) {
  const hiddenThread = use(HiddenThreadContext);
  const gt = useGT();
  const citeShortcutLabel = shortcutLabelForCommand(
    useAtomValue(primaryServerKeybindingsAtom),
    "chat.citeSelection",
  );
  return (
    <div
      ref={ref}
      onBlur={onBlur}
      onKeyUp={onKeyUp}
      role="toolbar"
      data-assistant-selection-menu=""
      tabIndex={-1}
      aria-label={gt`Selection actions`}
      className={`${className} z-50 flex flex-wrap gap-0.5 rounded-lg border border-border bg-popover p-1 text-popover-foreground shadow-lg`}
      onPointerDown={(event) => event.preventDefault()}
      onKeyDown={(event) => {
        event.stopPropagation();
        if (event.key === "Escape" && !event.nativeEvent.isComposing) {
          event.preventDefault();
          dismiss();
        }
      }}
    >
      {onCite ? (
        <SharedTooltipTrigger
          disabled={tooLong || !citeShortcutLabel}
          render={
            <Button
              ref={citeButtonRef}
              type="button"
              size="sm"
              variant="ghost"
              disabled={tooLong}
              data-assistant-cite-action={
                hiddenThread ? undefined : tooLong ? "disabled" : "enabled"
              }
              aria-label={
                tooLong ? gt`Selection is too long to cite` : gt`Cite selection in composer`
              }
              onClick={onCite}
            />
          }
          label={
            <>
              {gt`Cite selection in composer`}
              {citeShortcutLabel ? ` (${citeShortcutLabel})` : null}
            </>
          }
        >
          <QuoteIcon aria-hidden="true" />
          {tooLong
            ? gt`Shorten selection`
            : gt({ context: "verb, button that quotes the selected text" })`Cite`}
        </SharedTooltipTrigger>
      ) : null}
      {onAskInSideChat ? (
        <Button
          type="button"
          size="sm"
          variant="ghost"
          disabled={tooLong}
          onClick={onAskInSideChat}
        >
          <MessagesSquareIcon aria-hidden="true" />
          {gt`Ask in side chat`}
        </Button>
      ) : null}
      {onRead ? (
        <Button type="button" size="sm" variant="ghost" onClick={onRead}>
          <Volume2Icon aria-hidden="true" />
          {gt`Read from here`}
        </Button>
      ) : null}
    </div>
  );
}
