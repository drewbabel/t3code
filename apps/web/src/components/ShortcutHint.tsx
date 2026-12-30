import { useAtomValue } from "@effect/atom-react";
import type { KeybindingCommand } from "@t3tools/contracts/keybindings";

import { shortcutLabelForCommand, type ShortcutMatchContext } from "../keybindings";
import { primaryServerKeybindingsAtom } from "../state/server";
import { MenuShortcut } from "./ui/menu";

export function ShortcutHint({
  command,
  context = {},
  dot = false,
}: {
  command: KeybindingCommand;
  context?: Partial<ShortcutMatchContext>;
  dot?: boolean;
}) {
  const keybindings = useAtomValue(primaryServerKeybindingsAtom);
  const shortcutLabel = shortcutLabelForCommand(keybindings, command, { context });
  if (!shortcutLabel) return null;
  return <MenuShortcut>{dot ? ` · ${shortcutLabel}` : ` (${shortcutLabel})`}</MenuShortcut>;
}
