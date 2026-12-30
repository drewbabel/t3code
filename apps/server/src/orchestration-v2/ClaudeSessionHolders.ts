import { ThreadId } from "@t3tools/contracts/baseSchemas";
import { OrchestrationV2SessionPlace } from "@t3tools/contracts/orchestrationV2";
import * as AgentScope from "@t3tools/shared/AgentScope";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import * as PortScanner from "../preview/PortScanner.ts";
import * as ProcessLauncher from "../process/ProcessLauncher.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as AgentSessionScanner from "../project/AgentSessionScanner.ts";

const PLACE_NAMES: Record<OrchestrationV2SessionPlace, string> = {
  terminal: "a terminal",
  "t3-code": "another T3 Code",
  other: "another app",
};

export class ThreadManagementSessionInUseError extends Schema.TaggedError<ThreadManagementSessionInUseError>()(
  "ThreadManagementSessionInUseError",
  {
    threadId: ThreadId,
    openIn: OrchestrationV2SessionPlace,
    pid: Schema.Int,
    /** False when the sender is an older client, which can only send again. */
    canAsk: Schema.Boolean,
  },
) {
  override get message(): string {
    const open = `Not sent: this chat is also open in ${PLACE_NAMES[this.openIn]} (process ${this.pid}). If both continue it, Claude forgets the messages of one of them.`;
    return this.canAsk
      ? `${open} Close it there first.`
      : `${open} Close it there first, or send again to continue anyway.`;
  }
}

export interface ClaudeSessionHolder {
  /** Names one process for good, although its pid can be used again. */
  readonly key: string;
  readonly pid: number;
  readonly openIn: OrchestrationV2SessionPlace;
}

/** Finds a live process, other than this server's own, that has a Claude chat open. */
export const ClaudeSessionHolders = Context.Reference<
  ((sessionId: string) => Effect.Effect<ClaudeSessionHolder | undefined>) | undefined
>("t3/orchestration-v2/ClaudeSessionHolders", { defaultValue: () => undefined });

// Claude Code writes `sessions/<pid>.json` in its config folder while it runs. A killed process
// leaves its file behind.
const SESSION_FILE = /^\d+\.json$/;
const decodeSessionFile = Schema.decodeUnknownOption(
  Schema.fromJsonString(
    Schema.Struct({
      pid: Schema.Int,
      sessionId: Schema.String,
      procStart: Schema.String,
      entrypoint: Schema.optional(Schema.String),
    }),
  ),
);

function placeOf(entrypoint: string | undefined): OrchestrationV2SessionPlace {
  if (entrypoint === "cli") return "terminal";
  return entrypoint === "t3-code" ? "t3-code" : "other";
}

export const make = Effect.gen(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const scanner = yield* AgentSessionScanner.AgentSessionScanner;
  const processRunner = yield* ProcessRunner.make();
  const processLauncher = yield* ProcessLauncher.ProcessLauncher;
  const platform = yield* HostProcess.Platform;
  const ownAgents = (yield* AgentScope.AgentScope).processes?.roots;

  // `ps` prints the parent and the start time, which Claude Code records the same way on macOS.
  const isLiveElsewhere = Effect.fnUntraced(function* (pid: number, procStart: string) {
    if (platform === "win32") return false;
    const { code, stdout } = yield* processRunner.run({
      command: "ps",
      args: ["-o", "ppid=,lstart=", "-p", String(pid)],
      env: { LC_ALL: "C", TZ: "UTC0" },
      timeout: "2 seconds",
    });
    const [ppid, ...started] = stdout.trim().split(/\s+/);
    return (
      code === 0 &&
      !PortScanner.isServerSpawnedChild(
        Number(ppid),
        process.pid,
        yield* processLauncher.currentPid,
      ) &&
      (platform !== "darwin" || started.join(" ") === procStart.trim().split(/\s+/).join(" "))
    );
  });

  return Effect.fn("ClaudeSessionHolders.find")(
    function* (sessionId: string) {
      for (const { homePath } of yield* scanner.claudeHomes) {
        const folder = path.join(homePath, "sessions");
        const names = yield* fileSystem
          .readDirectory(folder)
          .pipe(Effect.orElseSucceed((): ReadonlyArray<string> => []));
        for (const name of names) {
          if (!SESSION_FILE.test(name)) continue;
          const file = yield* fileSystem
            .readFileString(path.join(folder, name))
            .pipe(Effect.option, Effect.map(Option.flatMap(decodeSessionFile)));
          if (Option.isNone(file) || file.value.sessionId !== sessionId) continue;
          const { pid, procStart, entrypoint } = file.value;
          // Other agents can stay listed after they exit, when their pid may be reused.
          if (ownAgents?.get(pid)?.agent === "claude") continue;
          if (yield* isLiveElsewhere(pid, procStart)) {
            return { key: `${pid}:${procStart}`, pid, openIn: placeOf(entrypoint) };
          }
        }
      }
      return undefined;
    },
    Effect.catch((cause) =>
      Effect.logWarning("Could not check whether a chat is open elsewhere", { cause }).pipe(
        Effect.as<ClaudeSessionHolder | undefined>(undefined),
      ),
    ),
  );
});

export const layer = Layer.effect(ClaudeSessionHolders, make);
