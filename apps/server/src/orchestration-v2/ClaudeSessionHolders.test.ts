// oxlint-disable effecttsgo/node-builtin-import -- the holder must be a real process with a real parent
import * as NodeChildProcess from "node:child_process";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { CommandId, ProviderThreadId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import * as AgentScope from "@t3tools/shared/AgentScope";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import * as Path from "effect/Path";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProcessLauncher from "../process/ProcessLauncher.ts";
import * as AgentSessionScanner from "../project/AgentSessionScanner.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ClaudeSessionHolders from "./ClaudeSessionHolders.ts";
import * as CommandReceiptStore from "./CommandReceiptStore.ts";
import * as EventSink from "./EventSink.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";
import {
  makeProviderThread,
  makeThread,
  providerThreadUpdatedEvent,
  threadCreatedEvent,
} from "../../testkit/PersistenceFixtures.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";

const SESSION_ID = "020e7f00-dce6-406b-8ec6-ed90498945d6";
const OWN_SESSION_ID = "020e7f00-dce6-406b-8ec6-ed90498945d7";
const ENDED_SESSION_ID = "020e7f00-dce6-406b-8ec6-ed90498945d8";
const REUSED_SESSION_ID = "020e7f00-dce6-406b-8ec6-ed90498945d9";

const readProcess = (pid: number, field: "lstart" | "ppid") =>
  NodeChildProcess.execFileSync("ps", ["-o", `${field}=`, "-p", String(pid)], {
    env: { ...process.env, LC_ALL: "C", TZ: "UTC0" },
    encoding: "utf8",
  }).trim();

it.live(
  "finds only a live process outside this server that still is the one in the session file",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const homePath = yield* fs.makeTempDirectoryScoped({ prefix: "t3-session-holders-" });
      yield* fs.makeDirectory(path.join(homePath, "sessions"));
      const kill = (pid: number) => Effect.sync(() => process.kill(pid));
      // The shell exits, so the sleep it leaves is no child of this process.
      const elsewhere = yield* Effect.acquireRelease(
        Effect.sync(() =>
          Number(
            NodeChildProcess.execFileSync("sh", ["-c", "sleep 60 >/dev/null 2>&1 & echo $!"], {
              encoding: "utf8",
            }),
          ),
        ),
        kill,
      );
      const own = yield* Effect.acquireRelease(
        Effect.sync(() => NodeChildProcess.spawn("sleep", ["60"]).pid!),
        kill,
      );
      const write = (name: string, value: unknown) =>
        fs.writeFileString(path.join(homePath, "sessions", name), JSON.stringify(value));
      const procStart = readProcess(elsewhere, "lstart");
      yield* write(`${elsewhere}.json`, {
        pid: elsewhere,
        sessionId: SESSION_ID,
        procStart,
        entrypoint: "cli",
      });
      yield* write(`${own}.json`, {
        pid: own,
        sessionId: OWN_SESSION_ID,
        procStart: readProcess(own, "lstart"),
        entrypoint: "t3-code",
      });
      yield* write("999999.json", { pid: 999_999, sessionId: ENDED_SESSION_ID, procStart });
      yield* write("1.json", {
        pid: elsewhere,
        sessionId: REUSED_SESSION_ID,
        procStart: "Thu Jan  1 00:00:00 2026",
      });
      yield* fs.writeFileString(path.join(homePath, "sessions", "2.json"), "{");

      const makeFind = ClaudeSessionHolders.make.pipe(
        Effect.provideService(
          AgentSessionScanner.AgentSessionScanner,
          AgentSessionScanner.AgentSessionScanner.of({
            claudeHomes: Effect.succeed([{ homePath }]),
          } as unknown as AgentSessionScanner.AgentSessionScanner["Service"]),
        ),
      );
      const find = yield* makeFind;
      expect(yield* find(SESSION_ID)).toEqual({
        key: `${elsewhere}:${procStart}`,
        pid: elsewhere,
        openIn: "terminal",
      });
      expect(yield* find(OWN_SESSION_ID)).toBeUndefined();
      expect(yield* find(ENDED_SESSION_ID)).toBeUndefined();
      if ((yield* HostProcess.Platform) === "darwin") {
        expect(yield* find(REUSED_SESSION_ID)).toBeUndefined();
      }

      const findLaunched = yield* makeFind.pipe(
        Effect.provideService(ProcessLauncher.ProcessLauncher, {
          currentPid: Effect.succeed(Number(readProcess(elsewhere, "ppid"))),
        }),
      );
      expect(yield* findLaunched(SESSION_ID)).toBeUndefined();

      let lookups = 0;
      const levels: Array<string> = [];
      const makeFindWithoutPs = makeFind.pipe(
        Effect.provideService(AgentScope.AgentScope, {
          ...AgentScope.AgentScope.defaultValue(),
          processes: {
            roots: new Map([
              [own, { agent: "claude", registeredAt: 0 }],
              [elsewhere, { agent: "codex", registeredAt: 0 }],
            ]),
            register: () => () => {},
          },
        }),
        Effect.provideService(
          ChildProcessSpawner.ChildProcessSpawner,
          ChildProcessSpawner.make(() => {
            lookups++;
            return Effect.die("ps is missing");
          }),
        ),
      );
      const findWithoutPs = yield* makeFindWithoutPs;
      const logger = Logger.make(({ logLevel }) => {
        levels.push(logLevel);
      });
      yield* Effect.gen(function* () {
        expect(yield* findWithoutPs(OWN_SESSION_ID)).toBeUndefined();
        expect({ lookups, levels }).toEqual({ lookups: 0, levels: [] });
        expect(yield* findWithoutPs(SESSION_ID)).toBeUndefined();
        expect({ lookups, levels }).toEqual({ lookups: 1, levels: ["Warn"] });
        const findOnWindows = yield* makeFindWithoutPs.pipe(
          Effect.provideService(HostProcess.Platform, "win32"),
        );
        expect(yield* findOnWindows(SESSION_ID)).toBeUndefined();
        expect({ lookups, levels }).toEqual({ lookups: 1, levels: ["Warn"] });
      }).pipe(Effect.provide(Logger.layer([logger])));
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect("refuses a send to a chat open elsewhere until the sender allows it", () => {
  let pid = 1;
  const layerDb = SqlitePersistence.layerMemory;
  const layerCore = ProviderReplayHarness.layerWithRegistry(
    { name: "claude-session-holders" },
    ProviderAdapterRegistry.layerFromAdapters([]),
    { databaseLayer: layerDb, runEffectWorker: false },
  );
  const layerHolders = Layer.succeed(ClaudeSessionHolders.ClaudeSessionHolders, (sessionId) =>
    Effect.succeed(
      sessionId === SESSION_ID ? { key: `${pid}`, pid, openIn: "terminal" } : undefined,
    ),
  );
  const layerThreads = Layer.fresh(ThreadManagementService.layerWithLegacyImporter).pipe(
    Layer.provide(
      Layer.mergeAll(
        layerCore,
        CommandReceiptStore.layer.pipe(Layer.provide(layerDb)),
        ServerSettings.layerTest(),
        layerHolders,
      ),
    ),
    Layer.provideMerge(layerCore),
  );
  return Effect.gen(function* () {
    const threads = yield* ThreadManagementService.ThreadManagementService;
    const sink = yield* EventSink.EventSinkV2;
    const now = yield* DateTime.now;
    const seed = Effect.fnUntraced(function* (name: string, nativeId: string) {
      const threadId = ThreadId.make(name);
      const driver = ProviderDriverKind.make("claudeAgent");
      const providerThread = makeProviderThread(
        threadId,
        ProviderThreadId.make(`${name}:provider-thread`),
        now,
        { driver, nativeThreadRef: { driver, nativeId, strength: "strong" } },
      );
      yield* sink.write({
        events: [
          threadCreatedEvent(
            `${name}:thread`,
            { ...makeThread(threadId, now), activeProviderThreadId: providerThread.id },
            now,
          ),
          providerThreadUpdatedEvent(`${name}:provider`, providerThread),
        ],
      });
      let sends = 0;
      return (allowSessionInUse?: boolean) =>
        threads
          .assertSessionNotInUse({
            threadId,
            commandId: CommandId.make(`${name}:${sends++}`),
            allowSessionInUse,
          })
          .pipe(Effect.match({ onSuccess: () => "sent", onFailure: (error) => error.message }));
    });

    const free = yield* seed("free", OWN_SESSION_ID);
    expect(yield* free(false)).toBe("sent");

    const asking = yield* seed("asking", SESSION_ID);
    expect(yield* asking(false)).toMatch(
      /open in a terminal \(process 1\).*Close it there first\.$/,
    );
    expect(yield* asking(false)).toMatch(/^Not sent/);
    expect(yield* asking(true)).toBe("sent");
    expect(yield* asking(false)).toBe("sent");
    pid = 2;
    expect(yield* asking(false)).toMatch(/process 2/);
    expect(yield* asking(true)).toBe("sent");
    yield* threads.dispatch({
      type: "thread.delete",
      commandId: CommandId.make("asking:delete"),
      threadId: ThreadId.make("asking"),
    });
    expect(yield* asking(false)).toMatch(/process 2/);

    const older = yield* seed("older", SESSION_ID);
    expect(yield* older()).toMatch(/or send again to continue anyway\.$/);
    expect(yield* older()).toBe("sent");
  }).pipe(Effect.provide(layerThreads));
});
