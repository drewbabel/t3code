import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  MessageId,
  ProjectId,
  ProviderSessionId,
  ProviderThreadId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2DomainEvent,
  OrchestrationV2Run,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as ServerConfig from "../config.ts";
import { ClaudeProviderCapabilities } from "../orchestration-v2/Adapters/ClaudeAdapterSupport.ts";
import * as CommandReceiptStore from "../orchestration-v2/CommandReceiptStore.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as EventStore from "../orchestration-v2/EventStore.ts";
import * as LegacyV1ThreadImporter from "../orchestration-v2/legacy/LegacyV1ThreadImporter.ts";
import * as ProjectionMaintenance from "../orchestration-v2/ProjectionMaintenance.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadCommandExecutor from "../orchestration-v2/ThreadCommandExecutor.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as TurnItemPositionStore from "../orchestration-v2/TurnItemPositionStore.ts";
import * as ProviderSessionRuntime from "../persistence/ProviderSessionRuntime.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as WorkspacePaths from "../workspace/WorkspacePaths.ts";
import * as AgentSessionImporter from "./AgentSessionImporter.ts";
import * as AgentSessionScanner from "./AgentSessionScanner.ts";
import * as ClaudeSessionSync from "./ClaudeSessionSync.ts";
import * as ManagedProjectFolders from "./ManagedProjectFolders.ts";
import * as ProjectEnrichmentService from "./ProjectEnrichmentService.ts";
import * as ProjectFaviconResolver from "./ProjectFaviconResolver.ts";
import * as ProjectService from "./ProjectService.ts";
import * as RepositoryIdentityResolver from "./RepositoryIdentityResolver.ts";
import * as T3ProjectFileLoader from "./T3ProjectFileLoader.ts";

const projectId = ProjectId.make("claude-session-sync-project");
const scratchProjectId = ProjectId.make("claude-session-sync-scratch");
const providerInstanceId = ProviderInstanceId.make("claudeAgent");
const linkedInstanceId = ProviderInstanceId.make("claude_2");
const sessionId = "7a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d";
const threadId = ThreadId.make(`import:claudeAgent:${sessionId}`);
const timestamp = "2026-09-01T10:00:00.000Z";
const now = DateTime.makeUnsafe(timestamp);

const layerDatabase = SqlitePersistence.layerMemory;
const layerStores = Layer.mergeAll(
  EventStore.layer,
  ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layerDigest)),
).pipe(Layer.provideMerge(layerDatabase));
const layerPersistence = Layer.mergeAll(
  layerStores,
  EventSink.layer.pipe(Layer.provide(layerStores)),
  ProviderSessionRuntime.layer.pipe(Layer.provide(layerDatabase)),
  ProjectStore.layer.pipe(Layer.provide(layerDatabase)),
  TurnItemPositionStore.layer.pipe(Layer.provide(layerDatabase)),
  ProjectionMaintenance.layer.pipe(Layer.provide(layerDatabase)),
  IdAllocator.layer,
  ThreadCommandExecutor.layer,
  Layer.succeed(HostProcess.HomeDirectory, "/nonexistent"),
).pipe(Layer.provideMerge(NodeCrypto.layerSecureRandom), Layer.provideMerge(NodeServices.layer));

const makeSync = Effect.fn("ClaudeSessionSync.test.makeSync")(function* (
  options: { readonly syncClaudeSessions?: boolean; readonly showChats?: boolean } = {},
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  yield* TestClock.setTime(DateTime.toEpochMillis(now) + 60_000);
  const homePath = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3code-claude-sync-" });
  const workspaceRoot = yield* fileSystem.makeTempDirectoryScoped({
    prefix: "t3code-workspace-sync-",
  });
  const project = {
    projectId,
    title: "Project",
    workspaceRoot,
    defaultModelSelection: null,
    scripts: [],
    createdAt: timestamp,
    updatedAt: timestamp,
  };
  const projectStore = yield* ProjectStore.ProjectStoreV2;
  const scratchRoot = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3code-scratch-sync-" });
  for (const [index, payload] of [
    project,
    { ...project, projectId: scratchProjectId, title: "No project", workspaceRoot: scratchRoot },
  ].entries()) {
    yield* projectStore.apply({
      type: "project.created",
      eventId: EventId.make(`seed:project-${index}`),
      sequence: index + 1,
      aggregateKind: "project",
      aggregateId: payload.projectId,
      occurredAt: timestamp,
      commandId: null,
      causationEventId: null,
      correlationId: null,
      metadata: {},
      payload,
    });
  }
  const linkedHomePath = path.join(
    yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3code-claude-link-" }),
    "claude-2",
  );
  yield* fileSystem.symlink(homePath, linkedHomePath);
  const driver = ProviderDriverKind.make("claudeAgent");
  const { showChats = true, syncClaudeSessions = true } = options;
  const layerSettings = ServerSettings.layerTest({
    syncClaudeSessions,
    providerInstances: {
      [linkedInstanceId]: { driver, showChats, config: { homePath: linkedHomePath } },
      [providerInstanceId]: { driver, showChats, config: { homePath } },
    },
  });
  const layerConfig = ServerConfig.layerTest(homePath, { prefix: "t3code-claude-sync-config-" });
  const databaseLayer = Layer.succeedContext(yield* Layer.build(layerDatabase));
  const layerOrchestrator = ProviderReplayHarness.layerWithRegistry(
    { name: "claude-session-sync" },
    ProviderAdapterRegistry.layerFromAdapters([
      {
        instanceId: providerInstanceId,
        driver,
        getCapabilities: () => Effect.succeed(ClaudeProviderCapabilities),
        planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
        openSession: () => Effect.die("No turn runs here"),
      },
    ]),
    { databaseLayer, runEffectWorker: false },
  );
  const layerWorkspacePaths = WorkspacePaths.layer;
  const layerProjectService = ProjectService.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        LegacyV1ThreadImporter.layer,
        layerWorkspacePaths,
        layerSettings,
        layerConfig,
        ProjectEnrichmentService.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              Layer.succeed(RepositoryIdentityResolver.RepositoryIdentityResolver, {
                resolve: () => Effect.succeed(null),
              }),
              ProjectFaviconResolver.layer.pipe(
                Layer.provide(Layer.mergeAll(layerWorkspacePaths, T3ProjectFileLoader.layer)),
              ),
            ),
          ),
        ),
      ),
    ),
  );
  const layerScanner = Layer.fresh(AgentSessionScanner.layer).pipe(
    Layer.provide(Layer.merge(layerSettings, layerConfig)),
  );
  const layerImporter = AgentSessionImporter.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        layerScanner,
        layerSettings,
        ProviderAdapterRegistry.layerFromAdapters([]),
        layerProjectService,
      ),
    ),
  );
  const opened: Array<string> = [];
  const stated: Array<string> = [];
  const bytes = { read: 0 };
  const beforeOpen = { wait: Effect.void };
  // Run again to restart
  const startSync = ClaudeSessionSync.make.pipe(
    Effect.provideService(FileSystem.FileSystem, {
      ...fileSystem,
      open: (filePath, openOptions) =>
        Effect.suspend(() => {
          opened.push(path.basename(filePath, ".jsonl"));
          return beforeOpen.wait;
        }).pipe(
          Effect.andThen(fileSystem.open(filePath, openOptions)),
          Effect.map((file) => {
            const readAlloc = file.readAlloc.bind(file);
            return Object.assign(file, {
              readAlloc: (size: number) =>
                Effect.map(readAlloc(size), (block) => {
                  bytes.read += Option.getOrUndefined(block)?.byteLength ?? 0;
                  return block;
                }),
            });
          }),
        ),
      stat: (filePath) =>
        Effect.suspend(() => {
          stated.push(path.basename(filePath, ".jsonl"));
          return fileSystem.stat(filePath);
        }),
    }),
    Effect.provide(
      Layer.mergeAll(
        layerScanner,
        layerImporter,
        layerSettings,
        layerProjectService,
        Layer.succeed(ManagedProjectFolders.ManagedProjectFolders, {
          scratchRoot: Effect.succeedNone,
          settledScratchRoot: Effect.succeedNone,
          relocateScratchProject: Effect.void,
          namedProjectsRoot: scratchRoot,
          ensureScratchProject: Effect.succeed({ projectId: scratchProjectId }),
          isScratchProject: () => Effect.succeed(false),
          folderForThread: () => Effect.succeedNone,
          createNamedProject: () => Effect.die("unused"),
        }),
      ).pipe(Layer.provideMerge(layerOrchestrator)),
    ),
  );
  const sync = yield* startSync;
  const transcriptPath = (id: string, folder = "-workspace") =>
    path.join(homePath, "projects", folder, `${id}.jsonl`);
  yield* fileSystem.makeDirectory(path.dirname(transcriptPath(sessionId)), { recursive: true });
  const [home] = yield* AgentSessionScanner.AgentSessionScanner.pipe(
    Effect.flatMap((scanner) => scanner.claudeHomes),
    Effect.provide(layerScanner),
  );
  if (home === undefined) return yield* Effect.die("No Claude folder");
  const linkedHome = {
    ...home,
    homePath: linkedHomePath,
    providerInstanceId: linkedInstanceId,
  };
  const append = Effect.fnUntraced(function* (text: string, from = home, id = sessionId) {
    yield* fileSystem.writeFileString(transcriptPath(id), text, { flag: "a" });
    yield* syncFile(from, transcriptPath(id));
  });
  // Changes without a sync
  const write = Effect.fnUntraced(function* (
    text: string,
    id = sessionId,
    atSeconds = 0,
    folder?: string,
  ) {
    const filePath = transcriptPath(id, folder);
    yield* fileSystem.makeDirectory(path.dirname(filePath), { recursive: true });
    yield* fileSystem.writeFileString(filePath, text, { flag: "a" });
    const seconds = now.epochMilliseconds / 1000 + atSeconds;
    yield* fileSystem.utimes(filePath, seconds, seconds);
  });
  const threadManagement = ThreadManagementService.ThreadManagementService.pipe(
    Effect.provide(
      Layer.fresh(ThreadManagementService.layerWithLegacyImporter).pipe(
        Layer.provide(
          Layer.mergeAll(
            layerOrchestrator,
            CommandReceiptStore.layer.pipe(Layer.provide(databaseLayer)),
            layerSettings,
            Layer.succeed(ClaudeSessionSync.ClaudeSessionSync, sync),
          ),
        ),
      ),
    ),
  );
  const rewrite = Effect.fnUntraced(function* (text: string) {
    yield* fileSystem.writeFileString(transcriptPath(sessionId), text);
    yield* syncFile(home, transcriptPath(sessionId));
  });
  const syncFile = Effect.fnUntraced(function* (from: typeof home, filePath: string) {
    yield* fileSystem.utimes(filePath, now.epochMilliseconds / 1000, now.epochMilliseconds / 1000);
    yield* sync.syncTranscript({
      ...from,
      filePath: path.join(from.homePath, path.relative(homePath, filePath)),
    });
  });
  const line = (
    uuid: string,
    type: "user" | "assistant",
    text: string,
    fields: Record<string, unknown> = {},
  ) =>
    `${JSON.stringify({
      type,
      uuid,
      timestamp,
      sessionId,
      cwd: workspaceRoot,
      entrypoint: "cli",
      ...(type === "user" ? { promptSource: "typed" } : {}),
      message: { role: type, content: text },
      ...fields,
    })}\n`;
  const importCapped = Effect.fnUntraced(function* (
    messages: ReadonlyArray<AgentSessionScanner.AgentSessionThreadMessage>,
    omittedMessageCount: number,
  ) {
    yield* AgentSessionImporter.AgentSessionImporter.pipe(
      Effect.flatMap((importer) =>
        importer.importRecentAgentThreads(
          { projectId },
          {
            settled: true,
            session: {
              _tag: "Importable",
              worktree: null,
              thread: {
                source: "claudeAgent",
                providerInstanceId,
                providerSessionId: sessionId,
                title: "Message 0",
                model: null,
                contextTokens: null,
                createdAt: timestamp,
                updatedAt: timestamp,
                messages,
                omittedMessageCount,
              },
              source: {
                provider: "claudeAgent",
                providerInstanceId,
                providerSessionId: sessionId,
                filePath: transcriptPath(sessionId),
                size: 1,
                mtimeMs: 1,
                device: 1,
                inode: 1,
                birthtimeMs: null,
              },
            },
          },
        ),
      ),
      Effect.provide(layerImporter.pipe(Layer.provideMerge(layerOrchestrator))),
    );
  });
  const claudeHomes = AgentSessionScanner.AgentSessionScanner.pipe(
    Effect.flatMap((scanner) => scanner.claudeHomes),
    Effect.provide(layerScanner),
  );
  return {
    append,
    beforeOpen,
    bytes,
    claudeHomes,
    home,
    importCapped,
    line,
    linkedHome,
    opened,
    rewrite,
    startSync,
    stated,
    sync,
    threadManagement,
    transcriptPath,
    write,
  };
});

const threadTexts = Effect.gen(function* () {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const { projection } = yield* projections.getThreadSnapshotWindow(threadId, { rowLimit: 50 });
  return projection.turnItems.flatMap((item) => ("text" in item ? [item.text] : []));
});

const ranInT3 = (
  thread: OrchestrationV2AppThread,
  ordinal: number,
  startedAt: string,
  text: string,
  fields: Partial<OrchestrationV2Run> = {},
): ReadonlyArray<OrchestrationV2DomainEvent> => {
  const at = DateTime.makeUnsafe(startedAt);
  const runId = RunId.make(`run-${ordinal}`);
  return [
    {
      id: EventId.make(`run-${ordinal}`),
      type: "run.updated",
      threadId: thread.id,
      occurredAt: at,
      payload: {
        id: runId,
        threadId: thread.id,
        ordinal,
        providerInstanceId,
        modelSelection: thread.modelSelection,
        providerThreadId: null,
        userMessageId: MessageId.make(`prompt-${ordinal}`),
        rootNodeId: null,
        activeAttemptId: null,
        status: "completed",
        requestedAt: at,
        startedAt: at,
        completedAt: at,
        checkpointId: null,
        contextHandoffId: null,
        ...fields,
      },
    },
    {
      id: EventId.make(`item-${ordinal}`),
      type: "turn-item.updated",
      threadId: thread.id,
      occurredAt: at,
      payload: {
        id: TurnItemId.make(`item-${ordinal}`),
        threadId: thread.id,
        runId,
        nodeId: null,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 1,
        status: "completed",
        title: null,
        startedAt: at,
        completedAt: at,
        updatedAt: at,
        type: "assistant_message",
        messageId: MessageId.make(`message-${ordinal}`),
        text,
        streaming: false,
      },
    },
  ];
};

it.effect("adds each message of a terminal chat once as its transcript grows", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const { append, line } = yield* makeSync();
    const second = line("u2", "user", "And the docs");
    yield* append(
      line("u1", "user", "Fix it") + line("a1", "assistant", "Fixed") + second.slice(0, 40),
    );
    expect(yield* threadTexts).toEqual(["Fix it", "Fixed"]);
    expect((yield* projections.getThread(threadId)).settledOverride).toBeNull();

    yield* append(second.slice(40));
    yield* append(
      line("t1", "user", "Sent from T3", { entrypoint: "t3-code", promptSource: "sdk" }) +
        line("a2", "assistant", "Done"),
    );
    yield* append("");
    expect(yield* threadTexts).toEqual(["Fix it", "Fixed", "And the docs", "Done"]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("brings in a chat once when two Claude accounts share one folder", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const { append, claudeHomes, home, line, linkedHome } = yield* makeSync();
    expect(yield* claudeHomes).toEqual([home]);
    expect(home.accounts.map((account) => account.providerInstanceId)).toEqual([
      providerInstanceId,
      linkedInstanceId,
    ]);

    yield* append(line("u1", "user", "Fix it"));
    yield* append(line("a1", "assistant", "Fixed"), linkedHome);
    yield* append("", home);
    expect(yield* threadTexts).toEqual(["Fix it", "Fixed"]);
    const linkedThreadId = ThreadId.make(`import:${linkedInstanceId}:${sessionId}`);
    expect(yield* Effect.option(projections.getThread(linkedThreadId))).toEqual(Option.none());
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("leaves out sessions nobody typed in", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const { append, line } = yield* makeSync();
    yield* append(
      line("u1", "user", "Run the hook", { entrypoint: "sdk-cli", promptSource: "sdk" }) +
        line("a1", "assistant", "Ran", { entrypoint: "sdk-cli" }),
    );
    expect(yield* Effect.option(projections.getThread(threadId))).toEqual(Option.none());
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("puts terminal messages after a turn run in T3 and reopens a settled thread", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const sink = yield* EventSink.EventSinkV2;
    const { append, line } = yield* makeSync();
    yield* append(line("u1", "user", "Fix it") + line("a1", "assistant", "Fixed"));
    const thread = yield* projections.getThread(threadId);
    yield* sink.write({
      events: [
        ...ranInT3(thread, 1, timestamp, "Answered in T3"),
        {
          id: EventId.make("settled"),
          type: "thread.settled",
          threadId,
          occurredAt: now,
          payload: { ...thread, settledOverride: "settled", settledAt: now },
        },
      ],
    });

    yield* append(line("u2", "user", "Back in the terminal"));

    expect(yield* threadTexts).toEqual([
      "Fix it",
      "Fixed",
      "Answered in T3",
      "Back in the terminal",
    ]);
    expect((yield* projections.getThread(threadId)).settledOverride).toBeNull();
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("puts a terminal message found late between the T3 turns around it", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const sink = yield* EventSink.EventSinkV2;
    const { append, line } = yield* makeSync();
    yield* append(line("u1", "user", "Fix it"));
    const thread = yield* projections.getThread(threadId);
    const at = (seconds: number) => DateTime.formatIso(DateTime.add(now, { seconds }));
    yield* sink.write({
      events: [
        ...ranInT3(thread, 1, at(20), "First in T3"),
        ...ranInT3(thread, 2, at(40), "Second in T3", {
          requestedAt: DateTime.makeUnsafe(at(25)),
        }),
      ],
    });
    yield* append(
      line("u2", "user", "Before both", { timestamp: at(10) }) +
        line("u3", "user", "Between them", { timestamp: at(30) }) +
        line("u4", "user", "After both", { timestamp: at(50) }),
    );
    expect(yield* threadTexts).toEqual([
      "Fix it",
      "Before both",
      "First in T3",
      "Between them",
      "Second in T3",
      "After both",
    ]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("puts a terminal message after a T3 message whose turn never started", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const sink = yield* EventSink.EventSinkV2;
    const { append, line } = yield* makeSync();
    yield* append(line("u1", "user", "Fix it"));
    const thread = yield* projections.getThread(threadId);
    const at = (seconds: number) => DateTime.formatIso(DateTime.add(now, { seconds }));
    yield* sink.write({
      events: [
        ...ranInT3(thread, 1, at(10), "Failed in T3", { status: "failed", startedAt: null }),
        ...ranInT3(thread, 2, at(20), "Queued in T3", { status: "queued", startedAt: null }),
      ],
    });
    yield* append(line("u2", "user", "Typed after", { timestamp: at(30) }));
    expect(yield* threadTexts).toEqual(["Fix it", "Failed in T3", "Typed after", "Queued in T3"]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("does not bring back a synced thread the user deleted", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const sink = yield* EventSink.EventSinkV2;
    const { append, line } = yield* makeSync();
    yield* append(line("u1", "user", "Fix it") + line("a1", "assistant", "Fixed"));
    const thread = yield* projections.getThread(threadId);
    yield* sink.write({
      events: [
        {
          id: EventId.make("deleted"),
          type: "thread.deleted",
          threadId,
          occurredAt: now,
          payload: { ...thread, deletedAt: now },
        },
      ],
    });
    yield* append(line("u2", "user", "Still here"));
    expect((yield* projections.getThread(threadId)).deletedAt).not.toBeNull();
    expect(
      (yield* projections.getThreadRecords(threadId, ["messages"])).messages.map(
        ({ text }) => text,
      ),
    ).not.toContain("Still here");
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("reads a rewritten transcript again without repeating or dropping messages", () =>
  Effect.gen(function* () {
    const { append, line, rewrite } = yield* makeSync();
    const before = line("u1", "user", "Fix it") + line("a1", "assistant", "Fixed");
    yield* append(before);
    yield* rewrite(line("u1", "user", "Fix it") + line("u2", "user", "Shorter"));
    expect(yield* threadTexts).toEqual(["Fix it", "Fixed", "Shorter"]);
    yield* rewrite(before + line("u2", "user", "Shorter") + line("a2", "assistant", "Longer"));
    expect(yield* threadTexts).toEqual(["Fix it", "Fixed", "Shorter", "Longer"]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("keeps every message of a long chat from an older Claude Code", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const { append, line } = yield* makeSync();
    yield* append(
      Array.from({ length: 450 }, (_, index) =>
        line(`m${index}`, index % 2 === 0 ? "user" : "assistant", `Message ${index}`, {
          entrypoint: undefined,
          promptSource: undefined,
        }),
      ).join(""),
    );
    const { messages } = yield* projections.getThreadRecords(threadId, ["messages"]);
    expect(messages.map(({ text }) => text)).toEqual(
      Array.from({ length: 450 }, (_, index) => `Message ${index}`),
    );
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("fills in the older messages that a capped import left out", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const { append, importCapped, line } = yield* makeSync();
    const history = Array.from({ length: 450 }, (_, index) => ({
      role: index % 2 === 0 ? ("user" as const) : ("assistant" as const),
      text: `Message ${index}`,
      createdAt: DateTime.formatIso(DateTime.add(now, { seconds: index - 450 })),
    }));
    yield* importCapped([...history.slice(0, 1), ...history.slice(-199)], 250);
    const transcript = history.map(({ role, text, createdAt }, index) =>
      line(`m${index}`, role, text, { timestamp: createdAt }),
    );
    const capped = yield* projections.getThreadRecords(threadId, ["messages"]);
    expect(capped.messages).toHaveLength(200);
    yield* append(transcript.join("") + line("last", "user", "One more"));
    yield* append(line("reply", "assistant", "Sure"));
    const { messages, turnItems } = yield* projections.getThreadRecords(threadId, [
      "messages",
      "turnItems",
    ]);
    const expected = [
      ...Array.from({ length: 450 }, (_, index) => `Message ${index}`),
      "One more",
      "Sure",
    ];
    expect(messages.map(({ text }) => text)).toEqual(expected);
    expect(turnItems.flatMap((item) => ("text" in item ? [item.text] : []))).toEqual(expected);
    expect(
      turnItems.flatMap((item) => (item.type === "system_notice" ? [item.message] : [])),
    ).toEqual(["This thread holds the full history of its session."]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("finishes an import that stopped before it was recorded", () =>
  Effect.gen(function* () {
    const { append, line } = yield* makeSync();
    const sql = yield* SqlClient.SqlClient;
    yield* append(line("u1", "user", "Fix it") + line("a1", "assistant", "Fixed"));
    yield* sql`DELETE FROM provider_session_runtime`;
    yield* append(line("u2", "user", "And the docs"));
    yield* append(line("a2", "assistant", "Done"));
    expect(yield* threadTexts).toEqual(["Fix it", "Fixed", "And the docs", "Done"]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("follows a title changed in the terminal, but not over a rename in T3", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const sink = yield* EventSink.EventSinkV2;
    const { append, line } = yield* makeSync();
    const title = (customTitle: string) =>
      `${JSON.stringify({ type: "custom-title", customTitle, sessionId })}\n`;
    yield* append(line("u1", "user", "Fix it") + title("First"));
    yield* append(title("Second"));
    const thread = yield* projections.getThread(threadId);
    expect(thread.title).toBe("Second");
    yield* sink.write({
      events: [
        {
          id: EventId.make("renamed"),
          type: "thread.metadata-updated",
          threadId,
          occurredAt: now,
          payload: { ...thread, title: "Mine" },
        },
      ],
    });
    yield* append(title("Third"));
    expect((yield* projections.getThread(threadId)).title).toBe("Mine");
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("puts a session whose folder is gone under No project", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const { append, line } = yield* makeSync();
    yield* append(line("u1", "user", "Fix it", { cwd: "/nonexistent/folder" }));
    expect((yield* projections.getThread(threadId)).projectId).toBe(scratchProjectId);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

const ownedByLinkedAccount = Effect.fnUntraced(function* (
  { home, line }: Pick<Effect.Success<ReturnType<typeof makeSync>>, "home" | "line">,
  linkedShowsChats: boolean,
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const logins = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3code-claude-logins-" });
  const accounts = yield* Effect.forEach(home.accounts, (account) =>
    Effect.gen(function* () {
      const configPath = `${logins}/${account.providerInstanceId}.json`;
      const oauthAccount = { accountUuid: "me", organizationUuid: account.providerInstanceId };
      yield* fileSystem.writeFileString(configPath, JSON.stringify({ oauthAccount }));
      const showChats = account.providerInstanceId === linkedInstanceId ? linkedShowsChats : true;
      return { ...account, configPath, showChats };
    }),
  );
  const owner = { type: "session-owner", accountUuid: "me", organizationUuid: linkedInstanceId };
  return {
    text: `${JSON.stringify(owner)}\n${line("u1", "user", "Fix it")}`,
    from: { ...home, accounts },
  };
});
const linkedThreadId = ThreadId.make(`import:${linkedInstanceId}:${sessionId}`);

it.effect("gives a terminal chat to the account it ran on", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const { append, ...rest } = yield* makeSync();
    const { text, from } = yield* ownedByLinkedAccount(rest, true);
    yield* append(text, from);
    const { modelSelection } = yield* projections.getThread(linkedThreadId);
    expect(modelSelection.instanceId).toBe(linkedInstanceId);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("leaves out the chats of an account that is hidden", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const { append, ...rest } = yield* makeSync();
    const { text, from } = yield* ownedByLinkedAccount(rest, false);
    yield* append(text, from);
    expect(yield* Effect.option(projections.getThread(linkedThreadId))).toEqual(Option.none());
    expect(yield* Effect.option(projections.getThread(threadId))).toEqual(Option.none());
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("stops adding to a chat once its account is hidden", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const { append, ...rest } = yield* makeSync();
    const { text, from } = yield* ownedByLinkedAccount(rest, true);
    yield* append(text, from);
    const before = yield* projections.getThreadRecords(linkedThreadId, ["messages"]);
    const hidden = {
      ...from,
      accounts: from.accounts.map((account) => ({ ...account, showChats: false })),
    };
    yield* append(rest.line("u9", "user", "While hidden"), hidden);
    const after = yield* projections.getThreadRecords(linkedThreadId, ["messages"]);
    expect(after.messages).toEqual(before.messages);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("adds a record once when the transcript repeats it", () =>
  Effect.gen(function* () {
    const { append, line } = yield* makeSync();
    yield* append(line("u1", "user", "Fix it") + line("a1", "assistant", "Fixed"));
    yield* append(line("u2", "user", "Again").repeat(2));
    yield* append(line("a2", "assistant", "Done"));
    expect(yield* threadTexts).toEqual(["Fix it", "Fixed", "Again", "Done"]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

const startedId = ThreadId.make("started-in-t3");
const startedSession = "8a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d";
const otherSession = "9a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d";
const later = "2026-09-01T10:00:30.000Z";
const own = { entrypoint: "t3-code", promptSource: "sdk", turnOrigin: "sdk", timestamp: later };
const answered = { entrypoint: "t3-code", timestamp: later };
const typedFromT3 = {
  ...answered,
  promptSource: "typed",
  origin: { kind: "human" },
  turnOrigin: "human",
};

const startInT3 = Effect.gen(function* () {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const sink = yield* EventSink.EventSinkV2;
  const { append, line, ...rest } = yield* makeSync();
  yield* append(line("u0", "user", "Seed"));
  const seed = yield* projections.getThread(threadId);
  const { providerThreads } = yield* projections.getThreadRecords(threadId, ["providerThreads"]);
  const startChat = (
    id: ThreadId,
    nativeId: string,
    providerSessionId: ProviderSessionId | null = null,
  ) => {
    const providerThread = {
      ...providerThreads[0]!,
      id: ProviderThreadId.make(`provider-${id}-${nativeId}`),
      providerSessionId,
      appThreadId: id,
      nativeThreadRef: { ...providerThreads[0]!.nativeThreadRef!, nativeId },
    };
    return sink.write({
      events: [
        {
          id: EventId.make(`started-${providerThread.id}`),
          type: "thread.created",
          threadId: id,
          occurredAt: now,
          payload: {
            ...seed,
            id,
            title: "Started here",
            historyOrigin: "native",
            activeProviderThreadId: providerThread.id,
            lineage: { ...seed.lineage, rootThreadId: id },
          },
        },
        AgentSessionImporter.providerThreadEvent(id, providerThread),
      ],
    });
  };
  yield* startChat(startedId, startedSession);
  const store = (id: string, role: "user" | "assistant", text: string) =>
    sink.write({
      events: [
        {
          id: EventId.make(`stored-${id}`),
          type: "message.updated",
          threadId: startedId,
          occurredAt: now,
          payload: {
            createdBy: role === "user" ? "user" : "agent",
            creationSource: "server",
            id: MessageId.make(`message:provider:claudeAgent:native-item:${id}%3Atext%3A0`),
            threadId: startedId,
            runId: null,
            nodeId: null,
            role,
            text,
            attachments: [],
            streaming: false,
            createdAt: now,
            updatedAt: now,
          },
        },
      ],
    });
  const texts = projections
    .getThreadRecords(startedId, ["messages"])
    .pipe(Effect.map(({ messages }) => messages.map(({ text }) => text)));
  const appendHere = (text: string) => append(text, undefined, startedSession);
  const { startSync, write } = rest;
  const restartWith = Effect.fnUntraced(function* (text: string) {
    yield* write(text, startedSession);
    yield* (yield* startSync).syncChanged;
  });
  return { ...rest, append: appendHere, line, restartWith, startChat, store, texts };
});

it.effect("adds terminal messages once to a chat that was started in T3", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const { append, line, texts } = yield* startInT3;
    const typed = { timestamp: later };
    yield* append(line("s1", "user", "Asked in T3", own));
    yield* append(
      line("s2", "user", "Asked in the terminal", typed) +
        line("s3", "assistant", "Answered there", typed),
    );
    yield* append(line("s4", "assistant", "Answered in T3", answered));
    yield* append("");
    expect(yield* texts).toEqual(["Asked in the terminal", "Answered there"]);
    expect((yield* projections.getThread(startedId)).title).toBe("Started here");
    const importedId = ThreadId.make(`import:claudeAgent:${startedSession}`);
    expect(yield* Effect.option(projections.getThread(importedId))).toEqual(Option.none());
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("adds messages from a terminal that T3 opened, and none of T3's own", () =>
  Effect.gen(function* () {
    const { append, line, store, texts } = yield* startInT3;
    yield* append(
      line("s1", "user", "Asked in T3", own) + line("s2", "assistant", "Answered in T3", answered),
    );
    expect(yield* texts).toEqual([]);
    yield* append(line("s3", "user", "Asked in the terminal", typedFromT3));
    yield* append(line("s4", "assistant", "Answered there", answered));
    yield* append("");
    expect(yield* texts).toEqual(["Asked in the terminal", "Answered there"]);

    yield* store("msg_5", "assistant", "Woken in T3");
    yield* store("s6", "user", "/compact");
    yield* append(
      line("s5", "assistant", "Woken in T3", {
        ...answered,
        message: { id: "msg_5", role: "assistant", content: "Woken in T3" },
      }) +
        line("s6", "user", "<command-name>/compact</command-name>", {
          ...answered,
          promptSource: undefined,
        }) +
        line("s7", "user", "Asked in T3 again", own) +
        line("s8", "assistant", "Answered in T3 again", answered),
    );
    yield* append("");
    expect((yield* texts).toSorted()).toEqual([
      "/compact",
      "Answered there",
      "Asked in the terminal",
      "Woken in T3",
    ]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("follows a terminal turn while T3 writes to the same transcript", () =>
  Effect.gen(function* () {
    const { append, line, texts } = yield* startInT3;
    const queued = (uuid: string, prompt: string, parentUuid: string, origin?: object) =>
      `${JSON.stringify({
        parentUuid,
        type: "attachment",
        uuid,
        ...answered,
        attachment: { type: "queued_command", commandMode: "prompt", prompt, origin },
      })}\n`;
    const longOutput = `${JSON.stringify({
      parentUuid: "s2",
      type: "user",
      message: { role: "user", content: [{ type: "tool_result", content: "x".repeat(4096) }] },
      uuid: "00000000-0000-4000-8000-000000000003",
      ...answered,
    })}\n`;
    yield* append(line("s1", "user", "Asked in T3", own));
    yield* append(line("s2", "user", "Asked in the terminal", typedFromT3) + longOutput);
    yield* append(queued("s4", "Steered in T3", "s1"));
    yield* append(
      line("s5", "assistant", "Answered there", {
        ...answered,
        parentUuid: "00000000-0000-4000-8000-000000000003",
      }) +
        queued("s6", "Queued in the terminal", "s5", { kind: "human" }) +
        line("s7", "assistant", "Answered in T3", { ...answered, parentUuid: "s4" }),
    );
    expect(yield* texts).toEqual([
      "Asked in the terminal",
      "Answered there",
      "Queued in the terminal",
    ]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("keeps a terminal's reply that comes megabytes after its message", () =>
  Effect.gen(function* () {
    const { line, restartWith, texts } = yield* startInT3;
    yield* restartWith(
      line("s1", "user", "Asked in T3", own) +
        line("s2", "user", "Asked in the terminal", { ...typedFromT3, parentUuid: "s1" }) +
        line("s3", "assistant", "Working in T3", { ...answered, parentUuid: "s1" }),
    );
    const output = { role: "user", content: "x".repeat(1_500_000) };
    yield* restartWith(
      ["s4", "s5", "s6", "s7"]
        .map((id) => line(id, "user", "", { ...own, parentUuid: "s3", message: output }))
        .join(""),
    );
    yield* restartWith(
      line("s8", "assistant", "Answered there", { ...answered, parentUuid: "s2" }),
    );
    expect(yield* texts).toEqual(["Asked in the terminal", "Answered there"]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("reads a transcript once to look for a parent that is gone", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const { append, bytes, line, startSync, texts, transcriptPath, write } = yield* startInT3;
    const output = (id: string, records: number) =>
      Array.from({ length: records }, (_, index) =>
        line(`${id}-${index}`, "assistant", "x".repeat(3900), {
          ...answered,
          parentUuid: index === 0 ? id : `${id}-${index - 1}`,
        }),
      ).join("");
    yield* append(
      line("s1", "user", "Asked in the terminal", typedFromT3) +
        line("s2", "user", "Asked in T3", { ...own, parentUuid: "s1" }) +
        output("s2", 1500),
    );
    const sync = yield* startSync;
    const readFor = Effect.fnUntraced(function* (text: string) {
      bytes.read = 0;
      yield* write(text, startedSession);
      yield* sync.syncThread(startedId, false);
      return bytes.read;
    });
    const child = line("s2-1500", "assistant", "Done", { ...answered, parentUuid: "s2-1499" });
    expect(yield* readFor(child)).toBeLessThan(1_100_000);
    const lost = line("s3", "assistant", "Lost its parent", { ...answered, parentUuid: "gone" });
    const first = yield* readFor(lost + output("s3", 500));
    const { size } = yield* fileSystem.stat(transcriptPath(startedSession));
    expect(first).toBeLessThan(Number(size) * 1.05);

    const following = [
      line("s4", "assistant", "Its child", { ...answered, parentUuid: "s3" }),
      line("s5", "assistant", "Lost another", { ...answered, parentUuid: "gone-too" }),
      line("s6", "assistant", "Answered there", { ...answered, parentUuid: "s1" }),
    ];
    for (const text of following) expect(yield* readFor(text)).toBeLessThan(10_000);
    expect(yield* texts).toEqual(["Asked in the terminal", "Answered there"]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("forgets the turns of other chats once it keeps too many", () =>
  Effect.gen(function* () {
    const { bytes, line, startChat, sync, write } = yield* startInT3;
    const longId = ThreadId.make("long-in-t3");
    yield* startChat(longId, otherSession);
    const readFor = Effect.fnUntraced(function* (id: ThreadId, session: string, text: string) {
      bytes.read = 0;
      yield* write(text, session);
      yield* sync.finish(id);
      return bytes.read;
    });
    const child = (id: string, parentUuid: string, pad = 0) =>
      line(id, "assistant", "Done", { ...answered, parentUuid, pad: "x".repeat(pad) });
    const first = line("s1", "user", "Asked in T3", own) + child("s2", "s1", 50_000);
    yield* readFor(startedId, startedSession, first);
    expect(yield* readFor(startedId, startedSession, child("s3", "s2"))).toBeLessThan(10_000);

    const records = Array.from(
      { length: 100_001 },
      (_, index) => `{"type":"user","uuid":"l${index}"}\n`,
    );
    yield* readFor(longId, otherSession, records.join(""));
    expect(yield* readFor(longId, otherSession, child("m1", "l100000"))).toBeLessThan(10_000);
    expect(yield* readFor(startedId, startedSession, child("s4", "s3"))).toBeGreaterThan(50_000);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("fills in the terminal messages that an older sync left out", () =>
  Effect.gen(function* () {
    const { append, line, texts } = yield* startInT3;
    const sql = yield* SqlClient.SqlClient;
    yield* append(
      line("s1", "user", "Asked in T3", own) +
        line("s2", "user", "Asked in the terminal", typedFromT3) +
        line("s3", "assistant", "Answered there", answered),
    );
    yield* sql`DELETE FROM orchestration_v2_projection_messages WHERE thread_id = ${startedId}`;
    yield* sql`DELETE FROM orchestration_events WHERE event_id LIKE ${`%:${startedId}:s%`}`;
    yield* append("");
    expect(yield* texts).toEqual([]);
    yield* sql`
      UPDATE provider_session_runtime
      SET runtime_payload_json = json_remove(runtime_payload_json, '$.importedTranscripts[0].inTerminal')
      WHERE thread_id = ${startedId}
    `;
    yield* append("");
    yield* append("");
    expect(yield* texts).toEqual(["Asked in the terminal", "Answered there"]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

const command = (name: string) => `<command-name>/${name}</command-name>`;
const fromCommand = { ...answered, promptSource: undefined };

it.effect("tells T3's turn from a terminal's when T3 restarts after every record", () =>
  Effect.gen(function* () {
    const { line, restartWith, texts } = yield* startInT3;
    const system = (fields: Record<string, unknown>) =>
      `${JSON.stringify({ type: "system", ...answered, ...fields })}\n`;
    for (const text of [
      line("s1", "user", "Asked in T3", own),
      line("s2", "user", "Asked in the terminal", { ...typedFromT3, parentUuid: "s1" }),
      line("s3", "user", "Asked in T3 again", { ...own, parentUuid: "s1" }),
      line("s4", "assistant", "Answered there", { ...answered, parentUuid: "s2" }),
      line("s5", "assistant", "Answered in T3", { ...answered, parentUuid: "s3" }),
      system({ uuid: "s6", parentUuid: null, logicalParentUuid: "s4", compactMetadata: {} }),
      line("s7", "assistant", "After compaction", { ...answered, parentUuid: "s6" }),
    ]) {
      yield* restartWith(text);
    }
    expect(yield* texts).toEqual(["Asked in the terminal", "Answered there", "After compaction"]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("follows turns across read blocks when T3 restarts after every record", () =>
  Effect.gen(function* () {
    const { line, restartWith, texts } = yield* startInT3;
    const record = (
      id: string,
      kind: "typed" | "own" | "reply",
      kilobytes: number,
      parentUuid?: string,
    ) =>
      line(id, kind === "reply" ? "assistant" : "user", id, {
        ...{ typed: typedFromT3, own, reply: answered }[kind],
        ...(parentUuid === undefined ? {} : { parentUuid }),
        pad: "x".repeat(kilobytes * 1024),
      });
    const output = `${JSON.stringify({
      parentUuid: "typed 1",
      type: "user",
      message: {
        role: "user",
        content: [{ type: "tool_result", content: "x".repeat(1_500_000) }],
      },
      uuid: "00000000-0000-4000-8000-000000000001",
      ...answered,
    })}\n`;
    for (const text of [
      record("typed 1", "typed", 1),
      output,
      record("reply to a lost record", "reply", 1, "gone"),
      record("typed 2", "typed", 600, "typed 1"),
      record("own 1", "own", 600, "typed 1"),
      record("reply to typed 2", "reply", 1, "typed 2"),
      record("typed 3", "typed", 600, "typed 1"),
      record("reply without a parent", "reply", 300),
      record("own 2", "own", 600, "own 1"),
      record("reply to a reply", "reply", 1, "reply without a parent"),
      record("own 3", "own", 600, "own 2"),
      record("typed 4", "typed", 600, "typed 3"),
      record("T3 reply", "reply", 1, "own 3"),
      record("T3 reply to a lost record", "reply", 1, "gone too"),
      record("reply to typed 4", "reply", 1, "typed 4"),
    ]) {
      yield* restartWith(text);
    }
    expect(yield* texts).toEqual([
      "typed 1",
      "reply to a lost record",
      "typed 2",
      "reply to typed 2",
      "typed 3",
      "reply without a parent",
      "reply to a reply",
      "typed 4",
      "reply to typed 4",
    ]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("keeps the turns of two copies apart", () =>
  Effect.gen(function* () {
    const { line, startSync, texts, write } = yield* startInT3;
    const lost = (id: string, text: string) =>
      line(id, "assistant", text, { ...answered, parentUuid: "gone" });
    const first = line("s1", "user", "Typed first", typedFromT3);
    yield* write(first, startedSession);
    yield* (yield* startSync).syncChanged;

    const sync = yield* startSync;
    const second = line("s2", "user", "Typed second", typedFromT3);
    yield* write(second, startedSession, 10);
    yield* sync.finish(startedId);
    const inT3 = line("s3", "user", "Asked in T3", own);
    yield* write(first + second + inT3, startedSession, 20, "-moved");
    yield* sync.finish(startedId);
    yield* write(lost("s4", "Answered there"), startedSession, 30);
    yield* sync.finish(startedId);
    yield* write(lost("s5", "Answered in T3"), startedSession, 40, "-moved");
    yield* sync.finish(startedId);
    expect(yield* texts).toEqual(["Typed first", "Typed second", "Answered there"]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("keeps a text that was sent twice in a terminal and once in T3", () =>
  Effect.gen(function* () {
    const { append, line, store, texts } = yield* startInT3;
    yield* store("s1", "user", "Go on");
    yield* append(
      line("s1", "user", "Go on", own) +
        line("s2", "assistant", "Done", answered) +
        line("s3", "user", "Go on", typedFromT3) +
        line("s4", "assistant", "Done", answered),
    );
    const again = { timestamp: "2026-09-01T10:00:31.000Z" };
    yield* append(
      line("s5", "user", "Go on", { ...typedFromT3, ...again }) +
        line("s6", "assistant", "Done", { ...answered, ...again }),
    );
    yield* append("");
    expect((yield* texts).toSorted()).toEqual(["Done", "Done", "Go on", "Go on", "Go on"]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("adds both terminals' messages once when two have the same chat open", () =>
  Effect.gen(function* () {
    const { line, restartWith, texts } = yield* startInT3;
    const plain = { timestamp: later };
    for (const text of [
      line("s1", "user", "Asked in T3", own),
      line("s2", "user", "First terminal", { ...typedFromT3, parentUuid: "s1" }),
      line("s3", "user", "Second terminal", { ...plain, parentUuid: "s1" }),
      line("s4", "assistant", "To the first", { ...answered, parentUuid: "s2" }),
      line("s5", "assistant", "To the second", { ...plain, parentUuid: "s3" }),
      line("s6", "assistant", "To T3", { ...answered, parentUuid: "s1" }),
    ]) {
      yield* restartWith(text);
    }
    expect(yield* texts).toEqual([
      "First terminal",
      "Second terminal",
      "To the first",
      "To the second",
    ]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("adds only what is new when compaction rewrote the transcript", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const { append, line, store, texts, transcriptPath } = yield* startInT3;
    yield* store("s1", "user", "Asked in T3");
    yield* store("s2", "assistant", "Answered in T3");
    yield* append(
      line("s1", "user", "Asked in T3", own) +
        line("s2", "assistant", "Answered in T3", answered) +
        line("s3", "user", "Asked in the terminal", typedFromT3) +
        line("s4", "assistant", "Answered there", answered),
    );
    yield* fileSystem.writeFileString(transcriptPath(startedSession), "");
    yield* append(
      line("s5", "user", "A summary", { ...typedFromT3, isCompactSummary: true }) +
        line("s4", "assistant", "Answered there", { ...answered, parentUuid: "s5" }) +
        line("s6", "user", "Asked after it", typedFromT3) +
        line("s7", "user", "Asked in T3 after it", own),
    );
    yield* append("");
    expect((yield* texts).toSorted()).toEqual([
      "Answered in T3",
      "Answered there",
      "Asked after it",
      "Asked in T3",
      "Asked in the terminal",
    ]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

// Commands name no sender
it.effect.fails("keeps a command typed first in a terminal that T3 opened", () =>
  Effect.gen(function* () {
    const { append, line, texts } = yield* startInT3;
    yield* append(line("s1", "user", "Asked in T3", own));
    yield* append(line("s2", "user", command("compact"), fromCommand));
    expect(yield* texts).toEqual(["/compact"]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

// Commands name no sender
it.effect.fails("keeps a command typed in a terminal after T3 sent the same one", () =>
  Effect.gen(function* () {
    const { append, line, store, texts } = yield* startInT3;
    yield* store("s1", "user", "/compact");
    yield* append(
      line("s1", "user", command("compact"), fromCommand) +
        line("s2", "user", "Asked in the terminal", typedFromT3),
    );
    yield* append(line("s3", "user", command("compact"), fromCommand));
    expect((yield* texts).toSorted()).toEqual(["/compact", "/compact", "Asked in the terminal"]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

const holdReads = Effect.fnUntraced(function* <A, E, R>(
  beforeOpen: { wait: Effect.Effect<void> },
  effect: Effect.Effect<A, E, R>,
) {
  const reading = yield* Deferred.make<void>();
  const release = yield* Deferred.make<void>();
  beforeOpen.wait = Deferred.succeed(reading, undefined).pipe(
    Effect.andThen(Deferred.await(release)),
  );
  const result = yield* effect;
  yield* Deferred.await(reading);
  beforeOpen.wait = Effect.void;
  return { release: Deferred.succeed(release, undefined), result };
});

it.effect("adds each message once when a start and an open read the same change", () =>
  Effect.gen(function* () {
    const { append, beforeOpen, line, sync, write } = yield* makeSync();
    yield* append(line("u1", "user", "Fix it"));
    yield* write(line("a1", "assistant", "Fixed"));
    const release = yield* Deferred.make<void>();
    const reading = yield* Queue.unbounded<void>();
    beforeOpen.wait = Queue.offer(reading, undefined).pipe(Effect.andThen(Deferred.await(release)));
    const starting = yield* Effect.forkChild(sync.syncChanged);
    yield* sync.start(threadId);
    yield* Queue.takeN(reading, 2);
    yield* Deferred.succeed(release, undefined);
    yield* Fiber.join(starting);
    yield* sync.finish(threadId);
    expect(yield* threadTexts).toEqual(["Fix it", "Fixed"]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("syncs new and changed chats at a start, newest first, and opens no synced one", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const { home, line, opened, startSync, transcriptPath, write } = yield* makeSync();
    yield* write(line("u1", "user", "Fix it"));
    yield* write(line("s1", "user", "Unchanged"), startedSession);
    yield* (yield* startSync).syncChanged;
    expect(yield* threadTexts).toEqual(["Fix it"]);

    opened.length = 0;
    yield* (yield* startSync).syncChanged;
    expect(opened).toEqual([]);

    yield* write(line("a1", "assistant", "Fixed"), sessionId, 10);
    yield* write(line("o1", "user", "New chat"), otherSession, 20);
    yield* (yield* startSync).syncChanged;
    expect(opened).toEqual([otherSession, sessionId]);
    expect(yield* threadTexts).toEqual(["Fix it", "Fixed"]);
    const newThread = yield* projections.getThread(
      ThreadId.make(`import:claudeAgent:${otherSession}`),
    );
    expect(newThread.title).toBe("New chat");

    const copy = path.join(home.homePath, "projects", "-moved", `${sessionId}.jsonl`);
    yield* fileSystem.makeDirectory(path.dirname(copy));
    yield* fileSystem.copyFile(transcriptPath(sessionId), copy);
    yield* (yield* startSync).syncChanged;
    opened.length = 0;
    yield* (yield* startSync).syncChanged;
    expect(opened).toEqual([]);
    expect(yield* threadTexts).toEqual(["Fix it", "Fixed"]);

    yield* fileSystem.remove(path.join(home.homePath, "projects"), { recursive: true });
    yield* (yield* startSync).syncChanged;
    expect(opened).toEqual([]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

const sendFromT3 = {
  type: "message.dispatch",
  commandId: CommandId.make("send"),
  threadId,
  messageId: MessageId.make("sent"),
  text: "Sent from T3",
  attachments: [],
  dispatchMode: { type: "queue_after_active" },
  createdBy: "user",
  creationSource: "web",
} as const;

const liveWait = TestClock.withLive(Effect.sleep("10 millis"));
const visit = (id: string, opened: boolean) =>
  ({
    type: "thread.visit",
    commandId: CommandId.make(id),
    threadId,
    visitedAt: timestamp,
    opened,
  }) as const;

it.effect("syncs a chat that is opened, with one stat when nothing changed", () =>
  Effect.gen(function* () {
    const { append, line, opened, stated, sync, threadManagement, write } = yield* makeSync();
    const threads = yield* threadManagement;
    yield* append(line("u1", "user", "Fix it"));
    opened.length = 0;
    stated.length = 0;
    yield* sync.syncThread(threadId, false);
    expect({ opened, stated }).toEqual({ opened: [], stated: [sessionId] });

    yield* write(line("a1", "assistant", "Fixed"));
    yield* threads.dispatch(visit("seen", false));
    yield* Effect.repeat(Effect.yieldNow, { times: 20 });
    expect(stated).toEqual([sessionId]);

    yield* threads.dispatch(visit("opened", true));
    yield* threads.dispatch(visit("opened-again", true));
    const textsOnce = (count: number) =>
      Effect.repeat(Effect.andThen(liveWait, threadTexts), {
        until: ({ length }) => length >= count,
        times: 500,
      });
    expect(yield* textsOnce(2)).toEqual(["Fix it", "Fixed"]);
    expect(opened).toEqual([sessionId]);

    yield* write(line("u2", "user", "And the docs"), sessionId, 10);
    yield* threads.dispatch(visit("opened", true));
    expect(yield* textsOnce(3)).toEqual(["Fix it", "Fixed", "And the docs"]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("syncs every copy and every session of a chat that is opened", () =>
  Effect.gen(function* () {
    const { line, opened, startChat, startSync, stated, sync, texts, write } = yield* startInT3;
    const typed = { timestamp: later };
    yield* write(line("s1", "user", "First session", typed), startedSession);
    yield* write(line("s1", "user", "First session", typed), startedSession, 1, "-moved");
    yield* (yield* startSync).syncChanged;
    yield* startChat(startedId, otherSession);
    yield* write(line("o1", "user", "Second session", typed), otherSession);
    yield* (yield* startSync).syncChanged;
    opened.length = 0;
    stated.length = 0;
    yield* sync.syncThread(startedId, false);
    expect(opened).toEqual([]);
    expect(stated.toSorted()).toEqual([startedSession, startedSession, otherSession]);

    yield* write(line("s2", "user", "First again", typed), startedSession, 10);
    yield* sync.syncThread(startedId, false);
    yield* write(line("s3", "user", "In the copy", typed), startedSession, 20, "-moved");
    yield* sync.syncThread(startedId, false);
    expect(yield* texts).toEqual(["First session", "Second session", "First again", "In the copy"]);
    expect(opened).toEqual([startedSession, startedSession]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("looks in every project folder for a new copy only before a send", () =>
  Effect.gen(function* () {
    const { append, line, stated, sync, write } = yield* makeSync();
    yield* append(line("u1", "user", "Fix it"));
    yield* write(
      line("u1", "user", "Fix it") + line("u2", "user", "In the copy"),
      sessionId,
      10,
      "-moved",
    );
    stated.length = 0;
    yield* sync.syncThread(threadId, false);
    expect(stated).toEqual([sessionId]);
    expect(yield* threadTexts).toEqual(["Fix it"]);
    yield* sync.finish(threadId);
    expect(yield* threadTexts).toEqual(["Fix it", "In the copy"]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("adds what several copies gained in the order it was typed", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const { append, line, startSync, sync, transcriptPath, write } = yield* makeSync();
    const first = line("u1", "user", "First");
    const typed = (text: string, atSeconds: number, folder?: string, before = "") =>
      write(
        before +
          line(text, "user", text, {
            timestamp: DateTime.formatIso(DateTime.add(now, { seconds: atSeconds })),
          }),
        sessionId,
        atSeconds,
        folder,
      );
    yield* append(first);
    yield* write(first, sessionId, 1, "-moved");
    yield* sync.finish(threadId);
    yield* typed("At 20", 20);
    yield* typed("At 10", 10, "-moved");
    yield* sync.syncThread(threadId, false);
    expect(yield* threadTexts).toEqual(["First", "At 10", "At 20"]);

    yield* write(first, sessionId, 25, "-unreadable");
    yield* fileSystem.chmod(transcriptPath(sessionId, "-unreadable"), 0o000);
    yield* typed("At 40", 40, "-a", first);
    yield* typed("At 30", 30, "-b", first);
    yield* sync.finish(threadId);
    expect((yield* threadTexts).slice(3)).toEqual(["At 30", "At 40"]);

    yield* typed("At 60", 60);
    yield* typed("At 50", 50, "-moved");
    yield* (yield* startSync).syncChanged;
    expect((yield* threadTexts).slice(5)).toEqual(["At 50", "At 60"]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("reads only what a copy added to the copies synced before", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const { bytes, line, sync, transcriptPath, write } = yield* makeSync();
    const first = line("u1", "user", "Fix it");
    yield* write(first + line("a1", "assistant", "x".repeat(300_000)));
    yield* sync.syncChanged;
    yield* write(first + line("u2", "user", "Moved"), sessionId, 10, "-moved");
    yield* sync.finish(threadId);
    bytes.read = 0;
    yield* write(line("u3", "user", "Back here"), sessionId, 20);
    yield* sync.syncThread(threadId, false);
    const again = yield* fileSystem.readFileString(transcriptPath(sessionId));
    yield* write(again + line("u4", "user", "Moved again"), sessionId, 30, "-again");
    yield* sync.finish(threadId);
    expect((yield* threadTexts).slice(2)).toEqual(["Moved", "Back here", "Moved again"]);
    expect(bytes.read).toBeLessThan(20_000);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("keeps the newest title and context count when an older copy turns up", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const { append, line, startSync, sync, write } = yield* makeSync();
    const title = (customTitle: string) =>
      `${JSON.stringify({ type: "custom-title", customTitle, sessionId })}\n`;
    const reply = (id: string, tokens: number) =>
      line(id, "assistant", "Fixed", {
        message: { role: "assistant", content: "Fixed", usage: { input_tokens: tokens } },
      });
    const older = line("u1", "user", "Fix it") + reply("a1", 1000) + title("First");
    yield* append(older + reply("a2", 2000) + title("Second"));
    const shown = Effect.gen(function* () {
      const { thread, providerThreads } = yield* projections.getThreadRecords(threadId, [
        "providerThreads",
      ]);
      return [thread.title, providerThreads[0]?.contextUsage?.usedTokens];
    });
    yield* write(older, sessionId, -10, "-moved");
    yield* sync.finish(threadId);
    expect(yield* shown).toEqual(["Second", 2000]);
    yield* write(line("u1", "user", "Fix it") + title("First"), sessionId, 0, "-same-time");
    yield* sync.finish(threadId);
    expect(yield* shown).toEqual(["Second", 2000]);
    yield* write(older, sessionId, -20, "-moved-before");
    yield* (yield* startSync).syncChanged;
    expect(yield* shown).toEqual(["Second", 2000]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("finds a T3 chat's transcript in the folder it runs in, also after it moves", () =>
  Effect.gen(function* () {
    const sink = yield* EventSink.EventSinkV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const { line, stated, startChat, sync, write } = yield* startInT3;
    const newId = ThreadId.make("new-in-t3");
    const id = ProviderSessionId.make("claude-session");
    const runIn = (cwd: string) =>
      sink.write({
        events: [
          {
            id: EventId.make(`runs in ${cwd}`),
            type: "provider-session.updated",
            threadId: newId,
            occurredAt: now,
            payload: {
              id,
              driver: ProviderDriverKind.make("claudeAgent"),
              providerInstanceId,
              status: "ready",
              cwd,
              model: null,
              capabilities: ClaudeProviderCapabilities,
              extensionStatuses: [],
              createdAt: now,
              updatedAt: now,
              lastError: null,
            },
          },
        ],
      });
    const open = Effect.gen(function* () {
      stated.length = 0;
      yield* sync.syncThread(newId, false);
      const { messages } = yield* projections.getThreadRecords(newId, ["messages"]);
      return { texts: messages.map(({ text }) => text), stats: stated.length };
    });
    yield* runIn("/work/my tree");
    yield* startChat(newId, otherSession, id);
    const typed = line("s1", "user", "Typed there", { timestamp: later });
    yield* write(typed, otherSession, 0, "-work-my-tree");
    expect(yield* open).toEqual({ texts: ["Typed there"], stats: 2 });
    expect((yield* open).stats).toBe(1);

    yield* runIn("/trees/new");
    expect((yield* open).stats).toBe(2);
    const moved = line("s2", "user", "Typed after the move", { timestamp: later });
    yield* write(typed + moved, otherSession, 10, "-trees-new");
    expect((yield* open).texts).toEqual(["Typed there", "Typed after the move"]);
    expect((yield* open).stats).toBe(2);

    const elsewhere = line("s3", "user", "Typed elsewhere", { timestamp: later });
    yield* write(typed + moved + elsewhere, otherSession, 20, "-elsewhere");
    expect((yield* open).texts).toEqual(["Typed there", "Typed after the move"]);
    yield* sync.finish(newId);
    expect((yield* open).texts).toEqual(["Typed there", "Typed after the move", "Typed elsewhere"]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("leaves a session to the chat that had it first", () =>
  Effect.gen(function* () {
    const { line, opened, startChat, sync, write } = yield* startInT3;
    const forkId = ThreadId.make("fork");
    yield* startChat(forkId, startedSession);
    yield* write(line("s1", "user", "Typed there", { timestamp: later }), startedSession);
    opened.length = 0;
    yield* sync.finish(forkId);
    expect(opened).toEqual([]);
    yield* sync.finish(startedId);
    expect(opened).toEqual([startedSession]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("starts over when another sync stored more while it read", () =>
  Effect.gen(function* () {
    const { append, beforeOpen, line, opened, sync, write } = yield* makeSync();
    yield* append(line("u1", "user", "Fix it"));
    yield* write(line("a1", "assistant", "Fixed"));
    const { release } = yield* holdReads(beforeOpen, sync.start(threadId));
    yield* write(line("u2", "user", "And the docs"), sessionId, 10);
    yield* sync.syncChanged;
    yield* release;
    yield* sync.finish(threadId);
    expect(opened.length).toBe(3);
    expect(yield* threadTexts).toEqual(["Fix it", "Fixed", "And the docs"]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("lets a running sync finish when its chat is opened again", () =>
  Effect.gen(function* () {
    const { append, beforeOpen, line, opened, sync, write } = yield* makeSync();
    yield* append(line("u1", "user", "Fix it"));
    yield* write(line("a1", "assistant", "Fixed"));
    opened.length = 0;
    const { release } = yield* holdReads(beforeOpen, sync.start(threadId));
    yield* sync.start(threadId);
    yield* release;
    yield* sync.finish(threadId);
    expect(opened).toEqual([sessionId]);
    expect(yield* threadTexts).toEqual(["Fix it", "Fixed"]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("sends without waiting on for a sync that opening the chat started", () =>
  Effect.gen(function* () {
    const { append, beforeOpen, line, sync, threadManagement, write } = yield* makeSync();
    const threads = yield* threadManagement;
    yield* append(line("u1", "user", "Fix it"));
    yield* write(line("u2", "user", "Typed in the terminal"));
    yield* holdReads(beforeOpen, sync.start(threadId));
    const sending = yield* Effect.forkChild(threads.dispatch(sendFromT3));
    const isSent = yield* TestClock.adjust("3 seconds").pipe(
      Effect.andThen(liveWait),
      Effect.map(() => sending.pollUnsafe() !== undefined),
      Effect.repeat({ until: (sent) => sent, times: 200 }),
    );
    expect(isSent).toBe(true);
    expect(yield* threadTexts).toEqual(["Fix it", "Sent from T3"]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("reads what was typed after a running sync before it sends", () =>
  Effect.gen(function* () {
    const { append, beforeOpen, line, sync, threadManagement, write } = yield* makeSync();
    const threads = yield* threadManagement;
    yield* append(line("u1", "user", "Fix it"));
    yield* write(line("a1", "assistant", "Fixed"));
    const { release } = yield* holdReads(beforeOpen, sync.start(threadId));
    yield* write(line("u2", "user", "Typed meanwhile"), sessionId, 10);
    const sending = yield* Effect.forkChild(threads.dispatch(sendFromT3));
    yield* release;
    yield* Fiber.join(sending);
    expect(yield* threadTexts).toEqual(["Fix it", "Fixed", "Typed meanwhile", "Sent from T3"]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("reads an older sync's chat again only if a T3 terminal could have changed it", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const sink = yield* EventSink.EventSinkV2;
    const sql = yield* SqlClient.SqlClient;
    const { append, line, opened, startSync, write } = yield* makeSync();
    const restartAfterOlderSync = Effect.gen(function* () {
      yield* sql`
        UPDATE provider_session_runtime
        SET runtime_payload_json = json_remove(
          runtime_payload_json,
          '$.importedTranscripts[0].inTerminal',
          '$.importedTranscripts[1].inTerminal'
        )
      `;
      opened.length = 0;
      yield* (yield* startSync).syncChanged;
      return opened.length;
    });
    yield* append(line("u1", "user", "Fix it"));
    expect(yield* restartAfterOlderSync).toBe(0);

    const thread = yield* projections.getThread(threadId);
    const ranAt = DateTime.formatIso(DateTime.add(now, { seconds: 10 }));
    yield* sink.write({ events: ranInT3(thread, 1, ranAt, "Answered in T3") });
    expect(yield* restartAfterOlderSync).toBe(0);

    yield* write(line("u2", "user", "Back in the terminal"), sessionId, 20);
    yield* (yield* startSync).syncChanged;
    expect(yield* restartAfterOlderSync).toBe(1);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect.each([{ syncClaudeSessions: false }, { showChats: false }])(
  "opens no transcript with %o",
  (settings) =>
    Effect.gen(function* () {
      const { append, line, opened, sync, write } = yield* makeSync(settings);
      yield* append(line("u1", "user", "Fix it"));
      yield* write(line("a1", "assistant", "Fixed"));
      yield* write(line("o1", "user", "New chat"), otherSession);
      opened.length = 0;
      yield* sync.syncChanged;
      yield* sync.finish(threadId);
      expect(opened).toEqual([]);
    }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

const heldSend = Effect.gen(function* () {
  const { append, beforeOpen, line, sync, threadManagement, write } = yield* makeSync();
  const threads = yield* threadManagement;
  yield* append(line("u1", "user", "Fix it"));
  yield* write(line("u2", "user", "Typed in the terminal"));
  const held = yield* holdReads(beforeOpen, Effect.forkChild(threads.dispatch(sendFromT3)));
  expect(yield* threadTexts).toEqual(["Fix it"]);
  return { release: held.release, sending: held.result, sync, threads };
});

it.effect("stores what the terminal added before a message sent from T3", () =>
  Effect.gen(function* () {
    const { release, sending } = yield* heldSend;
    yield* release;
    yield* Fiber.join(sending);
    expect(yield* threadTexts).toEqual(["Fix it", "Typed in the terminal", "Sent from T3"]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("stops a message whose send still waits for the terminal's messages", () =>
  Effect.gen(function* () {
    const { release, sending, threads } = yield* heldSend;
    const stopping = yield* Effect.forkChild(
      threads.dispatch({ type: "thread.stop", commandId: CommandId.make("stop"), threadId }),
      { startImmediately: true },
    );
    yield* release;
    yield* Fiber.join(sending);
    yield* Fiber.join(stopping);
    const { runs } = yield* threads.getThreadRecords(threadId, ["runs"]);
    expect(runs.map(({ status }) => status)).toEqual(["interrupted"]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);

it.effect("sends without the terminal's messages when reading them takes too long", () =>
  Effect.gen(function* () {
    const { release, sending, sync } = yield* heldSend;
    yield* TestClock.adjust("3 seconds");
    yield* Fiber.join(sending);
    expect(yield* threadTexts).toEqual(["Fix it", "Sent from T3"]);
    yield* release;
    yield* sync.finish(threadId);
    expect(yield* threadTexts).toEqual(["Fix it", "Typed in the terminal", "Sent from T3"]);
  }).pipe(Effect.scoped, Effect.provide(layerPersistence)),
);
