import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  EventId,
  MessageId,
  ProjectId,
  ProviderThreadId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2TurnItem } from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as ServerConfig from "../config.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as EventStore from "../orchestration-v2/EventStore.ts";
import * as LegacyV1ThreadImporter from "../orchestration-v2/legacy/LegacyV1ThreadImporter.ts";
import * as ProjectionMaintenance from "../orchestration-v2/ProjectionMaintenance.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadCommandExecutor from "../orchestration-v2/ThreadCommandExecutor.ts";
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
).pipe(Layer.provideMerge(NodeCrypto.layerSecureRandom), Layer.provideMerge(NodeServices.layer));

const makeSync = Effect.fn("ClaudeSessionSync.test.makeSync")(function* () {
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
  const layerSettings = ServerSettings.layerTest({
    providerInstances: {
      [linkedInstanceId]: { driver, config: { homePath: linkedHomePath } },
      [providerInstanceId]: { driver, config: { homePath } },
    },
  });
  const layerConfig = ServerConfig.layerTest(homePath, { prefix: "t3code-claude-sync-config-" });
  const layerOrchestrator = ProviderReplayHarness.layerWithRegistry(
    { name: "claude-session-sync" },
    ProviderAdapterRegistry.layerFromAdapters([]),
    {
      databaseLayer: Layer.succeedContext(yield* Layer.build(layerDatabase)),
      runEffectWorker: false,
    },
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
  const layerScanner = AgentSessionScanner.layer.pipe(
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
  const sync = yield* ClaudeSessionSync.make.pipe(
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
  const transcriptPath = (id: string) =>
    path.join(homePath, "projects", "-workspace", `${id}.jsonl`);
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
  return { append, claudeHomes, home, importCapped, line, linkedHome, rewrite };
});

const threadTexts = Effect.gen(function* () {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const { projection } = yield* projections.getThreadSnapshotWindow(threadId, { rowLimit: 50 });
  return projection.turnItems.flatMap((item) => ("text" in item ? [item.text] : []));
});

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
    const runId = RunId.make("run-1");
    const item: OrchestrationV2TurnItem = {
      id: "item-1" as OrchestrationV2TurnItem["id"],
      threadId,
      runId,
      nodeId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 1,
      status: "completed",
      title: null,
      startedAt: now,
      completedAt: now,
      updatedAt: now,
      type: "assistant_message",
      messageId: MessageId.make("message-1"),
      text: "Answered in T3",
      streaming: false,
    };
    yield* sink.write({
      events: [
        {
          id: EventId.make("run"),
          type: "run.updated",
          threadId,
          occurredAt: now,
          payload: {
            id: runId,
            threadId,
            ordinal: 1,
            providerInstanceId,
            modelSelection: thread.modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make("prompt-1"),
            rootNodeId: null,
            activeAttemptId: null,
            status: "completed",
            requestedAt: now,
            startedAt: now,
            completedAt: now,
            checkpointId: null,
            contextHandoffId: null,
          },
        },
        {
          id: EventId.make("item"),
          type: "turn-item.updated",
          threadId,
          occurredAt: now,
          payload: item,
        },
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
  const providerThread = {
    ...providerThreads[0]!,
    id: ProviderThreadId.make("started-provider-thread"),
    appThreadId: startedId,
    nativeThreadRef: { ...providerThreads[0]!.nativeThreadRef!, nativeId: startedSession },
  };
  yield* sink.write({
    events: [
      {
        id: EventId.make("started"),
        type: "thread.created",
        threadId: startedId,
        occurredAt: now,
        payload: {
          ...seed,
          id: startedId,
          title: "Started here",
          historyOrigin: "native",
          activeProviderThreadId: providerThread.id,
          lineage: { ...seed.lineage, rootThreadId: startedId },
        },
      },
      AgentSessionImporter.providerThreadEvent(startedId, providerThread),
    ],
  });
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
  return { ...rest, append: appendHere, line, store, texts };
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
