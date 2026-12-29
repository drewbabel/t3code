import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { EventId, MessageId, ProjectId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2TurnItem } from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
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
import * as ProjectEnrichmentService from "./ProjectEnrichmentService.ts";
import * as ProjectFaviconResolver from "./ProjectFaviconResolver.ts";
import * as ProjectService from "./ProjectService.ts";
import * as RepositoryIdentityResolver from "./RepositoryIdentityResolver.ts";
import * as T3ProjectFileLoader from "./T3ProjectFileLoader.ts";

const projectId = ProjectId.make("claude-session-sync-project");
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
  yield* (yield* ProjectStore.ProjectStoreV2).apply({
    type: "project.created",
    eventId: EventId.make("seed:project"),
    sequence: 1,
    aggregateKind: "project",
    aggregateId: projectId,
    occurredAt: timestamp,
    commandId: null,
    causationEventId: null,
    correlationId: null,
    metadata: {},
    payload: project,
  });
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
      Layer.mergeAll(layerScanner, layerImporter, layerSettings).pipe(
        Layer.provideMerge(layerOrchestrator),
      ),
    ),
  );
  const filePath = path.join(homePath, "projects", "-workspace", `${sessionId}.jsonl`);
  yield* fileSystem.makeDirectory(path.dirname(filePath), { recursive: true });
  const home = { homePath, providerInstanceId };
  const linkedHome = { homePath: linkedHomePath, providerInstanceId: linkedInstanceId };
  const append = Effect.fnUntraced(function* (text: string, from = home) {
    yield* fileSystem.writeFileString(filePath, text, { flag: "a" });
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
  const claudeHomes = AgentSessionScanner.AgentSessionScanner.pipe(
    Effect.flatMap((scanner) => scanner.claudeHomes),
    Effect.provide(layerScanner),
  );
  return { append, claudeHomes, home, line, linkedHome };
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
    expect(yield* claudeHomes).toEqual([{ ...home, showChats: true }]);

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
