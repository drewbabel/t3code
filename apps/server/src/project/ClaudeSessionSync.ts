import type { AgentSessionImportSource } from "@t3tools/contracts/agentSessions";
import { ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import type { ServerSettings as ServerSettingsValue } from "@t3tools/contracts/settings";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Equal from "effect/Equal";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as ImportedHistory from "../orchestration-v2/importedHistory.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ThreadCommandExecutor from "../orchestration-v2/ThreadCommandExecutor.ts";
import * as TurnItemPositionStore from "../orchestration-v2/TurnItemPositionStore.ts";
import * as ProviderSessionRuntime from "../persistence/ProviderSessionRuntime.ts";
import { forkParked } from "../serverActivation.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as AgentSessionImporter from "./AgentSessionImporter.ts";
import * as AgentSessionScanner from "./AgentSessionScanner.ts";

const SETTLE_DELAY = "500 millis";
const WATCH_RETRY_DELAY = "1 minute";
const MAX_WATCH_RETRIES = 60;
const HEAD_BLOCK_BYTES = 128 * 1024;
const MAX_HEAD_BYTES = 8 * 1024 * 1024;
const APPEND_BLOCK_BYTES = 4 * 1024 * 1024;
const MAX_RECORD_BYTES = 256 * 1024 * 1024;
const CATCH_UP_MARGIN_MS = Duration.toMillis("1 day");
const UNKNOWN_PROJECT_RETRY_MS = Duration.toMillis("5 minutes");
const CLAUDE_DRIVER = ProviderDriverKind.make("claudeAgent");
const TRANSCRIPT_PATH =
  /(?:^|[\\/])([0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12})\.jsonl$/i;

const decodeJson = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Unknown));
const decodeOrigin = Schema.decodeUnknownOption(
  Schema.Struct({
    type: Schema.optional(Schema.Unknown),
    uuid: Schema.optional(Schema.Unknown),
    entrypoint: Schema.optional(Schema.Unknown),
    promptSource: Schema.optional(Schema.Unknown),
  }),
);

interface TranscriptFile extends AgentSessionScanner.ClaudeHome {
  readonly filePath: string;
}

const importedSources = (runtimePayload: unknown) =>
  AgentSessionScanner.decodeImportedTranscriptPayload(runtimePayload).pipe(
    Option.flatMapNullishOr((payload) => payload.importedTranscripts),
    Option.getOrElse((): ReadonlyArray<AgentSessionImportSource> => []),
  );

export const make = Effect.gen(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const scanner = yield* AgentSessionScanner.AgentSessionScanner;
  const importer = yield* AgentSessionImporter.AgentSessionImporter;
  const runtimes = yield* ProviderSessionRuntime.ProviderSessionRuntimeRepository;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const eventSink = yield* EventSink.EventSinkV2;
  const positions = yield* TurnItemPositionStore.TurnItemPositionStoreV2;
  const idAllocator = yield* IdAllocator.IdAllocatorV2;
  const threadCommands = yield* ThreadCommandExecutor.ThreadCommandExecutor;
  const settingsService = yield* ServerSettings.ServerSettingsService;
  const skipUntilMs = new Map<string, number>();
  const syncedTitles = new Map<ThreadId, string>();

  const readRecords = Effect.fnUntraced(function* (
    file: FileSystem.File,
    offset: number,
    blockBytes: number,
  ) {
    for (let bytes = blockBytes; bytes <= MAX_RECORD_BYTES; bytes *= 4) {
      yield* file.seek(BigInt(offset), "start");
      const block = Option.getOrNull(yield* file.readAlloc(bytes));
      if (block === null) return null;
      const length = block.lastIndexOf(10) + 1;
      if (length > 0) {
        const records = new TextDecoder()
          .decode(block.subarray(0, length))
          .split("\n")
          .flatMap((line) => Option.toArray(decodeJson(line)));
        return { endOffset: offset + length, records };
      }
      if (block.byteLength < bytes) return null;
    }
    return null;
  });

  const findTypedPrompt = Effect.fn("ClaudeSessionSync.findTypedPrompt")(function* (
    filePath: string,
  ) {
    return yield* Effect.scoped(
      Effect.gen(function* () {
        const file = yield* fileSystem.open(filePath, { flag: "r" });
        let cwd: string | null = null;
        for (let offset = 0; offset < MAX_HEAD_BYTES;) {
          const block = yield* readRecords(file, offset, HEAD_BLOCK_BYTES);
          if (block === null) return "undecided" as const;
          offset = block.endOffset;
          for (const value of block.records) {
            const origin = Option.getOrNull(decodeOrigin(value));
            if (origin?.type !== "user" && origin?.type !== "assistant") continue;
            if (origin.entrypoint !== "cli") return "not-typed" as const;
            const record = AgentSessionScanner.readClaudeRecord(value, "");
            cwd ??= record?.cwd ?? null;
            if (record?.message?.role !== "user") continue;
            if (origin.promptSource === "system" || origin.promptSource === "sdk") continue;
            if (cwd !== null) return { cwd };
          }
        }
        return "not-typed" as const;
      }),
    );
  });

  const importTranscript = Effect.fn("ClaudeSessionSync.importTranscript")(function* (
    transcript: TranscriptFile,
    mtimeMs: number,
  ) {
    const { filePath } = transcript;
    const prompt = yield* findTypedPrompt(filePath);
    if (prompt === "undecided") return;
    if (prompt === "not-typed") {
      skipUntilMs.set(filePath, Infinity);
      return;
    }
    const projectId = yield* scanner.findProject(prompt.cwd);
    if (projectId === null) {
      const now = DateTime.toEpochMillis(yield* DateTime.now);
      skipUntilMs.set(filePath, now + UNKNOWN_PROJECT_RETRY_MS);
      return;
    }
    const result = yield* importer.importRecentAgentThreads(
      { projectId },
      { ...transcript, cwd: prompt.cwd, mtimeMs },
    );
    if (result.importedCount === 0 && result.skippedCount === 0) {
      skipUntilMs.set(filePath, Infinity);
    }
  });

  const appendRecords = Effect.fn("ClaudeSessionSync.appendRecords")(function* (
    threadId: ThreadId,
    values: ReadonlyArray<unknown>,
    fallbackTimestamp: string,
  ) {
    const messages: Array<{
      readonly key: string;
      readonly message: AgentSessionScanner.AgentSessionThreadMessage;
    }> = [];
    let title: string | undefined;
    let contextTokens: number | null | undefined;
    for (const value of values) {
      const origin = Option.getOrNull(decodeOrigin(value));
      const record = AgentSessionScanner.readClaudeRecord(value, fallbackTimestamp);
      if (origin === null || record === null || origin.entrypoint === "t3-code") continue;
      title = record.title ?? title;
      if (record.contextTokens !== undefined) contextTokens = record.contextTokens;
      if (record.message !== null && typeof origin.uuid === "string") {
        messages.push({ key: origin.uuid, message: record.message });
      }
    }
    if (messages.length === 0 && title === undefined) return;

    const {
      thread,
      messages: stored,
      runs,
      providerThreads,
    } = yield* orchestrator.getThreadRecords(threadId, ["messages", "runs", "providerThreads"]);
    const storedIds = new Set<string>(stored.map((message) => message.id));
    const added = messages.filter(({ key }) => !storedIds.has(`${threadId}:${key}`));
    const now = yield* DateTime.now;
    const events: Array<OrchestrationV2DomainEvent> = [];

    const firstPrompt = stored.find((message) => message.role === "user")?.text ?? "";
    const followsTranscript =
      thread.title === syncedTitles.get(threadId) ||
      thread.title === AgentSessionScanner.deriveClaudeTitle(firstPrompt);
    const nextTitle = title !== undefined && followsTranscript ? title : thread.title;
    if (nextTitle !== thread.title || nextTitle === title) syncedTitles.set(threadId, nextTitle);
    const resumed =
      thread.settledOverride === "settled" && added.some(({ message }) => message.role === "user");
    if (resumed || nextTitle !== thread.title) {
      events.push({
        id: yield* idAllocator.allocate.event({ threadId }),
        type: resumed ? "thread.unsettled" : "thread.metadata-updated",
        threadId,
        providerInstanceId: thread.providerInstanceId,
        occurredAt: now,
        payload: {
          ...thread,
          title: nextTitle,
          ...(resumed ? { settledOverride: null, settledAt: null, unsettledAt: now } : {}),
          updatedAt: now,
        },
      });
    }
    for (const { key, message } of added) {
      const messageEvents = ImportedHistory.importedMessageEvents({
        prefix: AgentSessionImporter.IMPORT_EVENT_PREFIX,
        threadId,
        index: stored.length,
        key,
        message,
      });
      for (const event of messageEvents) {
        if (event.type === "turn-item.updated") {
          yield* positions.allocate({
            threadId,
            turnItemId: event.payload.id,
            runId: null,
            placement: "newest_run",
          });
        }
        events.push(event);
      }
    }
    const active = providerThreads.find(({ id }) => id === thread.activeProviderThreadId);
    if (runs.length === 0 && active !== undefined && contextTokens !== undefined) {
      const contextUsage = contextTokens === null ? null : { usedTokens: contextTokens };
      if (!Equal.equals(active.contextUsage ?? null, contextUsage)) {
        const event = AgentSessionImporter.providerThreadEvent(threadId, {
          ...active,
          contextUsage,
          updatedAt: now,
        });
        events.push({ ...event, id: yield* idAllocator.allocate.event({ threadId }) });
      }
    }
    if (events.length > 0) yield* eventSink.write({ events });
  });

  const syncTranscript = Effect.fn("ClaudeSessionSync.syncTranscript")(function* (
    transcript: TranscriptFile,
  ) {
    const { filePath } = transcript;
    const now = DateTime.toEpochMillis(yield* DateTime.now);
    if ((skipUntilMs.get(filePath) ?? 0) > now) return;
    const stats = Option.getOrNull(yield* Effect.option(fileSystem.stat(filePath)));
    const sessionId = path.basename(filePath, ".jsonl");
    if (stats === null || stats.type !== "File") return;
    const identity = AgentSessionScanner.transcriptIdentity(filePath, stats);
    const mtimeMs = identity.mtimeMs ?? now;
    const findImport = Effect.map(runtimes.findImported(CLAUDE_DRIVER, sessionId), (runtime) => {
      if (Option.isNone(runtime)) return undefined;
      const { threadId, runtimePayload } = runtime.value;
      const sources = importedSources(runtimePayload);
      const source = sources.find((entry) => entry.filePath === filePath) ?? sources.at(-1);
      return source === undefined ? undefined : { threadId, source };
    });
    const imported = yield* findImport;
    if (imported === undefined) {
      yield* importTranscript(transcript, mtimeMs);
      return;
    }
    const { threadId } = imported;

    yield* threadCommands.withLock(
      threadId,
      Effect.scoped(
        Effect.gen(function* () {
          const source = (yield* findImport)?.source;
          if (source === undefined || source.size === identity.size) return;
          const { thread } = yield* orchestrator.getThreadRecords(threadId, []);
          if (thread.deletedAt !== null) {
            skipUntilMs.set(filePath, Infinity);
            return;
          }
          const record = (size: number) =>
            runtimes.recordImportedTranscript({
              threadId,
              source: { ...source, ...identity, size },
            });
          if (source.size > identity.size) {
            yield* record(identity.size);
            return;
          }
          const file = yield* fileSystem.open(filePath, { flag: "r" });
          const fallbackTimestamp = DateTime.formatIso(DateTime.makeUnsafe(mtimeMs));
          for (let offset = source.size; offset < identity.size;) {
            const block = yield* readRecords(file, offset, APPEND_BLOCK_BYTES);
            if (block === null) return;
            yield* appendRecords(threadId, block.records, fallbackTimestamp);
            yield* record(block.endOffset);
            offset = block.endOffset;
          }
        }),
      ),
    );
  });

  const syncSafely = (transcript: TranscriptFile) =>
    syncTranscript(transcript).pipe(
      Effect.catch((cause) =>
        Effect.logWarning("Could not sync a Claude Code session", {
          filePath: transcript.filePath,
          cause,
        }),
      ),
    );

  const findMissedTranscripts = Effect.fn("ClaudeSessionSync.findMissedTranscripts")(function* (
    projectsDir: string,
  ) {
    const recorded = new Map<string, AgentSessionImportSource>();
    for (const runtime of yield* runtimes.list()) {
      for (const source of importedSources(runtime.runtimePayload)) {
        if (TRANSCRIPT_PATH.test(source.filePath)) {
          recorded.set(path.basename(source.filePath), source);
        }
      }
    }
    const newestMs = Array.from(recorded.values()).reduce(
      (newest, source) => Math.max(newest, source.mtimeMs ?? 0),
      0,
    );
    const sinceMs = (newestMs || DateTime.toEpochMillis(yield* DateTime.now)) - CATCH_UP_MARGIN_MS;
    const missed: Array<string> = [];
    for (const directory of yield* fileSystem.readDirectory(projectsDir)) {
      const names = yield* fileSystem
        .readDirectory(path.join(projectsDir, directory))
        .pipe(Effect.orElseSucceed((): ReadonlyArray<string> => []));
      for (const name of names) {
        if (!TRANSCRIPT_PATH.test(name)) continue;
        const filePath = path.join(projectsDir, directory, name);
        const stats = Option.getOrNull(yield* Effect.option(fileSystem.stat(filePath)));
        if (stats === null) continue;
        const identity = AgentSessionScanner.transcriptIdentity(filePath, stats);
        const source = recorded.get(name);
        if (
          source === undefined ? (identity.mtimeMs ?? 0) >= sinceMs : source.size !== identity.size
        )
          missed.push(filePath);
      }
    }
    return missed;
  });

  const syncHome = Effect.fnUntraced(function* (home: AgentSessionScanner.ClaudeHome) {
    const projectsDir = yield* fileSystem.realPath(path.join(home.homePath, "projects"));
    const changed = yield* Queue.unbounded<string>();
    const watching = yield* Deferred.make<void>();
    const markWatching = () => Deferred.doneUnsafe(watching, Exit.void);
    const watch = fileSystem.watch(projectsDir, { recursive: true, onReady: markWatching }).pipe(
      Stream.runForEach((event) => {
        const filePath = path.resolve(projectsDir, event.path);
        return event._tag !== "Remove" &&
          TRANSCRIPT_PATH.test(filePath) &&
          path.dirname(path.dirname(filePath)) === projectsDir
          ? Queue.offer(changed, filePath)
          : Effect.void;
      }),
    );
    const catchUp = Deferred.await(watching).pipe(
      Effect.andThen(findMissedTranscripts(projectsDir)),
      Effect.flatMap((filePaths) => Queue.offerAll(changed, filePaths)),
    );
    const consume = Effect.gen(function* () {
      const first = yield* Queue.take(changed);
      yield* Effect.sleep(SETTLE_DELAY);
      const filePaths = new Set([first, ...(yield* Queue.clear(changed))]);
      yield* Effect.forEach(filePaths, (filePath) => syncSafely({ ...home, filePath }), {
        discard: true,
      });
    }).pipe(Effect.forever);
    yield* Effect.all([watch, catchUp, consume], { concurrency: "unbounded", discard: true });
  });

  const enabledHomes = (settings: ServerSettingsValue) =>
    settings.syncClaudeSessions ? scanner.claudeHomes : Effect.succeed([]);

  const run = Effect.gen(function* () {
    const changes = yield* settingsService.subscribeChanges;
    const current = yield* settingsService.getSettings;
    yield* Stream.concat(Stream.succeed(current), changes).pipe(
      Stream.mapEffect(enabledHomes),
      Stream.changesWith((left, right) => JSON.stringify(left) === JSON.stringify(right)),
      Stream.switchMap((homes) =>
        Stream.fromEffect(
          Effect.forEach(
            homes,
            (home) =>
              syncHome(home).pipe(
                Effect.retry({
                  schedule: Schedule.spaced(WATCH_RETRY_DELAY),
                  times: MAX_WATCH_RETRIES,
                }),
                Effect.catch((cause) =>
                  Effect.logWarning("Claude Code session sync stopped watching", {
                    homePath: home.homePath,
                    cause,
                  }),
                ),
              ),
            { concurrency: "unbounded", discard: true },
          ),
        ),
      ),
      Stream.runDrain,
    );
  }).pipe(Effect.scoped);

  return { syncTranscript, run };
});

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const { run } = yield* make;
    yield* forkParked(
      run.pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("Claude Code session sync stopped", { cause }),
        ),
      ),
    );
  }),
).pipe(Layer.provide(TurnItemPositionStore.layer));
