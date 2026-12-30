// oxlint-disable effecttsgo/node-builtin-import -- synchronous digests of 4 KB while thousands of transcripts are read
import * as NodeCrypto from "node:crypto";

import type { AgentSessionImportSource } from "@t3tools/contracts/agentSessions";
import { CommandId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2DomainEvent,
} from "@t3tools/contracts/orchestrationV2";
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
import * as Predicate from "effect/Predicate";
import * as Queue from "effect/Queue";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";

import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as ImportedHistory from "../orchestration-v2/importedHistory.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ThreadCommandExecutor from "../orchestration-v2/ThreadCommandExecutor.ts";
import * as TurnItemPositionStore from "../orchestration-v2/TurnItemPositionStore.ts";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as ProviderSessionRuntime from "../persistence/ProviderSessionRuntime.ts";
import * as ClaudeResetCredits from "../provider/claudeResetCredits.ts";
import { forkParked } from "../serverActivation.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as AgentSessionImporter from "./AgentSessionImporter.ts";
import * as AgentSessionScanner from "./AgentSessionScanner.ts";
import * as ManagedProjectFolders from "./ManagedProjectFolders.ts";
import * as ProjectService from "./ProjectService.ts";

const SETTLE_DELAY = "500 millis";
const WATCH_RETRY_DELAY = "1 minute";
const MAX_WATCH_RETRIES = 60;
// Window loads first
const CATCH_UP_DELAY = "2 seconds";
const MAX_REST = Duration.seconds(5);
const HEAD_BLOCK_BYTES = 128 * 1024;
const BLOCK_BYTES = 1024 * 1024;
const MAX_RECORD_BYTES = 256 * 1024 * 1024;
const SHORT_RECORD_BYTES = 2 * 1024;
const TAIL_BYTES = 4 * 1024;
// About 10 MB
const MAX_KEPT_TURNS = 100_000;
const ACTIVE_THREAD_MS = Duration.toMillis("1 day");
const PROJECT_RETRY_MS = Duration.toMillis("5 minutes");
const FOLDER_CACHE_MS = Duration.toMillis("1 minute");
const CLAUDE_DRIVER = ProviderDriverKind.make("claudeAgent");
const TRANSCRIPT_PATH =
  /(?:^|[\\/])([0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12})\.jsonl$/i;

const decodeJson = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Unknown));
// Skips tool output
const NEEDED_RECORDS = [
  '"type":"user"',
  '"type":"assistant"',
  '"queued_command"',
  '-title"',
  '"session-owner"',
  '"compactMetadata"',
];
function mayMatter(line: Buffer): boolean {
  if (line.byteLength <= SHORT_RECORD_BYTES) return true;
  if (!NEEDED_RECORDS.some((marker) => line.includes(marker))) return false;
  return !line.includes('"type":"tool_result"') || line.includes('"type":"text"');
}
// Keeps skipped links
function readLink(line: Buffer): unknown {
  const link = /^\{"parentUuid":"([^"]+)"/.exec(line.toString("latin1", 0, 64));
  const uuidAt = link === null ? -1 : line.indexOf('"uuid":"') + 8;
  return uuidAt < 8
    ? undefined
    : { parentUuid: link?.[1], uuid: line.toString("latin1", uuidAt, uuidAt + 36) };
}
const RecordOrigin = Schema.Struct({
  type: Schema.optional(Schema.Unknown),
  uuid: Schema.optional(Schema.Unknown),
  parentUuid: Schema.optional(Schema.Unknown),
  logicalParentUuid: Schema.optional(Schema.Unknown),
  entrypoint: Schema.optional(Schema.Unknown),
  promptSource: Schema.optional(Schema.Unknown),
  turnOrigin: Schema.optional(Schema.Unknown),
  origin: Schema.optional(Schema.Unknown),
  attachment: Schema.optional(Schema.Unknown),
  message: Schema.optional(Schema.Unknown),
  accountUuid: Schema.optional(Schema.Unknown),
  organizationUuid: Schema.optional(Schema.Unknown),
});
const decodeOrigin = Schema.decodeUnknownOption(RecordOrigin);

// Undefined follows parent
function sentFromTerminal(record: typeof RecordOrigin.Type): boolean | undefined {
  const queued =
    Predicate.isObject(record.attachment) && record.attachment.type === "queued_command"
      ? record.attachment
      : undefined;
  const origin = queued === undefined ? record.origin : queued.origin;
  if (Predicate.isObject(origin) && origin.kind === "human") return true;
  if (record.promptSource === "sdk" || record.turnOrigin === "sdk") return false;
  // T3 names no origin
  return queued?.commandMode === "prompt" && origin === undefined ? false : undefined;
}

// Names the parent until known
type TurnState = boolean | string | undefined;

function readTurn(record: typeof RecordOrigin.Type): TurnState {
  const { entrypoint, type } = record;
  // Compaction names another parent
  const parentUuid = record.parentUuid ?? record.logicalParentUuid;
  const inherits = entrypoint === "t3-code" || type === undefined;
  const inTerminal = inherits ? sentFromTerminal(record) : false;
  return inTerminal ?? (typeof parentUuid === "string" ? parentUuid : undefined);
}

function followTurn(
  known: Map<string, TurnState>,
  uuid: string,
  state: TurnState,
  before: boolean | undefined,
  isPartial = false,
): boolean | undefined {
  const found = typeof state === "string" ? known.get(state) : (state ?? before);
  const inTerminal = typeof found === "boolean" ? found : isPartial ? undefined : before;
  known.set(uuid, inTerminal ?? state);
  return inTerminal;
}

// Covers start to end
interface TurnsRead {
  readonly start: number;
  readonly end: number;
  readonly turns: Map<string, TurnState>;
}

interface TranscriptFile extends AgentSessionScanner.ClaudeHome {
  readonly filePath: string;
}

interface KeyedMessage {
  readonly key: string;
  readonly inTerminal: boolean;
  // Terminal opened from T3
  readonly inherited: boolean;
  readonly typed: boolean;
  readonly replyId: string | undefined;
  readonly message: AgentSessionScanner.AgentSessionThreadMessage;
}

const digest = (bytes: Uint8Array) =>
  NodeCrypto.createHash("sha256").update(bytes).digest("base64url");

const messageKey = (role: string, text: string, createdAtMs: number) =>
  `${role}\0${createdAtMs}\0${text}`;

const importedSources = (runtimePayload: unknown) =>
  AgentSessionScanner.decodeImportedTranscriptPayload(runtimePayload).pipe(
    Option.flatMapNullishOr((payload) => payload.importedTranscripts),
    Option.getOrElse((): ReadonlyArray<AgentSessionImportSource> => []),
  );

type TranscriptIdentity = ReturnType<typeof AgentSessionScanner.transcriptIdentity>;

const isUnchanged = (source: AgentSessionImportSource, identity: TranscriptIdentity) =>
  source.tailHash !== undefined &&
  source.size === identity.size &&
  source.mtimeMs === identity.mtimeMs &&
  String(source.inode) === String(identity.inode);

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
  const projects = yield* ProjectService.ProjectService;
  const projectFolders = yield* ManagedProjectFolders.ManagedProjectFolders;
  const sql = yield* SqlClient.SqlClient;
  const oneAtATime = yield* Semaphore.make(1);
  const skipUntilMs = new Map<string, number>();
  const folders = new Map<
    string,
    { readonly untilMs: number; readonly match: AgentSessionScanner.AgentSessionProjectMatch }
  >();
  const signedIn = new Map<string, { readonly untilMs: number; readonly owner: string }>();
  // Saves reading parents again
  const turnsRead = new Map<string, TurnsRead>();

  const readRecords = Effect.fnUntraced(function* (
    file: FileSystem.File,
    offset: number,
    end: number,
    blockBytes = BLOCK_BYTES,
  ) {
    for (let bytes = blockBytes; bytes <= MAX_RECORD_BYTES; bytes *= 4) {
      yield* file.seek(BigInt(offset), "start");
      const block = Option.getOrNull(yield* file.readAlloc(Math.min(bytes, end - offset)));
      if (block === null) return null;
      const length = block.lastIndexOf(10) + 1;
      if (length > 0) {
        const contents = Buffer.from(block.buffer, block.byteOffset, length);
        const records: Array<unknown> = [];
        for (let start = 0; start < length;) {
          const end = contents.indexOf(10, start);
          const line = contents.subarray(start, end);
          const record = mayMatter(line)
            ? Option.getOrUndefined(decodeJson(line.toString()))
            : readLink(line);
          if (record !== undefined) records.push(record);
          start = end + 1;
        }
        const firstEnd = offset + contents.indexOf(10) + 1;
        return { firstEnd, endOffset: offset + length, records };
      }
      if (block.byteLength < bytes) return null;
    }
    return null;
  });

  const readTailHash = Effect.fnUntraced(function* (file: FileSystem.File, offset: number) {
    const start = Math.max(0, offset - TAIL_BYTES);
    yield* file.seek(BigInt(start), "start");
    const tail = Option.getOrNull(yield* file.readAlloc(offset - start));
    return tail?.byteLength === offset - start ? digest(tail) : undefined;
  });

  const findAccount = Effect.fnUntraced(function* (
    home: AgentSessionScanner.ClaudeHome,
    owner: string | undefined,
    now: number,
  ) {
    if (owner === undefined) return undefined;
    for (const account of home.accounts) {
      let known = signedIn.get(account.configPath);
      if (known === undefined || known.untilMs <= now) {
        const login = yield* ClaudeResetCredits.readClaudeOauthAccount(account.configPath).pipe(
          Effect.provideService(FileSystem.FileSystem, fileSystem),
        );
        known = {
          untilMs: now + FOLDER_CACHE_MS,
          owner: login === undefined ? "" : `${login.accountUuid}\0${login.organizationUuid}`,
        };
        signedIn.set(account.configPath, known);
      }
      if (known.owner === owner) return account;
    }
    return undefined;
  });

  const findFolder = Effect.fnUntraced(function* (cwd: string | null, now: number) {
    const key = cwd ?? "";
    const known = folders.get(key);
    if (known !== undefined && known.untilMs > now) return known.match;
    let match: AgentSessionScanner.AgentSessionProjectMatch =
      cwd === null
        ? { projectId: null, root: null, worktree: null }
        : yield* scanner.findProject(cwd);
    if (match.projectId === null) {
      const id = `claude-session-sync:${NodeCrypto.randomUUID()}`;
      match =
        match.root === null
          ? { ...(yield* projectFolders.ensureScratchProject), root: null, worktree: null }
          : {
              ...match,
              projectId: (yield* projects.bootstrap({
                commandId: CommandId.make(id),
                projectId: ProjectId.make(NodeCrypto.randomUUID()),
                title: path.basename(match.root) || match.root,
                workspaceRoot: match.root,
              })).project.id,
            };
    }
    folders.set(key, { untilMs: now + FOLDER_CACHE_MS, match });
    return match;
  });

  const importTranscript = Effect.fn("ClaudeSessionSync.importTranscript")(function* (
    transcript: TranscriptFile,
    identity: TranscriptIdentity,
    now: number,
  ) {
    const { filePath } = transcript;
    const sessionId = path.basename(filePath, ".jsonl");
    const reader = AgentSessionScanner.createClaudeSessionReader();
    let isChat: boolean | undefined;
    let cwd: string | null = null;
    let owner: string | undefined;
    let endOffset = 0;
    const known = new Map<string, TurnState>();
    let inTerminal = false;
    const tailHash = yield* Effect.scoped(
      Effect.gen(function* () {
        const file = yield* fileSystem.open(filePath, { flag: "r" });
        while (endOffset < identity.size) {
          const bytes = endOffset === 0 ? HEAD_BLOCK_BYTES : BLOCK_BYTES;
          const block = yield* readRecords(file, endOffset, identity.size, bytes);
          if (block === null) break;
          endOffset = block.endOffset;
          for (const value of block.records) {
            const origin = Option.getOrNull(decodeOrigin(value));
            if (origin?.type === "session-owner") {
              owner = `${origin.accountUuid}\0${origin.organizationUuid}`;
            }
            if (typeof origin?.uuid === "string") {
              inTerminal = followTurn(known, origin.uuid, readTurn(origin), inTerminal) ?? false;
            }
            if (origin?.type === "user" || origin?.type === "assistant") {
              // Older versions omit entrypoint
              isChat ??= origin.entrypoint === undefined || origin.entrypoint === "cli";
              if (!isChat) return undefined;
              cwd ??= AgentSessionScanner.readClaudeRecord(value, "")?.cwd ?? null;
            }
            reader.push(value);
          }
        }
        return yield* readTailHash(file, endOffset);
      }),
    );
    if (isChat === false) skipUntilMs.set(filePath, Infinity);
    if (isChat !== true || tailHash === undefined) return;
    const account = yield* findAccount(transcript, owner, now);
    if (account?.showChats === false) {
      skipUntilMs.set(filePath, Infinity);
      return;
    }
    const providerInstanceId = account?.providerInstanceId ?? transcript.providerInstanceId;
    const thread = reader.finish({
      providerInstanceId,
      sessionId,
      mtimeMs: identity.mtimeMs ?? now,
    });
    if (thread === null) return;
    const folder = yield* findFolder(cwd, now).pipe(
      Effect.tapError(() => Effect.sync(() => skipUntilMs.set(filePath, now + PROJECT_RETRY_MS))),
    );
    if (folder.projectId === null) return;
    yield* importer.importRecentAgentThreads(
      { projectId: folder.projectId },
      {
        session: {
          _tag: "Importable",
          thread,
          worktree: folder.worktree,
          source: {
            ...identity,
            size: endOffset,
            tailHash,
            syncedTitle: thread.title,
            inTerminal,
            provider: "claudeAgent",
            providerInstanceId,
            providerSessionId: sessionId,
          },
        },
        settled: Date.parse(thread.updatedAt) < now - ACTIVE_THREAD_MS,
      },
    );
  });

  const readChanges = Effect.fnUntraced(function* (
    { filePath, size, mtimeMs }: TranscriptIdentity,
    source: AgentSessionImportSource | undefined,
    now: number,
  ) {
    const file = yield* fileSystem.open(filePath, { flag: "r" });
    const fallbackTimestamp = DateTime.formatIso(DateTime.makeUnsafe(mtimeMs ?? now));
    const isAppended =
      source?.tailHash !== undefined &&
      source.size <= size &&
      source.tailHash === (yield* readTailHash(file, source.size));
    const syncedSize = isAppended ? source.size : 0;
    const before = isAppended ? source.inTerminal : false;
    // Older syncs left gaps
    let endOffset = before === undefined ? 0 : syncedSize;
    let start = endOffset;
    let known = new Map<string, TurnState>();
    const kept = isAppended ? turnsRead.get(filePath) : undefined;
    if (kept?.end === endOffset) ({ start, turns: known } = kept);

    let inTerminal: boolean | undefined = before ?? false;
    let last: string | undefined;
    const needed: Array<string> = [];
    let bytes = BLOCK_BYTES;
    // Parents lie further back
    const findParents = Effect.fnUntraced(function* () {
      while (start > 0 && needed.some((uuid) => typeof known.get(uuid) !== "boolean")) {
        const from = Math.max(0, start - bytes);
        bytes *= 2;
        const older = new Map<string, TurnState>();
        let newest: string | undefined;
        let firstEnd = start;
        for (let offset = from; offset < start;) {
          const block = yield* readRecords(file, offset, start);
          if (block === null) break;
          if (offset === from) firstEnd = block.firstEnd;
          offset = block.endOffset;
          for (const value of block.records) {
            const origin = Option.getOrNull(decodeOrigin(value));
            if (typeof origin?.uuid !== "string") continue;
            newest = origin.uuid;
            older.set(newest, readTurn(origin));
          }
        }
        // The last sync ended here
        if (start === syncedSize && newest !== undefined) older.set(newest, before);
        for (const [uuid, state] of known) older.set(uuid, state);
        known = older;
        // Its first line is cut
        start = from === 0 ? 0 : firstEnd;
        let earlier = start > 0 ? undefined : false;
        for (const [uuid, state] of known) {
          earlier = followTurn(known, uuid, state, earlier, start > 0);
        }
        const state = last === undefined ? before : known.get(last);
        inTerminal = typeof state === "boolean" ? state : undefined;
      }
      needed.length = 0;
    });
    const entries: Array<{
      readonly isGap: boolean;
      readonly turn: string | undefined;
      readonly record: NonNullable<ReturnType<typeof AgentSessionScanner.readClaudeRecord>>;
      readonly message: KeyedMessage | undefined;
    }> = [];
    while (endOffset < size) {
      const isGap = endOffset < syncedSize;
      const block = yield* readRecords(file, endOffset, isGap ? syncedSize : size);
      if (block === null) break;
      endOffset = block.endOffset;
      for (const value of block.records) {
        const origin = Option.getOrNull(decodeOrigin(value));
        if (origin === null) continue;
        const uuid = typeof origin.uuid === "string" ? origin.uuid : undefined;
        if (uuid !== undefined) {
          inTerminal = followTurn(known, uuid, readTurn(origin), inTerminal, start > 0);
          last = uuid;
        }
        const inherited = origin.entrypoint === "t3-code";
        if (inherited ? uuid === undefined || inTerminal === false : isGap) continue;
        const record = AgentSessionScanner.readClaudeRecord(value, fallbackTimestamp);
        if (record === null) continue;
        if (inherited && uuid !== undefined) needed.push(uuid);
        entries.push({
          isGap,
          turn: inherited ? uuid : undefined,
          record,
          message:
            record.message === null || uuid === undefined
              ? undefined
              : {
                  key: uuid,
                  inTerminal: inherited || origin.entrypoint === "cli",
                  inherited,
                  typed: sentFromTerminal(origin) === true,
                  replyId:
                    Predicate.isObject(origin.message) && typeof origin.message.id === "string"
                      ? origin.message.id
                      : undefined,
                  message: record.message,
                },
        });
      }
      yield* findParents();
    }
    if (last !== undefined) needed.push(last);
    yield* findParents();

    const shown = entries.filter(({ turn }) => turn === undefined || known.get(turn) === true);
    const records = shown.flatMap(({ isGap, record }) => (isGap ? [] : [record]));
    const titles = records.flatMap(({ title }) => title ?? []);
    const read: TurnsRead = { start, end: endOffset, turns: known };
    return {
      messages: shown.flatMap(({ message }) => message ?? []),
      titles,
      title:
        records.findLast(({ customTitle }) => customTitle !== undefined)?.customTitle ??
        titles.at(-1),
      contextTokens: records.findLast(({ contextTokens }) => contextTokens !== undefined)
        ?.contextTokens,
      inTerminal: inTerminal === true,
      isAppended,
      endOffset,
      tailHash: yield* readTailHash(file, endOffset),
      turnsRead: read,
    };
  }, Effect.scoped);

  const keepTurns = (filePath: string, read: TurnsRead) => {
    turnsRead.delete(filePath);
    turnsRead.set(filePath, read);
    let count = 0;
    for (const [key, { turns }] of [...turnsRead].reverse()) {
      count += turns.size;
      if (count > MAX_KEPT_TURNS && key !== filePath) turnsRead.delete(key);
    }
  };

  const addRecords = Effect.fn("ClaudeSessionSync.addRecords")(function* (
    threadId: ThreadId,
    read: Effect.Success<ReturnType<typeof readChanges>>,
    syncedTitle: string | undefined,
  ) {
    const { title, titles, contextTokens } = read;
    const reread = !read.isAppended;
    const startedHere = !threadId.startsWith("import:");
    if (read.messages.length === 0 && (startedHere || title === undefined)) return syncedTitle;
    const {
      thread,
      messages: stored,
      runs,
      providerThreads,
    } = yield* orchestrator.getThreadRecords(threadId, ["messages", "runs", "providerThreads"]);
    const createdAtMs = DateTime.toEpochMillis(thread.createdAt);
    // Own turns already stored
    const seen = new Set<string>();
    const own = read.messages.some(({ inherited }) => inherited)
      ? stored.filter(({ id }) => !id.startsWith(`${threadId}:`))
      : [];
    // T3 wakeups follow too
    const isOwn = ({ key, replyId, message, typed }: KeyedMessage) =>
      !typed &&
      own.some(({ id, role, text }) =>
        message.role === "user"
          ? role === "user" && text.trim() === message.text.trim()
          : id.includes(key) || (replyId !== undefined && id.includes(replyId)),
      );
    const messages = read.messages.filter((entry) => {
      if (seen.has(entry.key)) return false;
      seen.add(entry.key);
      if (entry.inherited && isOwn(entry)) return false;
      return (
        !startedHere || (entry.inTerminal && Date.parse(entry.message.createdAt) > createdAtMs)
      );
    });
    const storedIds = new Set<string>(stored.map(({ id }) => id));
    const contentKeys = new Set(
      messages.some(({ inherited }) => inherited)
        ? stored.map(({ role, text, createdAt }) =>
            messageKey(role, text, DateTime.toEpochMillis(createdAt)),
          )
        : [],
    );
    let added = messages.filter(
      ({ key, inherited, message }) =>
        !storedIds.has(`${threadId}:${key}`) &&
        // Imports lack record ids
        !(
          inherited &&
          contentKeys.has(messageKey(message.role, message.text, Date.parse(message.createdAt)))
        ),
    );
    // Refills capped imports
    const refills =
      reread &&
      !startedHere &&
      runs.length === 0 &&
      stored.length > 0 &&
      stored.length <= messages.length &&
      stored.every(({ id }) => AgentSessionImporter.INDEXED_MESSAGE_ID.test(id));
    if (refills) {
      added = messages.filter(({ message }, index) => {
        const slot = stored[index];
        return (
          slot === undefined ||
          messageKey(slot.role, slot.text, DateTime.toEpochMillis(slot.createdAt)) !==
            messageKey(message.role, message.text, Date.parse(message.createdAt))
        );
      });
    } else if (reread) {
      const unmatched = new Map<string, number>();
      for (const { role, text, createdAt } of stored) {
        const key = messageKey(role, text, DateTime.toEpochMillis(createdAt));
        unmatched.set(key, (unmatched.get(key) ?? 0) + 1);
      }
      let lastMatch = -1;
      const missing = messages.map(({ key, message }, index) => {
        const contentKey = messageKey(message.role, message.text, Date.parse(message.createdAt));
        const left = unmatched.get(contentKey) ?? 0;
        if (left > 0) unmatched.set(contentKey, left - 1);
        const isStored = left > 0 || storedIds.has(`${threadId}:${key}`);
        if (isStored) lastMatch = index;
        return !isStored;
      });
      const newestMs = Math.max(
        0,
        ...(lastMatch === -1 && !startedHere
          ? stored.map(({ createdAt }) => DateTime.toEpochMillis(createdAt))
          : []),
      );
      // Older gaps stay out
      added = messages.filter(
        ({ message }, index) =>
          missing[index] && index > lastMatch && Date.parse(message.createdAt) > newestMs,
      );
    }
    const now = yield* DateTime.now;
    const events: Array<OrchestrationV2DomainEvent> = [];

    const firstPrompt = stored.find((message) => message.role === "user")?.text ?? "";
    const followsTranscript =
      !startedHere &&
      (thread.title === syncedTitle ||
        thread.title === AgentSessionScanner.deriveClaudeTitle(firstPrompt) ||
        (syncedTitle === undefined && titles.includes(thread.title)));
    const nextTitle = title !== undefined && followsTranscript ? title : thread.title;
    const settledAtMs = thread.settledAt === null ? 0 : DateTime.toEpochMillis(thread.settledAt);
    const resumed =
      thread.settledOverride === "settled" &&
      added.some(
        ({ message }) => message.role === "user" && Date.parse(message.createdAt) >= settledAtMs,
      );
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
    for (const entry of added) {
      const createdMs = Date.parse(entry.message.createdAt);
      // Late finds keep order
      const run = runs.findLast(
        ({ status, requestedAt, startedAt }) =>
          (startedAt !== null || status !== "queued") &&
          DateTime.toEpochMillis(startedAt ?? requestedAt) <= createdMs,
      );
      const messageEvents = ImportedHistory.importedMessageEvents({
        prefix: AgentSessionImporter.IMPORT_EVENT_PREFIX,
        threadId,
        message: entry.message,
        ...(refills
          ? { index: messages.indexOf(entry) }
          : { index: stored.length, key: entry.key }),
      });
      for (const event of messageEvents) {
        if (event.type === "turn-item.updated") {
          yield* positions.allocate({
            threadId,
            turnItemId: event.payload.id,
            runId: null,
            runOrdinal: run?.ordinal ?? 0,
            keepExisting: true,
          });
        }
        events.push(
          refills ? { ...event, id: yield* idAllocator.allocate.event({ threadId }) } : event,
        );
      }
    }
    if (refills && messages.length > stored.length) {
      const { turnItems } = yield* orchestrator.getThreadRecords(threadId, ["turnItems"]);
      if (turnItems.some(({ id }) => id === AgentSessionImporter.historyNoticeId(threadId))) {
        const notice = AgentSessionImporter.historyTruncatedEvent({
          threadId,
          at: thread.createdAt,
          omittedMessageCount: 0,
        });
        events.push({ ...notice, id: yield* idAllocator.allocate.event({ threadId }) });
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
    return nextTitle === title ? title : syncedTitle;
  });

  // Expression matches index
  const findOwner = (sessionId: string) =>
    sql<{ readonly threadId: string }>`
      SELECT thread_id AS "threadId"
      FROM orchestration_v2_projection_provider_threads
      WHERE driver = ${CLAUDE_DRIVER}
        AND thread_id IS NOT NULL
        AND (
          CASE
            WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.nativeThreadRef.nativeId')
          END
        ) = ${sessionId}
      ORDER BY rowid
      LIMIT 1
    `.pipe(NodeSqliteClient.readOnly);

  const findThread = Effect.fnUntraced(function* (sessionId: string) {
    const imported = yield* runtimes.findImported(CLAUDE_DRIVER, sessionId);
    if (Option.isSome(imported)) return imported.value.threadId;
    const [owner] = yield* findOwner(sessionId);
    return owner === undefined ? undefined : ThreadId.make(owner.threadId);
  });

  const findSource = (threadId: ThreadId, filePath: string) =>
    Effect.map(runtimes.find(threadId), (runtime) =>
      Option.isNone(runtime)
        ? undefined
        : importedSources(runtime.value.runtimePayload).findLast(
            (source) => path.basename(source.filePath) === path.basename(filePath),
          ),
    );

  const persistRuntime = (thread: OrchestrationV2AppThread, sessionId: string, now: number) =>
    runtimes.upsert({
      threadId: thread.id,
      providerName: CLAUDE_DRIVER,
      providerInstanceId: thread.providerInstanceId,
      adapterKey: CLAUDE_DRIVER,
      runtimeMode: thread.runtimeMode,
      status: "stopped",
      lastSeenAt: DateTime.formatIso(DateTime.makeUnsafe(now)),
      resumeCursor: { threadId: thread.id, resume: sessionId },
      runtimePayload: {},
    });

  // False means start over
  const syncChat = Effect.fnUntraced(function* (
    transcript: TranscriptFile,
    threadId: ThreadId,
    now: number,
  ) {
    const { filePath, accounts } = transcript;
    const stats = Option.getOrNull(yield* Effect.option(fileSystem.stat(filePath)));
    if (stats === null || stats.type !== "File") return true;
    const identity = AgentSessionScanner.transcriptIdentity(filePath, stats);
    const source = yield* findSource(threadId, filePath);
    if (source?.inTerminal !== undefined && isUnchanged(source, identity)) return true;
    const { thread } = yield* orchestrator.getThreadRecords(threadId, []);
    const account = accounts.find(
      (entry) => entry.providerInstanceId === thread.providerInstanceId,
    );
    if (thread.deletedAt !== null || account?.showChats === false) {
      skipUntilMs.set(filePath, Infinity);
      return true;
    }
    const read = yield* readChanges(identity, source, now);
    return yield* threadCommands.withLock(
      threadId,
      Effect.gen(function* () {
        const { thread } = yield* orchestrator.getThreadRecords(threadId, []);
        if (thread.deletedAt !== null) return true;
        if (!Equal.equals(yield* findSource(threadId, filePath), source)) return false;
        const syncedTitle = yield* addRecords(threadId, read, source?.syncedTitle);
        const sessionId = path.basename(filePath, ".jsonl");
        if (source === undefined) yield* persistRuntime(thread, sessionId, now);
        yield* runtimes.recordImportedTranscript({
          threadId,
          source: {
            provider: "claudeAgent",
            providerInstanceId: source?.providerInstanceId ?? thread.providerInstanceId,
            providerSessionId: sessionId,
            ...identity,
            size: read.endOffset,
            ...(read.tailHash === undefined ? {} : { tailHash: read.tailHash }),
            ...(syncedTitle === undefined ? {} : { syncedTitle }),
            inTerminal: read.inTerminal,
          },
        });
        keepTurns(filePath, read.turnsRead);
        return true;
      }),
    );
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
    const threadId = yield* findThread(sessionId);
    if (threadId === undefined) {
      yield* importTranscript(transcript, identity, now);
      return;
    }

    yield* Effect.repeat(syncChat(transcript, threadId, now), { until: (isDone) => isDone });
  });

  const syncSafely = (transcript: TranscriptFile) =>
    syncTranscript(transcript).pipe(
      oneAtATime.withPermits(1),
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
    const [firstRun] = yield* sql<{ readonly at: string | null }>`
      SELECT MIN(requested_at) AS "at" FROM orchestration_v2_projection_runs
    `.pipe(NodeSqliteClient.readOnly);
    // T3 opened none earlier
    const firstRunMs = Date.parse(firstRun?.at ?? "");
    const missed: Array<{ readonly filePath: string; readonly mtimeMs: number }> = [];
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
        const isUnchecked =
          source?.inTerminal === undefined && (identity.mtimeMs ?? 0) >= firstRunMs;
        if (source === undefined || isUnchecked || !isUnchanged(source, identity)) {
          missed.push({ filePath, mtimeMs: identity.mtimeMs ?? 0 });
        }
      }
    }
    return missed.sort((left, right) => right.mtimeMs - left.mtimeMs);
  });

  const syncHome = Effect.fnUntraced(function* (home: AgentSessionScanner.ClaudeHome) {
    const projectsDir = yield* fileSystem.realPath(path.join(home.homePath, "projects"));
    // Accounts may show again
    skipUntilMs.clear();
    folders.clear();
    signedIn.clear();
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
      Effect.andThen(Effect.sleep(CATCH_UP_DELAY)),
      Effect.andThen(findMissedTranscripts(projectsDir)),
      Effect.flatMap(
        Effect.forEach(
          ({ filePath }) =>
            // Uses half a core
            Effect.timed(syncSafely({ ...home, filePath })).pipe(
              Effect.flatMap(([duration]) => Effect.sleep(Duration.min(duration, MAX_REST))),
            ),
          { discard: true },
        ),
      ),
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
    settings.syncClaudeSessions
      ? Effect.map(scanner.claudeHomes, (homes) => homes.filter(({ showChats }) => showChats))
      : Effect.succeed([]);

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
