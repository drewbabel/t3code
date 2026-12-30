// oxlint-disable effecttsgo/node-builtin-import -- synchronous digests of 4 KB while thousands of transcripts are read
import * as NodeCrypto from "node:crypto";

import type { AgentSessionImportSource } from "@t3tools/contracts/agentSessions";
import { CommandId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2DomainEvent,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Equal from "effect/Equal";
import * as Fiber from "effect/Fiber";
import * as FiberMap from "effect/FiberMap";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";

import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as ImportedHistory from "../orchestration-v2/importedHistory.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ThreadCommandExecutor from "../orchestration-v2/ThreadCommandExecutor.ts";
import * as TurnItemPositionStore from "../orchestration-v2/TurnItemPositionStore.ts";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as ProviderSessionRuntime from "../persistence/ProviderSessionRuntime.ts";
import * as ClaudeResetCredits from "../provider/claudeResetCredits.ts";
import { forkParked, withoutParentSpan } from "../serverActivation.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as AgentSessionImporter from "./AgentSessionImporter.ts";
import * as AgentSessionScanner from "./AgentSessionScanner.ts";
import * as ManagedProjectFolders from "./ManagedProjectFolders.ts";
import * as ProjectService from "./ProjectService.ts";

// Window loads first
const CATCH_UP_DELAY = "2 seconds";
const SEND_WAIT = "3 seconds";
const STAT_CONCURRENCY = 32;
const MAX_REST = Duration.seconds(5);
const HEAD_BLOCK_BYTES = 128 * 1024;
const BLOCK_BYTES = 1024 * 1024;
const MAX_RECORD_BYTES = 256 * 1024 * 1024;
const SHORT_RECORD_BYTES = 2 * 1024;
const TAIL_BYTES = 4 * 1024;
// About 10 MB
const MAX_KEPT_TURNS = 100_000;
const ACTIVE_THREAD_MS = Duration.toMillis("1 day");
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

const isSynced = (source: AgentSessionImportSource, identity: TranscriptIdentity) =>
  source.inTerminal !== undefined && isUnchanged(source, identity);

const newestFirst = (left: TranscriptIdentity, right: TranscriptIdentity) =>
  (right.mtimeMs ?? 0) - (left.mtimeMs ?? 0);

export const ClaudeSessionSync = Context.Reference<{
  readonly start: (threadId: ThreadId) => Effect.Effect<void>;
  // Gives up after SEND_WAIT
  readonly finish: (threadId: ThreadId) => Effect.Effect<void>;
}>("t3/project/ClaudeSessionSync", {
  defaultValue: () => ({ start: () => Effect.void, finish: () => Effect.void }),
});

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
  const running = yield* FiberMap.make<ThreadId>();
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
    if (isChat !== true || tailHash === undefined) return;
    const account = yield* findAccount(transcript, owner, now);
    if (account?.showChats === false) return;
    const providerInstanceId = account?.providerInstanceId ?? transcript.providerInstanceId;
    const thread = reader.finish({
      providerInstanceId,
      sessionId,
      mtimeMs: identity.mtimeMs ?? now,
    });
    if (thread === null) return;
    const folder = yield* findFolder(cwd, now);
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

  const readIdentity = (filePath: string) =>
    fileSystem.stat(filePath).pipe(
      Effect.map((stats) =>
        stats.type === "File" ? AgentSessionScanner.transcriptIdentity(filePath, stats) : null,
      ),
      Effect.orElseSucceed(() => null),
    );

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
    `.pipe(
      NodeSqliteClient.readOnly,
      Effect.map(([owner]) => (owner === undefined ? undefined : ThreadId.make(owner.threadId))),
    );

  const findCopies = (threadId: ThreadId, filePath: string) =>
    Effect.map(runtimes.find(threadId), (runtime) =>
      importedSources(Option.getOrUndefined(runtime)?.runtimePayload).filter(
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
    const identity = yield* readIdentity(filePath);
    if (identity === null) return true;
    const copies = yield* findCopies(threadId, filePath);
    const source = copies.findLast((copy) => copy.filePath === filePath) ?? copies.at(-1);
    if (source !== undefined && isSynced(source, identity)) return true;
    const { thread } = yield* orchestrator.getThreadRecords(threadId, []);
    const account = accounts.find(
      (entry) => entry.providerInstanceId === thread.providerInstanceId,
    );
    if (thread.deletedAt !== null || account?.showChats === false) return true;
    const changes = yield* readChanges(identity, source, now);
    // Its title is stale
    const isOlderCopy = copies.some(
      (copy) =>
        copy.filePath !== filePath &&
        String(copy.inode) !== String(identity.inode) &&
        (copy.mtimeMs ?? 0) >= (identity.mtimeMs ?? 0),
    );
    const read = isOlderCopy ? { ...changes, title: undefined, contextTokens: undefined } : changes;
    return yield* threadCommands.withLock(
      threadId,
      Effect.gen(function* () {
        const { thread } = yield* orchestrator.getThreadRecords(threadId, []);
        if (thread.deletedAt !== null) return true;
        if (!Equal.equals(yield* findCopies(threadId, filePath), copies)) return false;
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
    recordedThreadId?: ThreadId,
  ) {
    const { filePath } = transcript;
    const now = DateTime.toEpochMillis(yield* DateTime.now);
    const threadId = recordedThreadId ?? (yield* findOwner(path.basename(filePath, ".jsonl")));
    if (threadId !== undefined) {
      yield* Effect.repeat(syncChat(transcript, threadId, now), { until: (isDone) => isDone });
      return;
    }
    const identity = yield* readIdentity(filePath);
    if (identity !== null) yield* importTranscript(transcript, identity, now);
  });

  const syncSafely = (transcript: TranscriptFile, threadId?: ThreadId) =>
    syncTranscript(transcript, threadId).pipe(
      Effect.catch((cause) =>
        Effect.logWarning("Could not sync a Claude Code session", {
          filePath: transcript.filePath,
          cause,
        }),
      ),
    );

  const shownHomes = Effect.gen(function* () {
    const { syncClaudeSessions } = yield* settingsService.getSettings;
    return syncClaudeSessions
      ? (yield* scanner.claudeHomes).filter(({ showChats }) => showChats)
      : [];
  });

  const findTranscripts = Effect.fnUntraced(function* (
    home: AgentSessionScanner.ClaudeHome,
    only?: { readonly name: string; readonly folder: string | undefined },
  ) {
    const projectsPath = path.join(home.homePath, "projects");
    if (!(yield* fileSystem.exists(projectsPath))) return [];
    const projectsDir = yield* fileSystem.realPath(projectsPath);
    const directories =
      only?.folder === undefined ? yield* fileSystem.readDirectory(projectsDir) : [only.folder];
    const filePaths: Array<string> = [];
    for (const directory of directories) {
      const names =
        only === undefined
          ? yield* fileSystem
              .readDirectory(path.join(projectsDir, directory))
              .pipe(Effect.orElseSucceed((): ReadonlyArray<string> => []))
          : [only.name];
      for (const name of names) {
        if (TRANSCRIPT_PATH.test(name)) filePaths.push(path.join(projectsDir, directory, name));
      }
    }
    const found = yield* Effect.forEach(filePaths, readIdentity, { concurrency: STAT_CONCURRENCY });
    return found
      .flatMap((identity) => (identity === null ? [] : [{ ...home, ...identity }]))
      .sort(newestFirst);
  });

  const syncChanged = Effect.fn("ClaudeSessionSync.syncChanged")(function* () {
    const homes = yield* shownHomes;
    if (homes.length === 0) return;
    const recorded = new Map<
      string,
      { readonly threadId: ThreadId; readonly sources: ReadonlyArray<AgentSessionImportSource> }
    >();
    for (const { threadId, runtimePayload } of yield* runtimes.list()) {
      for (const source of importedSources(runtimePayload)) {
        const name = path.basename(source.filePath);
        const known = recorded.get(name);
        // Sessions can have copies
        if (known?.threadId === threadId) {
          recorded.set(name, { threadId, sources: [...known.sources, source] });
        } else if (known?.sources.some(({ tailHash }) => tailHash !== undefined) !== true) {
          recorded.set(name, { threadId, sources: [source] });
        }
      }
    }
    const [firstRun] = yield* sql<{ readonly at: string | null }>`
      SELECT MIN(requested_at) AS "at" FROM orchestration_v2_projection_runs
    `.pipe(NodeSqliteClient.readOnly);
    // T3 opened none earlier
    const firstRunMs = Date.parse(firstRun?.at ?? "");
    const found = yield* Effect.forEach(homes, (home) =>
      findTranscripts(home).pipe(
        Effect.tapError((cause) =>
          Effect.logWarning("Could not list Claude Code sessions", {
            homePath: home.homePath,
            cause,
          }),
        ),
        Effect.orElseSucceed(() => []),
      ),
    );
    const newest = found.flat().sort(newestFirst);
    const sessions = Map.groupBy(newest, ({ filePath }) => path.basename(filePath)).values();
    for (const transcript of [...sessions].flatMap((copies) => copies.reverse())) {
      const { filePath, homePath, mtimeMs } = transcript;
      const known = recorded.get(path.basename(filePath));
      const source = known?.sources.find((entry) => isUnchanged(entry, transcript));
      const isUnchecked = source?.inTerminal === undefined && (mtimeMs ?? 0) >= firstRunMs;
      if (source !== undefined && !isUnchecked) continue;
      // Settings may have changed
      const home = (yield* shownHomes).find((candidate) => candidate.homePath === homePath);
      if (home === undefined) continue;
      // Uses half a core
      const [duration] = yield* Effect.timed(syncSafely({ ...home, filePath }, known?.threadId));
      yield* Effect.sleep(Duration.min(duration, MAX_REST));
    }
  });

  const syncThread = Effect.fn("ClaudeSessionSync.syncThread")(function* (
    threadId: ThreadId,
    isSending: boolean,
  ) {
    if (!(yield* settingsService.getSettings).syncClaudeSessions) return;
    const [chat] = yield* sql<{
      readonly sessionId: string | null;
      readonly cwd: string | null;
      readonly runtimePayload: string | null;
    }>`
      SELECT json_extract(session.payload_json, '$.nativeThreadRef.nativeId') AS "sessionId",
        json_extract(host.payload_json, '$.cwd') AS "cwd",
        runtime.runtime_payload_json AS "runtimePayload"
      FROM orchestration_v2_projection_threads AS thread
      LEFT JOIN orchestration_v2_projection_provider_threads AS session
        ON session.provider_thread_id = thread.active_provider_thread_id
        AND session.thread_id = thread.thread_id
        AND session.driver = ${CLAUDE_DRIVER}
      LEFT JOIN orchestration_v2_projection_provider_sessions AS host
        ON host.provider_session_id = session.provider_session_id
      LEFT JOIN provider_session_runtime AS runtime ON runtime.thread_id = thread.thread_id
      WHERE thread.thread_id = ${threadId}
    `.pipe(NodeSqliteClient.readOnly);
    if (chat === undefined) return;
    const recorded = importedSources(Option.getOrNull(decodeJson(chat.runtimePayload))).filter(
      ({ provider }) => provider === "claudeAgent",
    );
    const changed = yield* Effect.filter(
      recorded,
      (source) =>
        Effect.map(
          readIdentity(source.filePath),
          (identity) => identity !== null && !isSynced(source, identity),
        ),
      { concurrency: STAT_CONCURRENCY },
    );
    const sessionId = chat.sessionId ?? "";
    const name = `${sessionId}.jsonl`;
    const copies = recorded.filter(({ filePath }) => path.basename(filePath) === name);
    // Claude's own folder name
    const folder = isSending ? undefined : chat.cwd?.replace(/[^a-zA-Z0-9]/g, "-");
    const isMissing =
      folder !== undefined &&
      !copies.some(({ filePath }) => path.basename(path.dirname(filePath)) === folder);
    const canSearch =
      TRANSCRIPT_PATH.test(name) &&
      (isSending || isMissing) &&
      (copies.length > 0 || (yield* findOwner(sessionId)) === threadId);
    if (changed.length === 0 && !canSearch) return;
    const wanted: Array<{ readonly name: string; readonly folder: string | undefined }> =
      changed.map(({ filePath }) => ({
        name: path.basename(filePath),
        folder: path.basename(path.dirname(filePath)),
      }));
    if (canSearch) wanted.push({ name, folder });
    const found = new Map<string, TranscriptFile & TranscriptIdentity>();
    for (const home of yield* shownHomes) {
      for (const only of wanted) {
        for (const transcript of yield* findTranscripts(home, only)) {
          if (recorded.some((source) => isSynced(source, transcript))) continue;
          found.set(transcript.filePath, transcript);
        }
      }
    }
    // Copies follow in time
    for (const transcript of [...found.values()].sort(newestFirst).reverse()) {
      yield* syncSafely(transcript, threadId);
    }
  });

  const run = (threadId: ThreadId, isSending: boolean) =>
    FiberMap.run(
      running,
      threadId,
      syncThread(threadId, isSending).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("Could not sync a Claude Code session", { threadId, cause }),
        ),
        withoutParentSpan,
      ),
      { onlyIfMissing: true },
    );

  const start = (threadId: ThreadId) => Effect.asVoid(run(threadId, false));

  const waitForRun = Effect.fnUntraced(function* (threadId: ThreadId) {
    const fiber = Option.getOrUndefined(yield* FiberMap.get(running, threadId));
    if (fiber !== undefined) yield* Fiber.await(fiber);
  });

  const finish = Effect.fn("ClaudeSessionSync.finish")(function* (threadId: ThreadId) {
    // Started before this send
    const result = yield* waitForRun(threadId).pipe(
      Effect.andThen(run(threadId, true)),
      Effect.andThen(waitForRun(threadId)),
      Effect.timeoutOption(SEND_WAIT),
    );
    if (Option.isNone(result)) {
      yield* Effect.logWarning("Sent before the Claude Code session was synced", { threadId });
    }
  });

  return { finish, start, syncChanged: syncChanged(), syncThread, syncTranscript };
});

export const layer = Layer.effect(
  ClaudeSessionSync,
  Effect.gen(function* () {
    const { finish, start, syncChanged } = yield* make;
    yield* forkParked(
      Effect.sleep(CATCH_UP_DELAY).pipe(
        Effect.andThen(syncChanged),
        Effect.catchCause((cause) =>
          Effect.logWarning("Claude Code session sync stopped", { cause }),
        ),
      ),
    );
    return { finish, start };
  }),
).pipe(Layer.provide(TurnItemPositionStore.layer));
