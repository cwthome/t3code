import {
  DEFAULT_MODEL,
  DEFAULT_MODEL_BY_PROVIDER,
  DEFAULT_PROVIDER_INTERACTION_MODE,
  DEFAULT_RUNTIME_MODE,
  isRuntimeModeAbove,
  AgentSessionImportProjectChangedError,
  AgentSessionImportProjectNotFoundError,
  AgentSessionScanError,
  AGENT_SESSION_TERMINAL_RUN_PREFIX,
  isAgentSessionTerminalRunId,
  agentSessionSourceDriver,
  AgentSessionSource,
  EventId,
  MessageId,
  ProjectId,
  RunId,
  ThreadId,
  TurnItemId,
  type AgentSessionImportInput,
  type AgentSessionImportResult,
  type OrchestrationV2AppThread,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2Run,
  type OrchestrationV2TurnItem,
} from "@t3tools/contracts";
import { normalizeProjectPathForComparison } from "@t3tools/shared/path";
import { resolveProjectSettings } from "@t3tools/shared/projectSettings";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";

import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadCommandExecutor from "../orchestration-v2/ThreadCommandExecutor.ts";
import { isActiveRun } from "../orchestration-v2/ThreadManagementService.ts";
import * as ProviderSessionRuntime from "../persistence/ProviderSessionRuntime.ts";
import { forkParked } from "../serverActivation.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as AgentSessionScanner from "./AgentSessionScanner.ts";
import * as ProjectService from "./ProjectService.ts";

const isProjectionStoreThreadNotFoundError = Schema.is(
  ProjectionStore.ProjectionStoreThreadNotFoundError,
);

const importedTranscriptsOf = (runtime: { readonly runtimePayload: unknown }) =>
  AgentSessionScanner.decodeImportedTranscriptPayload(runtime.runtimePayload).pipe(
    Option.flatMapNullishOr((payload) => payload.importedTranscripts),
    Option.getOrElse(() => []),
  );

const IMPORT_EVENT_PREFIX = "agent-session-import:v2";
const CLAUDE_SESSION_ID_PATTERN =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

class AgentSessionUnresumableSessionError extends Schema.TaggedError<AgentSessionUnresumableSessionError>()(
  "AgentSessionUnresumableSessionError",
  {
    source: AgentSessionSource,
    providerSessionId: Schema.String,
  },
) {
  override get message(): string {
    return `Session '${this.providerSessionId}' from '${this.source}' cannot be resumed.`;
  }
}

class AgentSessionThreadProjectConflictError extends Schema.TaggedError<AgentSessionThreadProjectConflictError>()(
  "AgentSessionThreadProjectConflictError",
  {
    threadId: ThreadId,
    expectedProjectId: ProjectId,
    actualProjectId: ProjectId,
  },
) {
  override get message(): string {
    return `Imported thread '${this.threadId}' belongs to project '${this.actualProjectId}', not '${this.expectedProjectId}'.`;
  }
}

class AgentSessionThreadModifiedError extends Schema.TaggedError<AgentSessionThreadModifiedError>()(
  "AgentSessionThreadModifiedError",
  { threadId: ThreadId },
) {
  override get message(): string {
    return `Imported thread '${this.threadId}' already contains non-imported activity.`;
  }
}

// ACP imports read the history while holding the session-mutation lock, and an agent can
// leave session/resume or initialize unanswered. Longer than session/load's own deadline.
const NATIVE_HISTORY_READ_TIMEOUT = "2 minutes";

/**
 * Whether a thread bound to a native session still lacks its native history.
 * Once a turn has run, the native session also holds that turn's messages, so
 * its history can no longer be imported as run-less items.
 */
export function isNativeHistoryPending(input: {
  readonly historyOrigin: OrchestrationV2AppThread["historyOrigin"];
  readonly hasRun: boolean;
}): boolean {
  return input.historyOrigin !== "v1_import" && !input.hasRun;
}

function dateTime(value: string): DateTime.Utc {
  return DateTime.makeUnsafe(value);
}

type HistoryMessage = Omit<AgentSessionScanner.AgentSessionThreadMessage, "role"> & {
  readonly role: AgentSessionScanner.AgentSessionThreadMessage["role"] | "reasoning";
};

function messageEvents(input: {
  readonly threadId: ThreadId;
  readonly index: number;
  readonly message: HistoryMessage;
  /** Turns continued outside T3 Code after a turn here; their run places them after it. */
  readonly runId?: RunId;
}): ReadonlyArray<OrchestrationV2DomainEvent> {
  const runId = input.runId ?? null;
  const ordinal = input.index + 1;
  const suffix = String(input.index).padStart(6, "0");
  const messageId = importedMessageId(input.threadId, input.index);
  const turnItemId = TurnItemId.make(
    `${IMPORT_EVENT_PREFIX}:turn-item:${input.threadId}:${suffix}`,
  );
  const at = dateTime(input.message.createdAt);
  const common = {
    id: turnItemId,
    threadId: input.threadId,
    runId,
    nodeId: null,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    ordinal,
    status: "completed" as const,
    title: null,
    startedAt: at,
    completedAt: at,
    updatedAt: at,
  };
  const turnItemEvent = (payload: OrchestrationV2TurnItem): OrchestrationV2DomainEvent => ({
    id: EventId.make(turnItemId),
    type: "turn-item.updated",
    threadId: input.threadId,
    occurredAt: at,
    payload,
  });
  if (input.message.role === "reasoning") {
    return [
      turnItemEvent({ ...common, type: "reasoning", text: input.message.text, streaming: false }),
    ];
  }
  const message: OrchestrationV2ConversationMessage = {
    createdBy: input.message.role === "user" ? "user" : "agent",
    creationSource: "server",
    id: messageId,
    threadId: input.threadId,
    runId,
    nodeId: null,
    role: input.message.role,
    text: input.message.text,
    attachments: [],
    streaming: false,
    createdAt: at,
    updatedAt: at,
  };
  const turnItem: OrchestrationV2TurnItem =
    input.message.role === "user"
      ? {
          ...common,
          createdBy: "user",
          creationSource: "server",
          type: "user_message",
          messageId,
          inputIntent: "turn_start",
          text: input.message.text,
          attachments: [],
        }
      : {
          ...common,
          type: "assistant_message",
          messageId,
          text: input.message.text,
          streaming: false,
        };
  return [
    {
      id: EventId.make(`${IMPORT_EVENT_PREFIX}:message:${input.threadId}:${suffix}`),
      type: "message.updated",
      threadId: input.threadId,
      occurredAt: at,
      payload: message,
    },
    turnItemEvent(turnItem),
  ];
}

function importedMessageId(threadId: ThreadId, index: number) {
  return MessageId.make(`${threadId}:${String(index).padStart(6, "0")}`);
}

const isImportedMessageId = (threadId: ThreadId, messageId: string) =>
  messageId.startsWith(`${threadId}:`) && /^\d{6}$/.test(messageId.slice(threadId.length + 1));

/**
 * Events for messages a session gained in its own terminal. Once the thread has runs, every turn
 * becomes a run after them: run-less items sort before every run, so they would show too early.
 * `openRun` is the run kept running for a terminal turn still going; its messages join it. With
 * `live`, the latest turn stays running so clients show the agent working.
 */
function terminalTurnEvents(input: {
  readonly thread: OrchestrationV2AppThread;
  readonly firstIndex: number;
  readonly messages: ReadonlyArray<HistoryMessage>;
  readonly runs: ReadonlyArray<OrchestrationV2Run>;
  readonly openRun: OrchestrationV2Run | undefined;
  readonly live: boolean;
  /** The session's process exited mid-turn. */
  readonly abandoned: boolean;
  readonly now: DateTime.Utc;
}): ReadonlyArray<OrchestrationV2DomainEvent> {
  const threadId = input.thread.id;
  const events: Array<OrchestrationV2DomainEvent> = [];
  const runEvent = (run: OrchestrationV2Run): OrchestrationV2DomainEvent => ({
    id: EventId.make(`${run.id}:${run.status}`),
    type: "run.updated",
    threadId,
    occurredAt: run.completedAt ?? run.startedAt ?? input.now,
    payload: run,
  });
  let index = input.firstIndex;
  let rest = input.messages;
  if (input.openRun !== undefined) {
    const nextPrompt = rest.findIndex((message) => message.role === "user");
    const own = nextPrompt === -1 ? rest : rest.slice(0, nextPrompt);
    for (const message of own) {
      events.push(...messageEvents({ threadId, index: index++, message, runId: input.openRun.id }));
    }
    rest = rest.slice(own.length);
    if (rest.length > 0 || !input.live) {
      const status = rest.length === 0 && input.abandoned ? "interrupted" : "completed";
      events.push(runEvent({ ...input.openRun, status, completedAt: input.now }));
    }
  }
  const turns: Array<Array<HistoryMessage>> = [];
  for (const message of rest) {
    if (message.role === "user" || turns.length === 0) turns.push([]);
    turns.at(-1)!.push(message);
  }
  let ordinal = Math.max(0, ...input.runs.map((run) => run.ordinal)) + 1;
  for (const [turnIndex, turn] of turns.entries()) {
    const running = input.live && turnIndex === turns.length - 1 && turn[0]!.role === "user";
    if (input.runs.length === 0 && !running) {
      for (const message of turn)
        events.push(...messageEvents({ threadId, index: index++, message }));
      continue;
    }
    const startedAt = dateTime(turn[0]!.createdAt);
    const runId = RunId.make(`${AGENT_SESSION_TERMINAL_RUN_PREFIX}${threadId}:${index}`);
    // Clients list running work only among active threads, as a turn started here unsettles one.
    if (running && input.thread.settledOverride !== null) {
      events.push({
        id: EventId.make(`${runId}:unsettled`),
        type: "thread.unsettled",
        threadId,
        occurredAt: input.now,
        payload: {
          ...input.thread,
          settledOverride: null,
          settledAt: null,
          unsettledAt:
            input.thread.settledOverride === "active"
              ? (input.thread.unsettledAt ?? null)
              : input.now,
          updatedAt: input.now,
        },
      });
    }
    events.push(
      runEvent({
        id: runId,
        threadId,
        ordinal: ordinal++,
        providerInstanceId: input.thread.providerInstanceId,
        modelSelection: input.thread.modelSelection,
        providerThreadId: null,
        userMessageId: importedMessageId(threadId, index),
        rootNodeId: null,
        activeAttemptId: null,
        status: running ? "running" : "completed",
        requestedAt: startedAt,
        startedAt,
        completedAt: running ? null : dateTime(turn.at(-1)!.createdAt),
        checkpointId: null,
        contextHandoffId: null,
      }),
    );
    for (const message of turn) {
      events.push(...messageEvents({ threadId, index: index++, message, runId }));
    }
  }
  return events;
}

type HistoryText = { readonly role: string; readonly text: string };

/**
 * Index of the first message in `next` that the thread does not hold yet, or null when the
 * thread's messages do not lead into `next`. A windowed import keeps the transcript's first
 * message and its newest ones, so after the window slides the stored tail must end inside it.
 */
export function importedHistoryContinuation(
  stored: ReadonlyArray<HistoryText>,
  next: ReadonlyArray<HistoryText>,
  windowed: boolean,
): number | null {
  const same = (left: HistoryText, right: HistoryText) =>
    left.role === right.role && left.text === right.text;
  if (stored.length === 0 || next.length === 0 || !same(stored[0]!, next[0]!)) return null;
  if (!windowed) {
    return stored.length <= next.length &&
      stored.every((message, index) => same(message, next[index]!))
      ? stored.length
      : null;
  }
  if (stored.length === 1) return 1;
  // An empty overlap would match anywhere, so the stored tail must reach past the first message.
  for (let end = next.length; end > 1; end--) {
    const overlap = Math.min(end - 1, stored.length - 1);
    if (
      Array.from({ length: overlap }).every((_, offset) =>
        same(stored[stored.length - overlap + offset]!, next[end - overlap + offset]!),
      )
    ) {
      return end;
    }
  }
  return null;
}

/**
 * Index in `next` where its own terminal picked the session up again after the thread's latest
 * prompt. An imported prompt and its replies hold the transcript's text, so that tail is matched
 * exactly. A prompt sent here can be wrapped with context in the transcript and its replies worded
 * differently, so they are skipped up to the next prompt. Null when the prompt is not there.
 */
export function continuationAfterHandback(
  stored: ReadonlyArray<HistoryText & { readonly imported: boolean }>,
  next: ReadonlyArray<HistoryText>,
): number | null {
  const lastPrompt = stored.findLastIndex((message) => message.role === "user");
  if (lastPrompt === -1) return null;
  if (stored[lastPrompt]!.imported) {
    const tail = stored.slice(lastPrompt);
    for (let at = next.length - tail.length; at >= 0; at--) {
      if (
        tail.every(
          (message, offset) =>
            message.role === next[at + offset]!.role && message.text === next[at + offset]!.text,
        )
      ) {
        return at + tail.length;
      }
    }
    return null;
  }
  const promptText = stored[lastPrompt]!.text.trim();
  if (!promptText) return null;
  const anchor = next.findLastIndex(
    (message) => message.role === "user" && message.text.includes(promptText),
  );
  if (anchor === -1) return null;
  const start = next.findIndex((message, index) => index > anchor && message.role === "user");
  return start === -1 ? next.length : start;
}

const make = Effect.gen(function* () {
  const scanner = yield* AgentSessionScanner.AgentSessionScanner;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const projects = yield* ProjectService.ProjectService;
  const eventSink = yield* EventSink.EventSinkV2;
  const idAllocator = yield* IdAllocator.IdAllocatorV2;
  const runtimes = yield* ProviderSessionRuntime.ProviderSessionRuntimeRepository;
  const registry = yield* ProviderAdapterRegistry.ProviderAdapterRegistryV2;
  const threadCommands = yield* ThreadCommandExecutor.ThreadCommandExecutor;
  const settingsService = yield* ServerSettings.ServerSettingsService;
  const ceiling = settingsService.managedPolicy?.limits?.maxRuntimeMode;
  // The auto-sync worker and manual imports would otherwise race to create the same threads.
  const importLock = yield* Semaphore.make(1);
  // Terminal turns shown as running, by thread, with the transcript their process holds.
  const openTerminalTurns = new Map<ThreadId, string>();
  const terminalTurnState = Effect.fn("AgentSessionImporter.terminalTurnState")(function* (
    thread: AgentSessionScanner.AgentSessionThread,
    filePath: string,
  ) {
    if (thread.inProgress !== true) return { live: false, abandoned: false };
    const held = yield* scanner.isOpenInOmp(filePath);
    return { live: held, abandoned: !held };
  });
  const trackTerminalTurn = Effect.fn("AgentSessionImporter.trackTerminalTurn")(function* (
    threadId: ThreadId,
    filePath: string,
    live: boolean,
    closedRun: boolean,
  ) {
    if (live) openTerminalTurns.set(threadId, filePath);
    else openTerminalTurns.delete(threadId);
    // A message sent here while the terminal turn ran waits in the queue behind it.
    if (closedRun) {
      yield* orchestrator.resumeQueuedRuns.pipe(
        Effect.catch((cause) => Effect.logWarning("Could not start queued runs", { cause })),
      );
    }
  });
  /** Ends a terminal turn whose process exited without writing more. */
  const closeAbandonedTerminalTurn = Effect.fn("AgentSessionImporter.closeAbandonedTerminalTurn")(
    function* (threadId: ThreadId, filePath: string) {
      if (yield* scanner.isOpenInOmp(filePath)) return;
      const closed = yield* threadCommands.withLock(
        threadId,
        Effect.gen(function* () {
          const { runs } = yield* orchestrator.getThreadRecords(threadId, ["runs"]);
          const openRun = runs.find(
            (run) => run.status === "running" && isAgentSessionTerminalRunId(run.id),
          );
          if (openRun === undefined) return false;
          const completedAt = yield* DateTime.now;
          yield* eventSink.write({
            events: [
              {
                id: EventId.make(`${openRun.id}:interrupted`),
                type: "run.updated",
                threadId,
                occurredAt: completedAt,
                payload: { ...openRun, status: "interrupted", completedAt },
              },
            ],
          });
          return true;
        }),
      );
      yield* trackTerminalTurn(threadId, filePath, false, closed);
    },
  );
  // Every import reads each imported thread's project; threads keep their project, and a stale
  // entry only makes an import re-check or skip that thread.
  const projectByThread = new Map<ThreadId, ProjectId | null>();
  const threadProject = (threadId: ThreadId) => {
    const known = projectByThread.get(threadId);
    if (known !== undefined) return Effect.succeed(known);
    return orchestrator.getThreadRecords(threadId, []).pipe(
      Effect.map(({ thread }): ProjectId | null => thread.projectId),
      Effect.catch((cause) =>
        isProjectionStoreThreadNotFoundError(cause.cause)
          ? Effect.succeed(null)
          : Effect.fail(new AgentSessionScanError({ operation: "read-projects", cause })),
      ),
      Effect.tap((projectId) => Effect.sync(() => projectByThread.set(threadId, projectId))),
    );
  };
  const listRuntimes = runtimes
    .list()
    .pipe(
      Effect.mapError((cause) => new AgentSessionScanError({ operation: "read-projects", cause })),
    );
  const importRecentAgentThreads = Effect.fn("importRecentAgentThreadsV2")(function* (
    input: AgentSessionImportInput,
    // Auto-sync finds sessions started since its last pass, so they join the active list; a first
    // import brings up to a month of history and stays settled.
    newThreadsActive = false,
  ) {
    const project = yield* projects.getById(input.projectId).pipe(
      Effect.mapError((cause) => new AgentSessionScanError({ operation: "read-projects", cause })),
      Effect.flatMap(
        Option.match({
          onNone: () =>
            Effect.fail(new AgentSessionImportProjectNotFoundError({ projectId: input.projectId })),
          onSome: Effect.succeed,
        }),
      ),
    );
    if (
      input.expectedWorkspaceRoot !== undefined &&
      normalizeProjectPathForComparison(project.workspaceRoot) !==
        normalizeProjectPathForComparison(input.expectedWorkspaceRoot)
    ) {
      return yield* new AgentSessionImportProjectChangedError({ projectId: input.projectId });
    }
    // Imports run in full access, except under a policy ceiling: then in the project's default,
    // which the policy keeps under it, so imported threads never sit above the ceiling.
    const runtimeMode =
      ceiling === undefined
        ? DEFAULT_RUNTIME_MODE
        : yield* settingsService.getSettings.pipe(
            Effect.mapError(
              (cause) => new AgentSessionScanError({ operation: "read-settings", cause }),
            ),
            Effect.map((settings) => {
              const mode = resolveProjectSettings(settings, input.projectId, project).settings
                .defaultRuntimeMode;
              return isRuntimeModeAbove(mode, ceiling) ? ceiling : mode;
            }),
          );
    const runtimeRows = yield* listRuntimes;
    // The thread's project owns its transcripts: a linked worktree import records the worktree as cwd.
    const completedSources = (yield* Effect.forEach(runtimeRows, (runtime) => {
      const imported = importedTranscriptsOf(runtime);
      if (imported.length === 0) return Effect.succeed([]);
      return Effect.map(threadProject(runtime.threadId), (projectId) =>
        projectId === input.projectId ? imported : [],
      );
    })).flat();
    const outcomes = scanner.recentThreads(project.workspaceRoot, completedSources);
    const importedThreadIds = new Set<ThreadId>();
    let importedCount = 0;
    let skippedCount = 0;

    yield* Stream.runForEach(outcomes, (outcome) =>
      Effect.gen(function* () {
        if (outcome._tag === "Skipped") {
          skippedCount += 1;
          return;
        }
        const source = outcome.source;
        const threadId = ThreadId.make(
          `import:${source.providerInstanceId}:${source.providerSessionId}`,
        );
        if (outcome._tag === "AlreadyImported") {
          importedThreadIds.add(threadId);
          const openFile = openTerminalTurns.get(threadId);
          if (openFile !== undefined) {
            yield* closeAbandonedTerminalTurn(threadId, openFile).pipe(
              Effect.catch((cause) =>
                Effect.logWarning("Could not close a terminal turn", { threadId, cause }),
              ),
            );
          }
          return;
        }
        if (outcome._tag === "Duplicate") {
          if (importedThreadIds.has(threadId)) {
            yield* runtimes.recordImportedTranscript({ threadId, source }).pipe(Effect.ignore);
          }
          return;
        }

        const imported = yield* Effect.gen(function* () {
          const thread = outcome.thread;
          if (
            thread.source === "claudeAgent" &&
            !CLAUDE_SESSION_ID_PATTERN.test(thread.providerSessionId)
          ) {
            return yield* new AgentSessionUnresumableSessionError({
              source: thread.source,
              providerSessionId: thread.providerSessionId,
            });
          }
          const driver = agentSessionSourceDriver(thread.source);
          // Pi resumes by session file path; its session UUID only names the thread.
          const nativeThreadId =
            thread.source === "pi" ? source.filePath : thread.providerSessionId;
          const persistRuntime = runtimes.upsert(
            {
              threadId,
              providerName: driver,
              providerInstanceId: thread.providerInstanceId,
              adapterKey: driver,
              runtimeMode,
              status: "stopped",
              lastSeenAt: thread.updatedAt,
              resumeCursor:
                thread.source === "claudeAgent"
                  ? { threadId, resume: thread.providerSessionId }
                  : { threadId: nativeThreadId },
              runtimePayload: { cwd: outcome.worktree?.path ?? project.workspaceRoot },
            },
            { onConflict: "ignore" },
          );
          const existing = yield* Effect.option(
            orchestrator.getThreadRecords(threadId, ["messages", "runs"]),
          );
          if (Option.isSome(existing)) {
            if (existing.value.thread.projectId !== input.projectId) {
              return yield* new AgentSessionThreadProjectConflictError({
                threadId,
                expectedProjectId: input.projectId,
                actualProjectId: existing.value.thread.projectId,
              });
            }
            if (existing.value.thread.historyOrigin !== "v1_import") {
              return yield* new AgentSessionThreadModifiedError({ threadId });
            }
            // The transcript may have grown since the import, as when the session continued in a
            // terminal, also after turns ran here: append what it gained, and record it only once
            // the thread holds it all.
            const stored = existing.value.messages;
            const runs = existing.value.runs;
            const openRun = runs.find(
              (run) => run.status === "running" && isAgentSessionTerminalRunId(run.id),
            );
            // A prompt queued here behind the terminal turn is not in the transcript yet.
            const queued = new Set(
              runs.flatMap((run) => (run.status === "queued" ? [run.id] : [])),
            );
            const start =
              runs.length > 0
                ? continuationAfterHandback(
                    stored.flatMap((message) =>
                      message.runId !== null && queued.has(message.runId)
                        ? []
                        : [{ ...message, imported: isImportedMessageId(threadId, message.id) }],
                    ),
                    thread.messages,
                  )
                : importedHistoryContinuation(
                    stored,
                    thread.messages,
                    thread.omittedMessageCount > 0,
                  );
            if (start === null) return false;
            const added = thread.messages.slice(start);
            const { live, abandoned } = yield* terminalTurnState(thread, source.filePath);
            const turnInput = {
              firstIndex: stored.length,
              messages: added,
              runs,
              openRun,
              live,
              abandoned,
              now: yield* DateTime.now,
            };
            const events = terminalTurnEvents({ ...turnInput, thread: existing.value.thread });
            if (events.length > 0) {
              const appended = yield* threadCommands.withLock(
                threadId,
                Effect.gen(function* () {
                  const current = yield* orchestrator.getThreadRecords(threadId, [
                    "messages",
                    "runs",
                  ]);
                  // A turn running here writes to the transcript too, so its tail is not history
                  // yet; a turn or message added since the read moved the anchor.
                  if (
                    current.messages.length !== stored.length ||
                    current.runs.length !== runs.length ||
                    current.runs.some(
                      (run) => isActiveRun(run) && !isAgentSessionTerminalRunId(run.id),
                    )
                  ) {
                    return false;
                  }
                  // Built again from the locked thread so an unsettle keeps edits made meanwhile.
                  yield* eventSink.write({
                    events: terminalTurnEvents({ ...turnInput, thread: current.thread }),
                  });
                  return true;
                }),
              );
              if (!appended) return false;
              yield* trackTerminalTurn(
                threadId,
                source.filePath,
                live,
                openRun !== undefined &&
                  events.some(
                    (event) => event.type === "run.updated" && event.payload.id === openRun.id,
                  ),
              );
            }
            yield* persistRuntime;
            yield* runtimes.recordImportedTranscript({ threadId, source });
            importedThreadIds.add(threadId);
            return added.length > 0 ? true : null;
          }

          const model = thread.model ?? DEFAULT_MODEL_BY_PROVIDER[driver] ?? DEFAULT_MODEL;
          const providerThreadId = idAllocator.derive.providerThread({
            driver,
            providerInstanceId: thread.providerInstanceId,
            nativeThreadId,
          });
          const createdAt = dateTime(thread.createdAt);
          const updatedAt = dateTime(thread.updatedAt);
          const { live: newLive } = yield* terminalTurnState(thread, source.filePath);
          const appThread: OrchestrationV2AppThread = {
            createdBy: "system",
            creationSource: "server",
            id: threadId,
            projectId: input.projectId,
            title: thread.title.trim() === "" ? "Untitled thread" : thread.title,
            providerInstanceId: thread.providerInstanceId,
            modelSelection: { instanceId: thread.providerInstanceId, model },
            runtimeMode,
            interactionMode: DEFAULT_PROVIDER_INTERACTION_MODE,
            branch: outcome.worktree?.branch ?? null,
            worktreePath: outcome.worktree?.path ?? null,
            linkedPullRequest: null,
            branchPullRequest: null,
            activeProviderThreadId: providerThreadId,
            historyOrigin: "v1_import",
            lineage: {
              parentThreadId: null,
              relationshipToParent: null,
              rootThreadId: threadId,
            },
            forkedFrom: null,
            createdAt,
            updatedAt,
            archivedAt: null,
            settledOverride: newThreadsActive ? null : "settled",
            settledAt: newThreadsActive ? null : updatedAt,
            unsettledAt: newThreadsActive ? updatedAt : null,
            snoozedUntil: null,
            snoozedAt: null,
            pinnedAt: null,
            pinOrderKey: null,
            activeOrderKey: null,
            lastVisitedAt: null,
            deletedAt: null,
          };
          const providerThread: OrchestrationV2ProviderThread = {
            id: providerThreadId,
            driver,
            providerInstanceId: thread.providerInstanceId,
            providerSessionId: null,
            appThreadId: threadId,
            ownerNodeId: null,
            nativeThreadRef: {
              driver,
              nativeId: nativeThreadId,
              strength: "strong",
            },
            // Matches threads imported through ACP session management.
            ...(thread.source === "omp" ? { nativeMetadata: { itemIdentityVersion: 2 } } : {}),
            nativeConversationHeadRef: null,
            status: "idle",
            firstRunOrdinal: null,
            lastRunOrdinal: null,
            handoffIds: [],
            forkedFrom: null,
            pendingBackgroundTasks: [],
            createdAt,
            updatedAt,
          };

          const committed = yield* eventSink.write({
            unlessNativeThreadOwned: providerThread,
            events: [
              {
                id: EventId.make(`${IMPORT_EVENT_PREFIX}:thread:${threadId}:created`),
                type: "thread.created",
                threadId,
                providerInstanceId: thread.providerInstanceId,
                occurredAt: createdAt,
                payload: appThread,
              },
              ...(thread.omittedMessageCount > 0
                ? [
                    {
                      id: EventId.make(`${IMPORT_EVENT_PREFIX}:history-truncated:${threadId}`),
                      type: "turn-item.updated" as const,
                      threadId,
                      occurredAt: createdAt,
                      payload: {
                        id: TurnItemId.make(`${IMPORT_EVENT_PREFIX}:history-truncated:${threadId}`),
                        threadId,
                        runId: null,
                        nodeId: null,
                        providerThreadId: null,
                        providerTurnId: null,
                        nativeItemRef: null,
                        parentItemId: null,
                        ordinal: 0,
                        status: "completed" as const,
                        title: null,
                        startedAt: createdAt,
                        completedAt: createdAt,
                        updatedAt: createdAt,
                        type: "system_notice" as const,
                        message: `${thread.omittedMessageCount} earlier ${thread.omittedMessageCount === 1 ? "message was" : "messages were"} not imported. This thread keeps the first user message and the most recent history. The original session transcript is unchanged.`,
                      },
                    },
                  ]
                : []),
              ...terminalTurnEvents({
                thread: appThread,
                firstIndex: 0,
                messages: thread.messages,
                runs: [],
                openRun: undefined,
                live: newLive,
                abandoned: false,
                now: updatedAt,
              }),
              {
                id: EventId.make(`${IMPORT_EVENT_PREFIX}:provider-thread:${providerThreadId}`),
                type: "provider-thread.updated",
                threadId,
                driver,
                providerInstanceId: thread.providerInstanceId,
                occurredAt: updatedAt,
                payload: providerThread,
              },
            ],
          });
          if (committed.length === 0) return null;
          yield* persistRuntime;
          yield* runtimes.recordImportedTranscript({ threadId, source });
          if (newLive) yield* trackTerminalTurn(threadId, source.filePath, true, false);
          return true;
        }).pipe(
          Effect.catch((cause) =>
            Effect.logWarning("Could not import an agent session", {
              provider: outcome.thread.source,
              sessionId: outcome.thread.providerSessionId,
              cause,
            }).pipe(Effect.as(false)),
          ),
        );
        if (imported === true) {
          importedThreadIds.add(threadId);
          importedCount += 1;
        } else if (imported === false) {
          skippedCount += 1;
        }
      }),
    );

    return { importedCount, skippedCount } satisfies AgentSessionImportResult;
  }, importLock.withPermits(1));

  /**
   * Loading a native session replays its history only into the adapter's own
   * snapshot, so copy that snapshot into the thread as run-less history. The
   * `v1_import` origin keeps it in forks and marks the import done, so a call
   * after a failed read repairs the thread and any later call does nothing.
   */
  const importNativeHistory = Effect.fn("importNativeHistoryV2")(function* (input: {
    readonly threadId: ThreadId;
    readonly workspaceRoot: string;
  }) {
    const pendingThread = Effect.map(
      orchestrator.getThreadRecords(input.threadId, ["providerThreads", "runs"]),
      (records) =>
        isNativeHistoryPending({
          historyOrigin: records.thread.historyOrigin,
          hasRun: records.runs.length > 0,
        })
          ? records
          : null,
    );
    // Thread commands write whole thread rows, so hold their lock from the
    // re-read through the write to keep both this marker and their changes.
    const commit = (messages: ReadonlyArray<HistoryMessage>) =>
      threadCommands.withLock(
        input.threadId,
        Effect.gen(function* () {
          const current = yield* pendingThread;
          if (current === null) return 0;
          yield* eventSink.write({
            events: [
              ...messages.flatMap((message, index) =>
                messageEvents({ threadId: input.threadId, index, message }),
              ),
              {
                id: EventId.make(`${IMPORT_EVENT_PREFIX}:thread:${input.threadId}:native-history`),
                type: "thread.metadata-updated",
                threadId: input.threadId,
                providerInstanceId: current.thread.providerInstanceId,
                occurredAt: yield* DateTime.now,
                payload: { ...current.thread, historyOrigin: "v1_import" },
              },
            ],
          });
          return messages.length;
        }),
      );
    const records = yield* pendingThread;
    if (records === null) return 0;
    const { thread, providerThreads } = records;
    const providerThread = providerThreads.find(
      (candidate) => candidate.appThreadId === input.threadId && candidate.nativeThreadRef !== null,
    );
    const nativeThreadId = providerThread?.nativeThreadRef?.nativeId;
    if (providerThread === undefined || nativeThreadId == null) return 0;
    const providerSessionId = yield* idAllocator.allocate.providerSession({
      providerInstanceId: providerThread.providerInstanceId,
      threadId: input.threadId,
    });
    // The registry admits this open against sign-in changes, like any other open.
    const adapter = yield* registry.get(thread.modelSelection.instanceId);
    const snapshot = yield* adapter
      .openSession({
        threadId: input.threadId,
        providerSessionId,
        modelSelection: thread.modelSelection,
        runtimePolicy: {
          runtimeMode: thread.runtimeMode,
          interactionMode: thread.interactionMode,
          cwd: thread.worktreePath ?? input.workspaceRoot,
        },
        initialNativeThreadId: nativeThreadId,
        ...(providerThread.nativeMetadata?.itemIdentityVersion === undefined
          ? {}
          : {
              initialProviderItemIdentityVersion: providerThread.nativeMetadata.itemIdentityVersion,
            }),
      })
      .pipe(
        Effect.flatMap((session) => session.readThreadSnapshot({ providerThread })),
        Effect.timeout(NATIVE_HISTORY_READ_TIMEOUT),
        Effect.scoped,
      );
    const reasoningIds = new Set(snapshot.reasoningMessageIds);
    const messages = snapshot.messages.flatMap((message) =>
      (message.role === "user" || message.role === "assistant") && message.text.trim() !== ""
        ? [
            {
              role: reasoningIds.has(message.id) ? ("reasoning" as const) : message.role,
              text: message.text,
              createdAt: DateTime.formatIso(message.createdAt),
            },
          ]
        : [],
    );
    // Loading the session can take a while, and the thread is usable meanwhile.
    return yield* commit(messages);
  });

  /** Re-imports every project that already holds imported sessions. */
  const syncImportedProjects = Effect.fn("AgentSessionImporter.syncImportedProjects")(function* () {
    const projectIds = new Set<ProjectId>();
    for (const runtime of yield* listRuntimes) {
      if (importedTranscriptsOf(runtime).length === 0) continue;
      const projectId = yield* threadProject(runtime.threadId);
      if (projectId !== null) projectIds.add(projectId);
    }
    for (const projectId of projectIds) {
      yield* importRecentAgentThreads({ projectId }, true).pipe(
        Effect.catch((cause) =>
          Effect.logWarning("Could not sync agent sessions", { projectId, cause }),
        ),
      );
    }
  });

  return {
    importRecentAgentThreads,
    importNativeHistory,
    syncImportedProjects,
    /** Terminal turns shown as running, which a sync must close even if no file changed. */
    openTerminalTurnCount: Effect.sync(() => openTerminalTurns.size),
  };
});

type AgentSessionImporterShape = Effect.Success<typeof make>;

export class AgentSessionImporter extends Context.Service<
  AgentSessionImporter,
  AgentSessionImporterShape
>()("t3/project/AgentSessionImporter") {}

export const layer = Layer.effect(AgentSessionImporter, make);

// shortcut: one fixed interval for every server; make it a setting if users need another cadence.
const AUTO_SYNC_INTERVAL = Duration.minutes(1);

/** Keeps projects that already hold imported sessions current with their transcripts on disk. */
export const layerAutoSyncWorker = Layer.effectDiscard(
  Effect.gen(function* () {
    const importer = yield* AgentSessionImporter;
    const scanner = yield* AgentSessionScanner.AgentSessionScanner;
    // Importing spawns git and reads every changed transcript, so skip minutes where none changed,
    // unless a terminal turn shows as running: its process can exit without writing.
    let syncedFingerprint: number | undefined;
    const syncWhenChanged = Effect.gen(function* () {
      const fingerprint = yield* scanner.transcriptFingerprint;
      if (fingerprint === syncedFingerprint && (yield* importer.openTerminalTurnCount) === 0) {
        return;
      }
      yield* importer.syncImportedProjects();
      syncedFingerprint = fingerprint;
    });
    yield* forkParked(
      syncWhenChanged.pipe(
        Effect.catch((cause) => Effect.logWarning("Agent session sync failed", { cause })),
        Effect.repeat(Schedule.spaced(AUTO_SYNC_INTERVAL)),
      ),
    );
  }),
);
