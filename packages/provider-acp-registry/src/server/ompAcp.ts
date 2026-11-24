import { type OrchestrationV2UserInputQuestion, TrimmedNonEmptyString } from "@t3tools/contracts";
import type { AcpAdapterV2Flavor } from "@t3tools/provider-acp/server/adapter";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Schema from "effect/Schema";

interface OmpJobDetails {
  readonly async?:
    | { readonly state?: string | undefined; readonly jobId?: string | undefined }
    | undefined;
  readonly jobs?: ReadonlyArray<{ readonly jobId?: string | undefined }> | undefined;
}

/** The fields of an omp session journal entry that decide whether its turn is still open. */
export interface OmpTurnEntry {
  readonly type?: string | undefined;
  readonly customType?: string | undefined;
  readonly details?: OmpJobDetails | null | undefined;
  readonly message?:
    | {
        readonly role?: string | undefined;
        readonly stopReason?: string | undefined;
        readonly details?: OmpJobDetails | null | undefined;
      }
    | undefined;
}

/**
 * A turn waits on the model after a prompt, tool result or delivered job result, on a tool after
 * `toolUse`, and on a job it started (`details.async`) until an `async-result` lists it. Esc
 * (`aborted`) leaves its jobs running; omp records their late result without answering it.
 */
export function ompTurnInProgress(branch: ReadonlyArray<OmpTurnEntry>): boolean {
  const turnStart = branch.findLastIndex(
    (record) => record.type === "message" && record.message?.role === "user",
  );
  const pendingJobs = new Set<string>();
  let stopped = false;
  for (const record of branch.slice(turnStart + 1)) {
    const started = record.message?.details?.async;
    if (started?.state === "running" && started.jobId !== undefined) {
      pendingJobs.add(started.jobId);
    }
    const stopReason = record.message?.stopReason;
    if (stopReason === "aborted" || stopReason === "error") stopped = true;
    if (record.customType !== "async-result") continue;
    for (const job of record.details?.jobs ?? []) {
      if (job.jobId !== undefined) pendingJobs.delete(job.jobId);
    }
  }
  if (pendingJobs.size > 0) return true;
  const last = branch.findLast(
    (record) => record.type === "message" || record.customType === "async-result",
  );
  if (last?.customType === "async-result") return !stopped;
  return (
    last?.message?.role === "user" ||
    last?.message?.role === "toolResult" ||
    (last?.message?.role === "assistant" && last.message.stopReason === "toolUse")
  );
}

/**
 * An omp process outside this server (a terminal omp) holding the session's journal open.
 * omp lets one process own a session; a second one loading it writes to a sibling file instead,
 * so the terminal and T3 would silently continue two different conversations.
 */
// shortcut: reads /proc, so other platforms never detect a terminal omp; add lsof-style checks if needed.
export const findTerminalOmpHolder = Effect.fn("findTerminalOmpHolder")(function* (
  sessionId: string,
  serverPid: number,
  procRoot = "/proc",
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const list = (dir: string) =>
    fileSystem.readDirectory(dir).pipe(Effect.orElseSucceed((): ReadonlyArray<string> => []));
  const read = (file: string) =>
    fileSystem.readFileString(file).pipe(Effect.orElseSucceed(() => ""));
  const suffix = `_${sessionId}.jsonl`;
  for (const entry of yield* list(procRoot)) {
    if (!/^\d+$/.test(entry)) continue;
    if ((yield* read(`${procRoot}/${entry}/comm`)).trim() !== "omp") continue;
    let sessionFile: string | undefined;
    for (const fd of yield* list(`${procRoot}/${entry}/fd`)) {
      const link = yield* fileSystem
        .readLink(`${procRoot}/${entry}/fd/${fd}`)
        .pipe(Effect.orElseSucceed(() => ""));
      if (link.endsWith(suffix)) {
        sessionFile = link;
        break;
      }
    }
    if (sessionFile === undefined) continue;
    // T3's own `omp acp` processes descend from this server.
    let ancestor = Number(entry);
    while (ancestor > 1 && ancestor !== serverPid) {
      const stat = yield* read(`${procRoot}/${ancestor}/stat`);
      // "pid (comm) state ppid …"; comm may contain spaces and parentheses.
      ancestor = Number(stat.slice(stat.lastIndexOf(")") + 2).split(" ")[1] ?? 0);
    }
    if (ancestor !== serverPid) return { pid: Number(entry), sessionFile };
  }
  return undefined;
});

/**
 * Quits a terminal omp that holds the session between turns, so T3 continues the same journal
 * (the user resumes it there later with `omp --resume`). omp's SIGTERM teardown is its `/exit`:
 * it saves the editor draft and closes the session, but cancels background jobs, so a terminal
 * omp still in a turn is left alone. Returns the holder that stays, or undefined once none does.
 */
export const releaseTerminalOmp = Effect.fn("releaseTerminalOmp")(function* (
  sessionId: string,
  serverPid: number,
  procRoot = "/proc",
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const holder = yield* findTerminalOmpHolder(sessionId, serverPid, procRoot);
  if (holder === undefined) return undefined;
  const contents = yield* fileSystem
    .readFileString(holder.sessionFile)
    .pipe(Effect.orElseSucceed(() => ""));
  // shortcut: reads the journal in file order, not the active branch; the newest entries sit on
  // the branch omp writes to, so only a branch switch with nothing written since can mislead.
  const entries = contents.split("\n").flatMap((line): Array<OmpTurnEntry> => {
    try {
      const entry: unknown = JSON.parse(line);
      return typeof entry === "object" && entry !== null ? [entry] : [];
    } catch {
      return [];
    }
  });
  if (ompTurnInProgress(entries)) return { pid: holder.pid, working: true };
  yield* Effect.logInfo("omp.terminal-session-released", { pid: holder.pid, sessionId });
  yield* Effect.sync(() => process.kill(holder.pid, "SIGTERM")).pipe(Effect.ignore);
  // omp bounds its shutdown work to a few seconds.
  for (let attempt = 0; attempt < 50; attempt++) {
    if (
      !(yield* fileSystem
        .exists(`${procRoot}/${holder.pid}`)
        .pipe(Effect.orElseSucceed(() => false)))
    ) {
      return undefined;
    }
    yield* Effect.sleep("200 millis");
  }
  return { pid: holder.pid, working: false };
});

const isForm = Schema.is(
  Schema.Struct({ properties: Schema.Record(Schema.String, Schema.Unknown) }),
);
const choice = Schema.Struct({
  const: TrimmedNonEmptyString,
  title: TrimmedNonEmptyString,
  description: Schema.optional(Schema.String),
});
const isQuestion = Schema.is(
  Schema.Struct({
    title: TrimmedNonEmptyString,
    description: Schema.optional(Schema.String),
    type: Schema.Literal("string"),
    oneOf: Schema.Array(choice),
  }),
);
const isCompanion = Schema.is(
  Schema.Struct({ type: Schema.Literal("string"), title: Schema.Literal("Other (type your own)") }),
);

/** OMP askDialog pairs qN choices with qN__other and puts the question in title. */
export const extractOmpElicitationForm: NonNullable<
  AcpAdapterV2Flavor["extractElicitationForm"]
> = (request) => {
  if (request.mode !== "form" || !isForm(request.requestedSchema)) return undefined;
  const { properties } = request.requestedSchema;
  const questions: OrchestrationV2UserInputQuestion[] = [];
  for (const [id, field] of Object.entries(properties)) {
    if (!/^q\d+$/.test(id)) continue;
    if (!isQuestion(field) || !isCompanion(properties[`${id}__other`])) return undefined;
    const choices = field.oneOf;
    if (choices.length === 0) return undefined;
    questions.push({
      id,
      header: field.description?.trim() || `Question ${questions.length + 1}`,
      question: field.title,
      options: choices.map((option) => ({
        label: option.title,
        value: option.const,
        description: option.description?.trim() || option.title,
      })),
    });
  }
  // Do not hide unknown fields or partially reinterpret a different form.
  if (questions.length === 0 || Object.keys(properties).length !== questions.length * 2)
    return undefined;
  return {
    questions,
    respond: (answers) => {
      const content: Record<string, string> = {};
      for (const question of questions) {
        const answer = Object.hasOwn(answers, question.id) ? answers[question.id] : undefined;
        if (typeof answer !== "string" || !answer.trim()) return { action: "cancel" };
        if (question.options.some((option) => option.value === answer))
          content[question.id] = answer;
        else content[`${question.id}__other`] = answer;
      }
      return { action: "accept", content };
    },
  };
};
