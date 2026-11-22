import { type OrchestrationV2UserInputQuestion, TrimmedNonEmptyString } from "@t3tools/contracts";
import type { AcpAdapterV2Flavor } from "@t3tools/provider-acp/server/adapter";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Schema from "effect/Schema";

/**
 * Pid of an omp process outside this server (a terminal omp) holding the session's journal open.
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
    let holds = false;
    for (const fd of yield* list(`${procRoot}/${entry}/fd`)) {
      const link = yield* fileSystem
        .readLink(`${procRoot}/${entry}/fd/${fd}`)
        .pipe(Effect.orElseSucceed(() => ""));
      if (link.endsWith(suffix)) {
        holds = true;
        break;
      }
    }
    if (!holds) continue;
    // T3's own `omp acp` processes descend from this server.
    let ancestor = Number(entry);
    while (ancestor > 1 && ancestor !== serverPid) {
      const stat = yield* read(`${procRoot}/${ancestor}/stat`);
      // "pid (comm) state ppid …"; comm may contain spaces and parentheses.
      ancestor = Number(stat.slice(stat.lastIndexOf(")") + 2).split(" ")[1] ?? 0);
    }
    if (ancestor !== serverPid) return Number(entry);
  }
  return undefined;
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
