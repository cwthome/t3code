import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as Stream from "effect/Stream";

import { findTerminalOmpHolder, releaseTerminalOmp } from "./ompAcp.ts";

const SESSION_ID = "01a1fc39-41eb-76d3-942b-7fae44ced39c";
const SERVER_PID = 900;
const journal = `/home/u/.omp/agent/sessions/--repo--/2026-11-21T03-49-33-291Z_${SESSION_ID}.jsonl`;

const entry = (value: object) => JSON.stringify(value);
const finishedTurn = [
  entry({ type: "session", id: "s" }),
  entry({ type: "message", message: { role: "user", content: "Go" } }),
  entry({ type: "message", message: { role: "assistant", stopReason: "stop" } }),
];
const turnWaitingOnJob = [
  entry({ type: "session", id: "s" }),
  entry({ type: "message", message: { role: "user", content: "Go" } }),
  entry({
    type: "message",
    message: {
      role: "toolResult",
      details: { async: { state: "running", jobId: "bg_4", type: "bash" } },
    },
  }),
  entry({ type: "message", message: { role: "assistant", stopReason: "stop" } }),
];

it.layer(NodeServices.layer)("terminal omp", (it) => {
  it.effect("finds a terminal omp holding the session, never T3's own omp acp", () =>
    Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const proc = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-omp-proc-" });
      const fakeProcess = (pid: number, comm: string, ppid: number, fds: ReadonlyArray<string>) =>
        Effect.gen(function* () {
          yield* fileSystem.makeDirectory(`${proc}/${pid}/fd`, { recursive: true });
          yield* fileSystem.writeFileString(`${proc}/${pid}/comm`, `${comm}\n`);
          yield* fileSystem.writeFileString(
            `${proc}/${pid}/stat`,
            `${pid} (${comm}) S ${ppid} 1 1 0 -1`,
          );
          for (const [fd, target] of fds.entries()) {
            yield* fileSystem.symlink(target, `${proc}/${pid}/fd/${fd + 3}`);
          }
        });
      yield* fakeProcess(SERVER_PID, "node", 1, []);
      // T3's `omp acp` sits under a wrapper the server spawned.
      yield* fakeProcess(910, "sh", SERVER_PID, []);
      yield* fakeProcess(911, "omp", 910, [journal]);
      // Another omp that has a different session open.
      yield* fakeProcess(500, "omp", 1, [journal.replace(SESSION_ID, "01a20135-606a")]);
      assert.isUndefined(yield* findTerminalOmpHolder(SESSION_ID, SERVER_PID, proc));

      yield* fakeProcess(400, "bash", 1, []);
      yield* fakeProcess(401, "omp", 400, ["/dev/pts/3", journal]);
      assert.deepStrictEqual(yield* findTerminalOmpHolder(SESSION_ID, SERVER_PID, proc), {
        pid: 401,
        sessionFile: journal,
      });
    }),
  );
});

// A shebang script named `omp` reports comm "omp" and holds the journal on fd 3.
it.live("quits a terminal omp between turns and leaves one waiting on a background job", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const dir = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-omp-release-" });
    const sessionId = `release-${dir.split("/").at(-1)}`;
    const sessionFile = `${dir}/2026-11-22T00-00-00-000Z_${sessionId}.jsonl`;
    const fakeOmp = `${dir}/omp`;
    yield* fileSystem.writeFileString(
      fakeOmp,
      `#!/bin/sh\nexec 3<"${sessionFile}"\ntrap 'kill $!; exit 0' TERM\nsleep 60 &\necho ready\nwait\n`,
    );
    yield* fileSystem.chmod(fakeOmp, 0o755);
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
    const startTerminalOmp = (lines: ReadonlyArray<string>) =>
      Effect.gen(function* () {
        yield* fileSystem.writeFileString(sessionFile, `${lines.join("\n")}\n`);
        const child = yield* spawner.spawn(ChildProcess.make(fakeOmp, []));
        yield* child.stdout.pipe(Stream.take(1), Stream.runDrain);
        return child;
      });
    // The fake omp is this process's child; T3's own omp would descend from the server instead.
    const serverPid = 2 ** 22 + 1;

    const busy = yield* startTerminalOmp(turnWaitingOnJob);
    assert.deepStrictEqual(yield* releaseTerminalOmp(sessionId, serverPid), {
      pid: Number(busy.pid),
      working: true,
    });
    assert.isTrue(yield* busy.isRunning);
    yield* busy.kill();

    const idle = yield* startTerminalOmp(finishedTurn);
    assert.isUndefined(yield* releaseTerminalOmp(sessionId, serverPid));
    assert.isUndefined(yield* findTerminalOmpHolder(sessionId, serverPid));
    assert.strictEqual(Number(yield* idle.exitCode), 0);
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);
