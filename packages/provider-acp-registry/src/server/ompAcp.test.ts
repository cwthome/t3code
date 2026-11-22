import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";

import { findTerminalOmpHolder } from "./ompAcp.ts";

const SESSION_ID = "01a1fc39-41eb-76d3-942b-7fae44ced39c";
const SERVER_PID = 900;
const journal = `/home/u/.omp/agent/sessions/--repo--/2026-11-21T03-49-33-291Z_${SESSION_ID}.jsonl`;

it.layer(NodeServices.layer)("findTerminalOmpHolder", (it) => {
  it.effect("reports a terminal omp holding the session, never T3's own omp acp", () =>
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
      assert.strictEqual(yield* findTerminalOmpHolder(SESSION_ID, SERVER_PID, proc), 401);
    }),
  );
});
