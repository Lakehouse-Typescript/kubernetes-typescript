import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { promisify } from "node:util";

const execute = promisify(execFile);
const run = (...args: string[]) => execute(process.execPath, ["--import", "tsx", "src/backup-main.ts", ...args], { timeout: 60_000 });

test("backup CLI displays usage, verifies snapshots and reports invalid options", { timeout: 120_000 }, async () => {
  const dir = await mkdtemp(join(tmpdir(), "backup-cli-"));
  const file = join(dir, "snapshot.db");
  const data = Buffer.alloc(512, 42), digest = createHash("sha256").update(data).digest();
  try {
    await writeFile(file, Buffer.concat([data, digest]));
    const [help, verified] = await Promise.all([run("--help"), run("verify", "--file", file)]);
    assert.match(help.stdout, /backup restore/);
    assert.deepEqual(JSON.parse(verified.stdout), { bytes: 544, sha256: digest.toString("hex") });
    const cases: Array<[string[], RegExp]> = [
      [[], /Usage:/], [["verify"], /--file is required/],
      [["verify", "--file", file, "--endpoint", "http://localhost:2379"], /not supported for verify/],
      [["save", "--file", file], /--endpoint is required/],
      [["restore", "--file", file], /--data-dir is required/],
      [["save", "--file", file, "--endpoint", "http://localhost:2379", "--timeout-ms", "0"], /positive integer/],
    ];
    for (const [args, message] of cases) {
      await assert.rejects(run(...args), (error: unknown) => {
        const failure = error as Error & { code?: number; stderr?: string };
        return failure.code === 1 && message.test(failure.stderr ?? "");
      });
    }
  } finally { await rm(dir, { recursive: true, force: true }); }
});
