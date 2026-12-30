import assert from "node:assert/strict";
import { chmod, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { GracefulNodeShutdown, groupShutdownPods, parseShutdownPriorities, shutdownGracePeriods } from "../../../src/node/graceful-node-shutdown.js";

test("shutdown periods validate and order legacy and priority configurations", () => {
  assert.equal(parseShutdownPriorities(undefined), undefined);
  assert.equal(parseShutdownPriorities("  "), undefined);
  assert.deepEqual(parseShutdownPriorities('[{"priority":100,"shutdownGracePeriodSeconds":3}]'),
    [{ priority: 100, shutdownGracePeriodSeconds: 3 }]);
  for (const value of ["[", "{}", "[null]", '[{"priority":1.5,"shutdownGracePeriodSeconds":3}]',
    '[{"priority":2147483648,"shutdownGracePeriodSeconds":3}]', '[{"priority":1,"shutdownGracePeriodSeconds":-1}]']) {
    assert.throws(() => parseShutdownPriorities(value));
  }
  assert.deepEqual(shutdownGracePeriods(), []);
  assert.deepEqual(shutdownGracePeriods({ gracePeriodSeconds: 10, criticalPodsGracePeriodSeconds: 3 }), [
    { priority: 0, shutdownGracePeriodSeconds: 7 }, { priority: 2_000_000_000, shutdownGracePeriodSeconds: 3 },
  ]);
  const periods = shutdownGracePeriods({ gracePeriodByPriority: [
    { priority: 100, shutdownGracePeriodSeconds: 2 }, { priority: -10, shutdownGracePeriodSeconds: 5 },
    { priority: 10, shutdownGracePeriodSeconds: 4 },
  ] });
  assert.deepEqual(periods.map((period) => period.priority), [-10, 10, 100]);
  const pods = [{ priority: -100 }, { priority: 9 }, { priority: 10 }, { priority: 99 }, { priority: 100 }, { priority: 200 }];
  assert.deepEqual(groupShutdownPods(periods, pods, (pod) => pod.priority).map((group) => group.pods.map((pod) => pod.priority)),
    [[-100, 9], [10, 99], [100, 200]]);
  assert.deepEqual(groupShutdownPods([], pods, (pod) => pod.priority), []);
  for (const options of [
    { gracePeriodSeconds: -1 }, { gracePeriodSeconds: 1, criticalPodsGracePeriodSeconds: 2 },
    { gracePeriodSeconds: 1, gracePeriodByPriority: periods }, { priorityEnabled: false, gracePeriodByPriority: periods },
    { enabled: false, gracePeriodSeconds: 1 }, { gracePeriodByPriority: [periods[0]!, periods[0]!] },
    { gracePeriodByPriority: [{ priority: 1.2, shutdownGracePeriodSeconds: 1 }] },
  ]) assert.throws(() => shutdownGracePeriods(options));
});

test("shutdown monitoring drains Pods on logind transitions", { skip: process.platform === "win32", timeout: 12_000 }, async () => {
  const dir = await mkdtemp(join(tmpdir(), "shutdown-monitor-"));
  const events = join(dir, "events");
  const busctl = join(dir, "busctl"), inhibitor = join(dir, "systemd-inhibit");
  const originalPath = process.env.PATH, originalEvents = process.env.KTS_SHUTDOWN_EVENTS;
  const stop = new AbortController();
  let running: Promise<void> | undefined;
  try {
    await writeFile(events, "");
    await writeFile(busctl, `#!${process.execPath}
const fs = require("node:fs");
const args = process.argv.slice(2);
if (args.includes("get-property")) {
  process.stdout.write(args.at(-1) === "InhibitDelayMaxUSec" ? "t 1000000000\\n" : "b false\\n");
} else if (args.includes("monitor")) {
  process.stderr.write("Monitoring bus message stream.\\n");
  let consumed = 0;
  setInterval(() => {
    const states = fs.readFileSync(process.env.KTS_SHUTDOWN_EVENTS, "utf8").split("\\n").filter(Boolean);
    for (const state of states.slice(consumed)) {
      process.stdout.write("Type=signal\\nMember=PrepareForShutdown\\n  BOOLEAN " + state + ";\\n");
      consumed++;
    }
  }, 10);
} else process.exitCode = 1;
`);
    await writeFile(inhibitor, `#!${process.execPath}\nprocess.stdout.write("ready\\n");\nprocess.stdin.resume();\n`);
    await Promise.all([chmod(busctl, 0o755), chmod(inhibitor, 0o755)]);
    process.env.PATH = dir;
    process.env.KTS_SHUTDOWN_EVENTS = events;
    const changes: boolean[] = [];
    let drained = 0;
    let transitioned = (): void => undefined;
    const complete = new Promise<void>((resolve) => { transitioned = resolve; });
    const monitor = new GracefulNodeShutdown({ gracePeriodSeconds: 1 }, (state) => {
      changes.push(state);
      if (!state && changes.length > 1) transitioned();
    }, async () => { drained++; });
    running = monitor.run(stop.signal);
    await writeFile(events, "true\nfalse\n");
    await complete;
    assert.deepEqual(changes, [true, false]);
    assert.equal(drained, 1);
    await new Promise((resolve) => setTimeout(resolve, 50));
  } finally {
    stop.abort();
    await running;
    if (originalPath === undefined) delete process.env.PATH; else process.env.PATH = originalPath;
    if (originalEvents === undefined) delete process.env.KTS_SHUTDOWN_EVENTS; else process.env.KTS_SHUTDOWN_EVENTS = originalEvents;
    await rm(dir, { recursive: true, force: true });
  }
});
