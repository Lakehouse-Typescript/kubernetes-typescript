import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { LinuxIptablesServiceProxyBackend, runCommand } from "../../../src/node/service-proxy.js";

test("host commands report missing binaries, failures, timeouts and cancellation", { skip: process.platform !== "linux" }, async () => {
  await assert.rejects(runCommand("/missing-kubernetes-command", []), /unavailable/);
  await assert.rejects(runCommand("/bin/sh", ["-c", "echo failed >&2; exit 2"]), /exited with 2: failed/);
  await assert.rejects(runCommand("/bin/sh", ["-c", "exec sleep 10"], { timeoutMs: 50 }), /timed out/);
  const controller = new AbortController();
  const running = runCommand("/bin/sh", ["-c", "exec sleep 10"], { signal: controller.signal });
  controller.abort();
  await assert.rejects(running, /aborted/);
  await assert.rejects(runCommand("/bin/true", [], { signal: controller.signal }), /aborted/);
});

test("iptables service proxy installs hooks and preserves them on subsequent syncs", { skip: process.platform !== "linux" }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "iptables-proxy-"));
  const command = join(directory, "iptables"), log = join(directory, "commands"), rules = join(directory, "rules"), installed = join(directory, "installed");
  await writeFile(command, `#!/bin/sh
printf '%s\\n' "$*" >> ${JSON.stringify(log)}
case " $* " in
  *" --table "*) printf ':INPUT ACCEPT [0:0]\\n:OUTPUT ACCEPT [0:0]\\n';;
  *" --noflush "*) cat >> ${JSON.stringify(rules)};;
  *" -C "*) test -f ${JSON.stringify(installed)};;
esac
`, { mode: 0o755 });
  const backend = new LinuxIptablesServiceProxyBackend({ iptablesBinary: command, iptablesSaveBinary: command,
    iptablesRestoreBinary: command, ip6tablesSaveBinary: join(directory, "missing-ip6tables"), nodePortAddresses: ["192.0.2.0/24"] });
  const service = { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "default" },
    spec: { clusterIP: "10.96.0.1", ports: [{ name: "http", port: 80 }] } };
  const slice = { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice", metadata: { name: "web", namespace: "default",
    labels: { "kubernetes.io/service-name": "web" } }, ports: [{ name: "http", port: 8080 }],
    endpoints: [{ addresses: ["10.1.0.2"] }] };
  try {
    const signal = new AbortController().signal;
    await backend.sync([service], [slice], "worker", undefined, signal);
    const first = await readFile(log, "utf8");
    assert.equal(first.split("\n").filter((line) => line.includes(" -I ")).length, 9);
    assert.match(await readFile(rules, "utf8"), /DNAT --to-destination 10\.1\.0\.2:8080/);
    await writeFile(installed, "yes");
    await backend.sync([service], [slice], "worker", undefined, signal);
    const second = (await readFile(log, "utf8")).slice(first.length);
    assert.equal(second.split("\n").filter((line) => line.includes(" -C ")).length, 9);
    assert.doesNotMatch(second, / -I /);
    await backend.stop();
  } finally { await backend.stop(); await rm(directory, { recursive: true, force: true }); }
});
