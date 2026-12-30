import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { buildFamilyPlan } from "../../../src/node/service-proxy.js";
import { LinuxNftablesServiceProxyBackend, renderNftablesUpdate } from "../../../src/node/nftables-service-proxy.js";

const service: KubernetesObject = { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "default" },
  spec: { type: "LoadBalancer", clusterIPs: ["10.0.0.10", "fd00::10"], externalIPs: ["192.0.2.10"],
    loadBalancerSourceRanges: ["198.51.100.0/24", "2001:db8::/32"], sessionAffinity: "ClientIP",
    sessionAffinityConfig: { clientIP: { timeoutSeconds: 60 } }, ports: [{ name: "http", port: 80, nodePort: 30080 }] },
  status: { loadBalancer: { ingress: [{ ip: "192.0.2.20" }, { ip: "2001:db8::20" }] } } };
const slices: KubernetesObject[] = [{ apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice",
  metadata: { name: "web-1", namespace: "default", labels: { "kubernetes.io/service-name": "web" } },
  addressType: "IPv4", ports: [{ name: "http", port: 8080, protocol: "TCP" }], endpoints: [
    { addresses: ["10.1.0.1"], nodeName: "n1", conditions: { ready: true } },
    { addresses: ["10.1.0.2"], nodeName: "n2", conditions: { ready: true } },
  ] }, { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice",
  metadata: { name: "web-2", namespace: "default", labels: { "kubernetes.io/service-name": "web" } },
  addressType: "IPv6", ports: [{ name: "http", port: 8080 }], endpoints: [{ addresses: ["fd01::1"], conditions: { ready: true } }] }];

test("nftables renders dual-stack service routing, affinity and incremental updates", () => {
  const empty = { exists: false, chains: new Set<string>(), sets: new Set<string>() };
  const plan = buildFamilyPlan(4, [service], slices, "n1", undefined, []);
  const script = renderNftablesUpdate(plan, empty);
  assert.match(script, /ip daddr \. meta l4proto \. th dport vmap/);
  assert.match(script, /meta l4proto \. th dport vmap/);
  assert.match(script, /dnat to 10\.1\.0\.1:8080/);
  assert.match(script, /flags dynamic,timeout/);
  assert.match(script, /update @aff-/);
  assert.match(script, /ip saddr 198\.51\.100\.0\/24/);
  assert.match(script, /drop/);
  assert.match(script, /numgen random mod 1000000/);
  const names = [...script.matchAll(/add (chain|set) ip kubernetes_typescript ([^ ]+)/g)];
  const existing = { exists: true, chains: new Set(names.filter((match) => match[1] === "chain").map((match) => match[2]!)),
    sets: new Set(names.filter((match) => match[1] === "set").map((match) => match[2]!)) };
  const update = renderNftablesUpdate(plan, existing);
  assert.match(update, /flush chain/);
  assert.doesNotMatch(update, /add set|delete set/);
  const v6 = renderNftablesUpdate(buildFamilyPlan(6, [service], slices, "n1", undefined, []), empty);
  assert.match(v6, /dnat to \[fd01::1\]:8080/);
  assert.match(v6, /type ipv6_addr/);
  assert.equal(renderNftablesUpdate(buildFamilyPlan(4, [], [], "n1", undefined, []), existing),
    "delete table ip kubernetes_typescript\n");
  const parsed = spawnSync("nft", ["--check", "--file", "-"], { input: script + v6, encoding: "utf8" });
  if ((parsed.error as NodeJS.ErrnoException | undefined)?.code !== "ENOENT") {
    assert.doesNotMatch(parsed.stderr, /syntax error/);
    if (parsed.status !== 0) assert.match(parsed.stderr, /Operation not permitted|Permission denied/);
  }
});

test("nftables defaults NodePorts to primary node addresses and runs one transaction per family", async () => {
  const directory = await mkdtemp(join(tmpdir(), "nft-proxy-"));
  const binary = join(directory, "nft"), output = join(directory, "rules");
  try {
    await writeFile(binary, `#!/usr/bin/env node\nimport { appendFileSync } from 'node:fs';\nif (process.argv.includes('list')) console.log('{"nftables":[]}');\nelse { let input=''; for await (const chunk of process.stdin) input += chunk; appendFileSync(${JSON.stringify(output)}, input); }\n`, { mode: 0o755 });
    const backend = new LinuxNftablesServiceProxyBackend({ nftBinary: binary });
    await backend.sync([service], slices, "n1", undefined, new AbortController().signal, ["192.0.2.1"]);
    const rules = await readFile(output, "utf8");
    assert.match(rules, /fib daddr type local ip daddr != 127\.0\.0\.0\/8 ip daddr 192\.0\.2\.1\/32/);
    assert.doesNotMatch(rules, /ip6 .*30080/);
    await backend.stop();
  } finally { await rm(directory, { recursive: true, force: true }); }
});
