import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  local: { type: "string", default: "200" }, remote: { type: "string", default: "10000" },
  rules: { type: "string", default: "2" }, "match-every": { type: "string", default: "25" },
  namespaces: { type: "string", default: "1" }, direction: { type: "string", default: "ingress" },
  ports: { type: "string", default: "named" }, family: { type: "string", default: "4" }, build: { type: "string" },
  "port-variants": { type: "string", default: "10" }, share: { type: "boolean", default: false },
  render: { type: "string", default: "none" },
} });
const local = Number(values.local), remote = Number(values.remote), rules = Number(values.rules);
const matchEvery = Number(values["match-every"]), namespaceCount = Number(values.namespaces), family = Number(values.family);
const portVariants = Number(values["port-variants"]);
if (![local, remote, rules, matchEvery, namespaceCount, portVariants].every((value) => Number.isSafeInteger(value) && value > 0) ||
    local + remote > 16_777_214 || ![4, 6].includes(family) ||
    portVariants > 57_536 || !["none", "nft"].includes(values.render) ||
    !["ingress", "egress", "both"].includes(values.direction) || !["named", "numeric", "none"].includes(values.ports)) {
  throw new Error("Use positive counts, family 4 or 6, direction ingress|egress|both and ports named|numeric|none");
}
if (typeof global.gc !== "function") throw new Error("Run with --expose-gc");
const path = values.build ? pathToFileURL(resolve(values.build, "dist/node/network-policy-agent.js")) :
  new URL("../src/node/network-policy-agent.ts", import.meta.url);
const { buildNetworkPolicyPlan } = await import(path);
const modulePath = (name) => values.build ? pathToFileURL(resolve(values.build, `dist/node/${name}.js`)) :
  new URL(`../src/node/${name}.ts`, import.meta.url);
const share = values.share ? (await import(modulePath("network-policy-chains"))).shareNetworkPolicyChains : (plan) => plan;
const render = values.render === "nft" ? (await import(modulePath("nftables-network-policy"))).renderNftNetworkPolicy : undefined;
const names = Array.from({ length: namespaceCount }, (_, index) => index === 0 ? "default" : `ns-${index}`);
const namespaces = new Map(names.map((name) => [name, {
  apiVersion: "v1", kind: "Namespace", metadata: { name, labels: { environment: "prod" } },
}]));
const pods = [];
for (let index = 0; index < local + remote; index++) {
  const isLocal = index < local, selected = !isLocal && index % matchEvery === 0;
  const ip = family === 4 ? `10.${(index >> 16) & 255}.${(index >> 8) & 255}.${index & 255}` :
    `fd00::${(index >> 16).toString(16)}:${(index & 65_535).toString(16)}`;
  pods.push({ apiVersion: "v1", kind: "Pod", metadata: {
    name: `pod-${index}`, namespace: isLocal ? "default" : names[index % names.length], uid: `uid-${index}`,
    labels: { app: isLocal ? "web" : selected ? "client" : "other", tier: "application" },
  }, spec: { nodeName: isLocal ? "worker" : "remote", containers: [
    { name: "main", ports: [{ name: "http", containerPort: 8000 + index % portVariants }] },
  ] }, status: { podIP: ip, podIPs: [{ ip }] } });
}
const peer = { namespaceSelector: { matchLabels: { environment: "prod" } }, podSelector: { matchLabels: { app: "client" } } };
const ports = values.ports === "named" ? [{ port: "http" }] : values.ports === "numeric" ? [{ port: 8080 }] : [];
const directions = values.direction === "both" ? ["Ingress", "Egress"] : [values.direction === "ingress" ? "Ingress" : "Egress"];
const spec = { podSelector: { matchLabels: { app: "web" } } };
if (directions.includes("Ingress")) spec.ingress = Array.from({ length: rules }, () => ({ from: [peer], ports }));
if (directions.includes("Egress")) spec.egress = Array.from({ length: rules }, () => ({ to: [peer], ports }));
const object = { apiVersion: "networking.k8s.io/v1", kind: "NetworkPolicy", metadata: { name: "web", namespace: "default" }, spec };
const policies = [{ object, namespace: "default", spec, policyTypes: new Set(directions) }];
const heap = () => { global.gc(); global.gc(); return process.memoryUsage().heapUsed; };
const before = heap(), cpu = process.cpuUsage(), start = performance.now();
const plan = share(buildNetworkPolicyPlan(family, policies, namespaces, pods, [], "worker"));
const rendered = render?.(plan, false);
const used = process.cpuUsage(cpu), elapsedMs = +(performance.now() - start).toFixed(2);
const retainedHeapMiB = +((heap() - before) / 1_048_576).toFixed(2);
let peakRss = process.resourceUsage().maxRSS * 1024;
try {
  const match = /^VmHWM:\s+(\d+) kB$/m.exec(readFileSync("/proc/self/status", "utf8"));
  if (match) peakRss = Number(match[1]) * 1024;
} catch { /* Other platforms use the process high-water mark. */ }
const hash = createHash("sha256").update(JSON.stringify([...plan.chains])).digest("hex");
console.log(JSON.stringify({ local, remote, rules, namespaceCount, family, direction: values.direction, ports: values.ports,
  portVariants, shared: values.share, ...(rendered === undefined ? {} : { renderedBytes: Buffer.byteLength(rendered) }),
  cpuMs: +((used.user + used.system) / 1000).toFixed(2), elapsedMs, retainedHeapMiB,
  peakRssMiB: +(peakRss / 1_048_576).toFixed(2), chains: plan.chains.size,
  lines: [...plan.chains.values()].reduce((total, chain) => total + chain.length, 0), hash }));
