import assert from "node:assert/strict";
import test from "node:test";
import { NodeAgent } from "../src/node/node-agent.js";
import { KubernetesServiceProxy } from "../src/node/service-proxy.js";
import { installStructuredLogging } from "../src/observability/structured-logger.js";

const nodeMain = new URL("../src/node/main.ts", import.meta.url).href;
const proxyMain = new URL("../src/node/service-proxy-main.ts", import.meta.url).href;
let invocation = 0;

async function run(entry: string, environment: NodeJS.ProcessEnv) {
  const previous = process.env;
  process.env = { PATH: previous.PATH, HOME: previous.HOME, ...environment };
  try {
    await import(entry + "?case=" + ++invocation);
    return { code: 0, output: "" };
  } catch (error) {
    return { code: 1, output: error instanceof Error ? error.message : String(error) };
  } finally {
    process.env = previous;
  }
}

test("node entrypoint validates configuration and starts with valid options", { skip: process.platform !== "linux" }, async (context) => {
  installStructuredLogging();
  context.mock.method(console, "log", () => {});
  let started = 0;
  context.mock.method(NodeAgent.prototype, "run", async () => { started++; });
  const base = { KUBERNETES_NODE_API_TOKEN: "local-test-token", KUBERNETES_NODE_NAME: "node-1", KUBERNETES_NODE_IPS: "127.0.0.1" };
  const valid = await run(nodeMain, { ...base, KUBERNETES_NODE_DNS_POD_MODE: "verified",
    KUBERNETES_NODE_DNS_FORWARD_POLICY: "sequential", KUBERNETES_NETWORK_POLICY_MODE: "nftables",
    KUBERNETES_NODE_SECCOMP_DEFAULT: "true", KUBERNETES_NODE_IMAGE_GC_HIGH_THRESHOLD_PERCENT: "90",
    KUBERNETES_NODE_STATIC_POD_URL_HEADERS: '{"X-Example":"value"}', KUBERNETES_NODE_EVICTION_HARD: '{"memory.available":"10%"}' });
  assert.equal(valid.code, 0, valid.output);
  assert.equal(started, 1);
  for (const [key, value, expected] of [
    ["KUBERNETES_NODE_MAX_PODS", "0", /must be a positive integer/],
    ["KUBERNETES_NODE_STATUS_MAX_IMAGES", "-2", /must be -1 or greater/],
    ["KUBERNETES_NODE_IMAGE_GC_HIGH_THRESHOLD_PERCENT", "101", /between 0 and 100/],
    ["KUBERNETES_NODE_SECCOMP_DEFAULT", "yes", /must be true or false/],
    ["KUBERNETES_NODE_DNS_POD_MODE", "other", /must be disabled, verified or insecure/],
    ["KUBERNETES_NODE_DNS_FORWARD_POLICY", "other", /must be random/],
    ["KUBERNETES_NETWORK_POLICY_MODE", "other", /must be iptables or nftables/],
    ["KUBERNETES_NODE_STATIC_POD_URL_HEADERS", "[]", /JSON object with string values/],
    ["KUBERNETES_NODE_EVICTION_HARD", '{"memory.available":1}', /must be a string/],
  ] as const) {
    const result = await run(nodeMain, { ...base, [key]: value });
    assert.equal(result.code, 1, result.output);
    assert.match(result.output, expected);
  }
});

test("service proxy entrypoint selects supported modes and validates options", { skip: process.platform !== "linux" }, async (context) => {
  installStructuredLogging();
  context.mock.method(console, "log", () => {});
  context.mock.method(console, "warn", () => {});
  let started = 0, stopped = 0;
  context.mock.method(KubernetesServiceProxy.prototype, "run", async () => { started++; });
  context.mock.method(KubernetesServiceProxy.prototype, "stop", async () => { stopped++; });
  const base = { KUBERNETES_SERVICE_PROXY_API_TOKEN: "local-test-token", KUBERNETES_NODE_NAME: "node-1" };
  for (const mode of ["iptables", "nftables", "ipvs"]) {
    const result = await run(proxyMain, { ...base, KUBERNETES_SERVICE_PROXY_MODE: mode });
    assert.equal(result.code, 0, result.output);
  }
  assert.equal(started, 3);
  assert.equal(stopped, 3);
  for (const [key, value, expected] of [
    ["KUBERNETES_SERVICE_PROXY_MODE", "other", /is not available/],
    ["KUBERNETES_SERVICE_PROXY_NODE_PORT_ADDRESSES", "10.0.0.0/8,", /comma-separated CIDRs/],
    ["KUBERNETES_SERVICE_PROXY_SYNC_INTERVAL_MS", "0", /must be a positive integer/],
  ] as const) {
    const result = await run(proxyMain, { ...base, [key]: value });
    assert.equal(result.code, 1, result.output);
    assert.match(result.output, expected);
  }
});
