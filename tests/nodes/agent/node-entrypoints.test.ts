import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createRequire, syncBuiltinESMExports } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { mockNodeInterfaces } from "../../helpers/node-interfaces.js";
import { NodeAgent } from "../../../src/node/node-agent.js";
import { KubernetesServiceProxy } from "../../../src/node/service-proxy.js";
import { installStructuredLogging } from "../../../src/observability/structured-logger.js";

const nodeMain = new URL("../../../src/node/main.ts", import.meta.url).href;
const proxyMain = new URL("../../../src/node/service-proxy-main.ts", import.meta.url).href;
const os = createRequire(import.meta.url)("node:os") as typeof import("node:os");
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
  mockNodeInterfaces(context);
  installStructuredLogging();
  context.mock.method(console, "log", () => {});
  let started = 0;
  context.mock.method(NodeAgent.prototype, "run", async () => { started++; });
  const base = { KUBERNETES_NODE_API_TOKEN: "local-test-token", KUBERNETES_NODE_NAME: "node-1", KUBERNETES_NODE_IPS: "127.0.0.1" };
  const valid = await run(nodeMain, { ...base, KUBERNETES_NODE_DNS_POD_MODE: "verified",
    KUBERNETES_NODE_DNS_FORWARD_POLICY: "sequential", KUBERNETES_NETWORK_POLICY_MODE: "nftables",
    KUBERNETES_NODE_SECCOMP_DEFAULT: "true", KUBERNETES_NODE_IMAGE_GC_HIGH_THRESHOLD_PERCENT: "90",
    KUBERNETES_NODE_STATIC_POD_URL_HEADERS: '{"X-Example":"value"}', KUBERNETES_NODE_EVICTION_HARD: '{"memory.available":"10%"}',
    KUBERNETES_NODE_CLUSTER_DNS: "10.96.0.10, ,10.96.0.11", KUBERNETES_NODE_STATUS_MAX_IMAGES: "-1",
    KUBERNETES_NODE_SHUTDOWN_GRACE_PERIOD_SECONDS: "0", KUBERNETES_NODE_IMAGE_GC_LOW_THRESHOLD_PERCENT: "0",
    KUBERNETES_NODE_MAX_PODS: "10", KUBERNETES_NODE_IMAGE_PULL_PRELOADED_IMAGES_ALLOW_LIST: "image-a, image-b",
    KUBERNETES_NODE_DNS_FORWARD_CIDRS: "10.0.0.0/8, 192.168.0.0/16" });
  assert.equal(valid.code, 0, valid.output);
  assert.equal(started, 1);
  for (const [key, value, expected] of [
    ["KUBERNETES_NODE_MAX_PODS", "0", /must be a positive integer/],
    ["KUBERNETES_NODE_MAX_PODS", "1.5", /must be a positive integer/],
    ["KUBERNETES_NODE_STATUS_MAX_IMAGES", "-2", /must be -1 or greater/],
    ["KUBERNETES_NODE_SHUTDOWN_GRACE_PERIOD_SECONDS", "-1", /must be a non-negative integer/],
    ["KUBERNETES_NODE_IMAGE_GC_HIGH_THRESHOLD_PERCENT", "101", /between 0 and 100/],
    ["KUBERNETES_NODE_IMAGE_GC_LOW_THRESHOLD_PERCENT", "-1", /between 0 and 100/],
    ["KUBERNETES_NODE_SECCOMP_DEFAULT", "yes", /must be true or false/],
    ["KUBERNETES_NODE_DNS_POD_MODE", "other", /must be disabled, verified or insecure/],
    ["KUBERNETES_NODE_DNS_FORWARD_POLICY", "other", /must be random/],
    ["KUBERNETES_NETWORK_POLICY_MODE", "other", /must be iptables or nftables/],
    ["KUBERNETES_NODE_EVICTION_HARD", "{", /JSON object with string thresholds/],
    ["KUBERNETES_NODE_EVICTION_HARD", "null", /JSON object with string thresholds/],
    ["KUBERNETES_NODE_EVICTION_HARD", "[]", /JSON object with string thresholds/],
    ["KUBERNETES_NODE_STATIC_POD_URL_HEADERS", "[]", /JSON object with string values/],
    ["KUBERNETES_NODE_STATIC_POD_URL_HEADERS", "{", /JSON object with string values/],
    ["KUBERNETES_NODE_STATIC_POD_URL_HEADERS", '{"X-Example":1}', /must be a string/],
    ["KUBERNETES_NODE_EVICTION_HARD", '{"memory.available":1}', /must be a string/],
  ] as const) {
    const result = await run(nodeMain, { ...base, [key]: value });
    assert.equal(result.code, 1, result.output);
    assert.match(result.output, expected);
  }
  for (const [key, value] of [
    ["KUBERNETES_NODE_DNS_POD_MODE", "disabled"],
    ["KUBERNETES_NODE_DNS_POD_MODE", "insecure"],
    ["KUBERNETES_NODE_DNS_FORWARD_POLICY", "random"],
    ["KUBERNETES_NODE_DNS_FORWARD_POLICY", "round_robin"],
    ["KUBERNETES_NETWORK_POLICY_MODE", "iptables"],
    ["KUBERNETES_NODE_SECCOMP_DEFAULT", "false"],
  ] as const) {
    const result = await run(nodeMain, { ...base, [key]: value });
    assert.equal(result.code, 0, result.output);
  }
  const withoutToken = await run(nodeMain, { KUBERNETES_NODE_NAME: "node-1" });
  assert.equal(withoutToken.code, 1);
  assert.match(withoutToken.output, /must provide a bearer token/);

  const directory = await mkdtemp(join(tmpdir(), "node-entrypoint-config-"));
  try {
    const configPath = join(directory, "config.json");
    for (const [setting, value, expected] of [
      ["memoryReservationPolicy", "TieredReservation", /TieredReservation requires the MemoryQoS feature gate/],
      ["memoryThrottlingFactor", 0.8, /memoryThrottlingFactor requires the MemoryQoS feature gate/],
    ] as const) {
      await writeFile(configPath, JSON.stringify({ apiVersion: "kubelet.config.k8s.io/v1beta1", kind: "KubeletConfiguration", [setting]: value }));
      const result = await run(nodeMain, { ...base, KUBERNETES_FEATURE_GATES: "MemoryQoS=false", KUBERNETES_NODE_CONFIG_FILE: configPath });
      assert.equal(result.code, 1, result.output);
      assert.match(result.output, expected);
    }
    await writeFile(configPath, JSON.stringify({ apiVersion: "kubelet.config.k8s.io/v1beta1", kind: "KubeletConfiguration",
      memoryReservationPolicy: "None" }));
    const memoryQoSDisabled = await run(nodeMain, { ...base, KUBERNETES_FEATURE_GATES: "MemoryQoS=false", KUBERNETES_NODE_CONFIG_FILE: configPath });
    assert.equal(memoryQoSDisabled.code, 0, memoryQoSDisabled.output);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("node entrypoint closes the agent after a run failure", { skip: process.platform !== "linux" }, async (context) => {
  mockNodeInterfaces(context);
  installStructuredLogging();
  context.mock.method(console, "log", () => {});
  context.mock.method(console, "error", () => {});
  context.mock.method(NodeAgent.prototype, "run", async () => { throw new Error("agent run failed"); });
  let closed = 0;
  context.mock.method(NodeAgent.prototype, "close", () => { closed++; });
  const previousExitCode = process.exitCode;
  process.exitCode = undefined;
  try {
    const result = await run(nodeMain, { KUBERNETES_NODE_API_TOKEN: "local-test-token", KUBERNETES_NODE_NAME: "node-1" });
    assert.equal(result.code, 0, result.output);
    assert.equal(process.exitCode, 1);
    assert.equal(closed, 1);
  } finally {
    process.exitCode = previousExitCode;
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
  const defaults = await run(proxyMain, {
    KUBERNETES_API_TOKEN: "fallback-token",
    KUBERNETES_SERVICE_PROXY_NODE_PORT_ADDRESSES: "10.0.0.0/8",
    KUBERNETES_SERVICE_PROXY_REQUEST_TIMEOUT_MS: "1000",
    KUBERNETES_SERVICE_PROXY_SYNC_INTERVAL_MS: "1000",
    KUBERNETES_SERVICE_PROXY_MIN_SYNC_PERIOD_MS: "10",
  });
  assert.equal(defaults.code, 0, defaults.output);
  assert.equal(started, 4);
  assert.equal(stopped, 4);
  for (const [key, value, expected] of [
    ["KUBERNETES_SERVICE_PROXY_MODE", "other", /is not available/],
    ["KUBERNETES_SERVICE_PROXY_NODE_PORT_ADDRESSES", "10.0.0.0/8,", /comma-separated CIDRs/],
    ["KUBERNETES_SERVICE_PROXY_SYNC_INTERVAL_MS", "0", /must be a positive integer/],
    ["KUBERNETES_SERVICE_PROXY_REQUEST_TIMEOUT_MS", "not-a-number", /must be a positive integer/],
    ["KUBERNETES_SERVICE_PROXY_MIN_SYNC_PERIOD_MS", "9007199254740992", /must be a positive integer/],
    ["KUBERNETES_SERVICE_PROXY_API_TOKEN", "", /must provide a bearer token/],
  ] as const) {
    const result = await run(proxyMain, { ...base, [key]: value });
    assert.equal(result.code, 1, result.output);
    assert.match(result.output, expected);
  }
});

test("service proxy entrypoint selects Windows mode and rejects unsupported platforms", async (context) => {
  installStructuredLogging();
  context.mock.method(console, "log", () => {});
  let started = 0;
  context.mock.method(KubernetesServiceProxy.prototype, "run", async () => { started++; });
  context.mock.method(KubernetesServiceProxy.prototype, "stop", async () => {});
  try {
    context.mock.method(os, "platform", () => "win32");
    syncBuiltinESMExports();
    const windows = await run(proxyMain, {
      KUBERNETES_API_TOKEN: "windows-test-token",
      KUBERNETES_SERVICE_PROXY_WINDOWS_NETWORK: "vnet",
      KUBERNETES_SERVICE_PROXY_WINDOWS_SOURCE_VIP: "192.0.2.10",
      KUBERNETES_SERVICE_PROXY_WINDOWS_DSR: "true",
    });
    assert.equal(windows.code, 0, windows.output);
    assert.equal(started, 1);
    const fallbackNetwork = await run(proxyMain, {
      KUBERNETES_API_TOKEN: "windows-test-token",
      KUBE_NETWORK: "legacy-vnet",
    });
    assert.equal(fallbackNetwork.code, 0, fallbackNetwork.output);
    assert.equal(started, 2);
    const defaultNetwork = await run(proxyMain, { KUBERNETES_API_TOKEN: "windows-test-token" });
    assert.equal(defaultNetwork.code, 1, defaultNetwork.output);
    assert.match(defaultNetwork.output, /Windows HCN network name must be set/);
    assert.equal(started, 2);
    const windowsNodePorts = await run(proxyMain, {
      KUBERNETES_API_TOKEN: "windows-test-token",
      KUBERNETES_SERVICE_PROXY_MODE: "kernelspace",
      KUBERNETES_SERVICE_PROXY_NODE_PORT_ADDRESSES: "10.0.0.0/8",
    });
    assert.equal(windowsNodePorts.code, 1);
    assert.match(windowsNodePorts.output, /node port address filtering is unavailable/i);
    const linuxModeOnWindows = await run(proxyMain, {
      KUBERNETES_API_TOKEN: "windows-test-token",
      KUBERNETES_SERVICE_PROXY_MODE: "iptables",
    });
    assert.equal(linuxModeOnWindows.code, 1);
    assert.match(linuxModeOnWindows.output, /is not available on win32/);

    context.mock.restoreAll();
    syncBuiltinESMExports();
    context.mock.method(os, "platform", () => "darwin");
    syncBuiltinESMExports();
    const unsupported = await run(proxyMain, { KUBERNETES_API_TOKEN: "test-token" });
    assert.equal(unsupported.code, 1);
    assert.match(unsupported.output, /requires a Linux or Windows node/);
  } finally {
    context.mock.restoreAll();
    syncBuiltinESMExports();
  }
});

test("service proxy entrypoint reports run and cleanup failures", { skip: process.platform !== "linux" }, async (context) => {
  installStructuredLogging();
  context.mock.method(console, "log", () => {});
  let errors = 0;
  context.mock.method(console, "error", () => { errors++; });
  context.mock.method(KubernetesServiceProxy.prototype, "run", async () => { throw new Error("proxy run failed"); });
  context.mock.method(KubernetesServiceProxy.prototype, "stop", async () => { throw new Error("proxy cleanup failed"); });
  const previousExitCode = process.exitCode;
  process.exitCode = undefined;
  try {
    const result = await run(proxyMain, { KUBERNETES_SERVICE_PROXY_API_TOKEN: "local-test-token" });
    assert.equal(result.code, 0, result.output);
    assert.equal(process.exitCode, 1);
    assert.equal(errors, 2);
  } finally {
    process.exitCode = previousExitCode;
  }
});
