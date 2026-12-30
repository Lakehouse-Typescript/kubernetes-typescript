import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { generateKeyPairSync } from "node:crypto";
import { mkdtemp, writeFile, rm } from "node:fs/promises";
import { request as httpsRequest } from "node:https";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { rootCertificates } from "node:tls";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import test from "node:test";

const entrypoint = fileURLToPath(new URL("../../src/main.ts", import.meta.url));

async function availablePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve, reject) => server.once("error", reject).listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address !== null && typeof address !== "string");
  await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  return address.port;
}

function componentRequest(port: number, path: string): Promise<{ status: number; body: string }> {
  return new Promise((resolve, reject) => {
    const request = httpsRequest({ host: "127.0.0.1", port, path, rejectUnauthorized: false, agent: false,
      headers: { authorization: "Bearer local-test-token" } }, (response) => {
      const chunks: Buffer[] = [];
      response.on("data", (chunk: Buffer) => chunks.push(chunk));
      response.on("end", () => resolve({ status: response.statusCode ?? 0, body: Buffer.concat(chunks).toString() }));
      response.on("error", reject);
    });
    request.on("error", reject).end();
  });
}

function start(environment: NodeJS.ProcessEnv) {
  const child = spawn(process.execPath, ["--import", "tsx", entrypoint], { env: {
    PATH: process.env.PATH, HOME: process.env.HOME, NODE_V8_COVERAGE: process.env.NODE_V8_COVERAGE,
    ...environment,
  }, stdio: ["ignore", "pipe", "pipe"] });
  let output = "";
  child.stdout.on("data", (chunk: Buffer) => { output += chunk.toString(); });
  child.stderr.on("data", (chunk: Buffer) => { output += chunk.toString(); });
  const exit = new Promise<number | null>((resolve, reject) => {
    child.once("error", reject);
    child.once("exit", resolve);
  });
  return { child, exit, output: () => output };
}

test("cluster entrypoint starts and shuts down with an in-memory store", { timeout: 90_000 }, async () => {
  const port = await availablePort();
  const process = start({ KUBERNETES_STORAGE_BACKEND: "memory", KUBERNETES_API_BIND: "127.0.0.1",
    KUBERNETES_API_PORT: String(port), KUBERNETES_API_TOKEN: "local-test-token",
    KUBERNETES_CSI_CONTROLLER_ENDPOINTS: JSON.stringify({ "example.csi": "unix:///tmp/example-csi.sock" }),
    KUBERNETES_SCHEDULER_SECURE_PORT: "0", KUBERNETES_CONTROLLER_MANAGER_SECURE_PORT: "0",
    KUBERNETES_LEADER_ELECTION: "false", KUBERNETES_SHUTDOWN_GRACE_PERIOD_MS: "0",
    KUBERNETES_SHUTDOWN_WATCH_TERMINATION_GRACE_PERIOD_MS: "0" });
  try {
    const deadline = Date.now() + 60_000;
    while (!process.output().includes("API server listening")) {
      assert.equal(process.child.exitCode, null, process.output());
      if (Date.now() > deadline) assert.fail("cluster did not start: " + process.output());
      await delay(50);
    }
    const response = await fetch(`http://127.0.0.1:${port}/version`, { headers: { authorization: "Bearer local-test-token" } });
    assert.equal(response.status, 200, await response.clone().text());
    assert.equal(typeof (await response.json() as { gitVersion: string }).gitVersion, "string");
  } finally {
    process.child.kill("SIGTERM");
    const force = setTimeout(() => process.child.kill("SIGKILL"), 8000);
    try { assert.equal(await process.exit, 0, process.output()); } finally { clearTimeout(force); }
  }
});

test("cluster entrypoint starts elected controllers with configured lease identity", { timeout: 90_000 }, async () => {
  const port = await availablePort();
  const process = start({ KUBERNETES_STORAGE_BACKEND: "memory", KUBERNETES_API_BIND: "127.0.0.1",
    KUBERNETES_API_PORT: String(port), KUBERNETES_API_TOKEN: "local-test-token",
    KUBERNETES_EMULATION_VERSION: "1.36",
    KUBERNETES_FEATURE_GATES: "CoordinatedLeaderElection=true",
    KUBERNETES_RUNTIME_CONFIG: "coordination.k8s.io/v1beta1",
    KUBERNETES_SCHEDULER_SECURE_PORT: "0", KUBERNETES_CONTROLLER_MANAGER_SECURE_PORT: "0",
    KUBERNETES_LEADER_ELECTION: "true", KUBERNETES_LEADER_ELECTION_NAMESPACE: "election-tests",
    KUBERNETES_LEADER_ELECTION_IDENTITY: "entrypoint-test", KUBERNETES_LEADER_ELECTION_LEASE_DURATION_SECONDS: "5",
    KUBERNETES_LEADER_ELECTION_RENEW_DEADLINE_SECONDS: "3", KUBERNETES_LEADER_ELECTION_RETRY_PERIOD_SECONDS: "1",
    KUBERNETES_STORAGE_VERSION_MIGRATOR: "false", KUBERNETES_SNAPSHOT_COMMON_CONTROLLER: "false",
    KUBERNETES_SHUTDOWN_GRACE_PERIOD_MS: "0", KUBERNETES_SHUTDOWN_WATCH_TERMINATION_GRACE_PERIOD_MS: "0" });
  try {
    const deadline = Date.now() + 60_000;
    while (!process.output().includes("API server listening")) {
      assert.equal(process.child.exitCode, null, process.output());
      if (Date.now() > deadline) assert.fail("cluster did not start: " + process.output());
      await delay(50);
    }
    const response = await fetch(`http://127.0.0.1:${port}/version`, { headers: { authorization: "Bearer local-test-token" } });
    assert.equal(response.status, 200, await response.clone().text());
  } finally {
    process.child.kill("SIGTERM");
    const force = setTimeout(() => process.child.kill("SIGKILL"), 8000);
    try { assert.equal(await process.exit, 0, process.output()); } finally { clearTimeout(force); }
  }
});

test("cluster entrypoint closes the API server when a component port is unavailable", { timeout: 90_000 }, async () => {
  const apiPort = await availablePort();
  const occupied = createServer();
  await new Promise<void>((resolve, reject) => occupied.once("error", reject).listen(0, "127.0.0.1", resolve));
  const address = occupied.address();
  assert.ok(address !== null && typeof address !== "string");
  const process = start({ KUBERNETES_STORAGE_BACKEND: "memory", KUBERNETES_API_BIND: "127.0.0.1",
    KUBERNETES_API_PORT: String(apiPort), KUBERNETES_API_TOKEN: "local-test-token",
    KUBERNETES_SCHEDULER_SECURE_PORT: String(address.port), KUBERNETES_CONTROLLER_MANAGER_SECURE_PORT: "0",
    KUBERNETES_LEADER_ELECTION: "false" });
  const force = setTimeout(() => process.child.kill("SIGKILL"), 30_000);
  try {
    assert.equal(await process.exit, 1, process.output());
    assert.match(process.output(), /EADDRINUSE|address already in use/);
  } finally {
    clearTimeout(force);
    await new Promise<void>((resolve, reject) => occupied.close((error) => error ? reject(error) : resolve()));
  }
});

test("cluster entrypoint reports invalid configuration", { timeout: 90_000 }, async () => {
  for (const [environment, message] of [
    [{ KUBERNETES_API_PORT: "invalid" }, /KUBERNETES_API_PORT must be/],
    [{ KUBERNETES_CONCURRENT_SERVICE_ENDPOINT_SYNCS: "51" }, /must be between 1 and 50/],
    [{ KUBERNETES_RUNTIME_CONFIG_EMULATION_FORWARD_COMPATIBLE: "sometimes" }, /must be true or false/],
  ] as Array<[NodeJS.ProcessEnv, RegExp]>) {
    const process = start({ KUBERNETES_STORAGE_BACKEND: "memory", ...environment });
    assert.equal(await process.exit, 1, process.output());
    assert.match(process.output(), message);
  }
});

test("cluster entrypoint reports invalid CSI endpoint configuration", { timeout: 90_000 }, async () => {
  const port = await availablePort();
  for (const [value, message] of [
    ["{", /must be a JSON object/], ["[]", /must be a JSON object of driver names/],
    [JSON.stringify({ "example.csi": "" }), /must be non-empty Unix socket endpoints/],
    [JSON.stringify({ "": "unix:///tmp/example-csi.sock" }), /must be non-empty Unix socket endpoints/],
    [JSON.stringify({ "example.csi": 1 }), /must be non-empty Unix socket endpoints/],
  ] as const) {
    const process = start({ KUBERNETES_STORAGE_BACKEND: "memory", KUBERNETES_API_PORT: String(port),
      KUBERNETES_API_BIND: "127.0.0.1", KUBERNETES_API_TOKEN: "local-test-token", KUBERNETES_CSI_CONTROLLER_ENDPOINTS: value });
    const force = setTimeout(() => process.child.kill("SIGKILL"), 60_000);
    try {
      assert.equal(await process.exit, 1, process.output());
      assert.match(process.output(), message);
    } finally { clearTimeout(force); }
  }
});

test("cluster entrypoint runs configured CIDR, CA and service-account controllers", { timeout: 90_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "cluster-entrypoint-"));
  const ca = join(directory, "ca.crt"), key = join(directory, "signing.key");
  const signingKey = generateKeyPairSync("rsa", { modulusLength: 2048,
    privateKeyEncoding: { type: "pkcs8", format: "pem" }, publicKeyEncoding: { type: "spki", format: "pem" } }).privateKey;
  await writeFile(ca, rootCertificates[0]!);
  await writeFile(key, signingKey, { mode: 0o600 });
  const port = await availablePort();
  let schedulerPort = await availablePort();
  while (schedulerPort === port) schedulerPort = await availablePort();
  let controllerPort = await availablePort();
  while (controllerPort === port || controllerPort === schedulerPort) controllerPort = await availablePort();
  const process = start({ KUBERNETES_STORAGE_BACKEND: "memory", KUBERNETES_API_BIND: "127.0.0.1",
    KUBERNETES_API_PORT: String(port), KUBERNETES_API_TOKEN: "local-test-token",
    KUBERNETES_SCHEDULER_SECURE_PORT: String(schedulerPort), KUBERNETES_CONTROLLER_MANAGER_SECURE_PORT: String(controllerPort),
    KUBERNETES_LEADER_ELECTION: "false", KUBERNETES_SHUTDOWN_GRACE_PERIOD_MS: "0",
    KUBERNETES_SHUTDOWN_WATCH_TERMINATION_GRACE_PERIOD_MS: "0", KUBERNETES_NODE_CIDR_ALLOCATION: "true",
    KUBERNETES_NODE_CIDR_CLUSTER_CIDRS: "10.244.0.0/16", KUBERNETES_NODE_CIDR_IPV4_MASK: "24",
    KUBERNETES_GENERIC_WORKLOAD: "true", KUBERNETES_ROOT_CA_FILE: ca, KUBERNETES_CSI_CONTROLLER_ENDPOINTS: "{}",
    KUBERNETES_SERVICE_ACCOUNT_SIGNING_KEY_FILE: key, KUBERNETES_SERVICE_ACCOUNT_ISSUER: "https://issuer.example.test" });
  const headers = { authorization: "Bearer local-test-token", "content-type": "application/json" };
  const api = `http://127.0.0.1:${port}/api/v1`;
  try {
    const deadline = Date.now() + 60_000;
    while (!process.output().includes("API server listening")) {
      assert.equal(process.child.exitCode, null, process.output());
      if (Date.now() > deadline) assert.fail("cluster did not start: " + process.output());
      await delay(50);
    }
    assert.equal((await componentRequest(schedulerPort, "/readyz")).status, 200);
    const metrics = await componentRequest(controllerPort, "/metrics");
    assert.equal(metrics.status, 200);
    assert.match(metrics.body, /pod_gc_collector_force_delete_pods_total/);
    assert.match(metrics.body, /endpoint_slice_mirroring_controller_/);
    const created = await fetch(api + "/nodes", { method: "POST", headers,
      body: JSON.stringify({ apiVersion: "v1", kind: "Node", metadata: { name: "worker" } }) });
    assert.equal(created.status, 201, await created.text());
    let assigned = false, published = false;
    while (!assigned || !published) {
      if (Date.now() > deadline) assert.fail("controllers did not reconcile: " + process.output());
      const node = await fetch(api + "/nodes/worker", { headers });
      const config = await fetch(api + "/namespaces/default/configmaps/kube-root-ca.crt", { headers });
      if (node.ok) assigned = (await node.json() as { spec?: { podCIDR?: string } }).spec?.podCIDR === "10.244.0.0/24";
      if (config.ok) published = typeof (await config.json() as { data?: Record<string, string> }).data?.["ca.crt"] === "string";
      await delay(50);
    }
  } finally {
    process.child.kill("SIGTERM");
    const force = setTimeout(() => process.child.kill("SIGKILL"), 8000);
    try { assert.equal(await process.exit, 0, process.output()); } finally {
      clearTimeout(force);
      await rm(directory, { recursive: true, force: true });
    }
  }
});
