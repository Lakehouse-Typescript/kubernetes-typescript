import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

const entry = new URL("../../src/main.ts", import.meta.url).href;
let invocation = 0;

async function configurationError(environment: NodeJS.ProcessEnv): Promise<unknown> {
  const previous = process.env;
  process.env = { PATH: previous.PATH, HOME: previous.HOME, KUBERNETES_STORAGE_BACKEND: "unsupported", ...environment };
  try {
    await import(entry + "?case=" + ++invocation);
    assert.fail("expected configuration to fail before the server starts");
  } catch (error) { return error; }
  finally { process.env = previous; }
}

test("cluster configuration reports invalid values before starting the API server", async () => {
  const cases: Array<[NodeJS.ProcessEnv, RegExp]> = [
    [{ KUBERNETES_API_PORT: "65536" }, /KUBERNETES_API_PORT must be/],
    [{ KUBERNETES_API_PORT: "0" }, /KUBERNETES_API_PORT must be/],
    [{ KUBERNETES_API_ADVERTISE_PORT: "not-a-number" }, /KUBERNETES_API_ADVERTISE_PORT must be a positive integer/],
    [{ KUBERNETES_API_ADVERTISE_PORT: "0" }, /KUBERNETES_API_ADVERTISE_PORT must be a positive integer/],
    [{ KUBERNETES_API_EVENT_TTL_SECONDS: "-1" }, /must be a non-negative integer/],
    [{ KUBERNETES_SCHEDULER_SECURE_PORT: "65536" }, /must be a port/],
    [{ KUBERNETES_CONTROLLER_MANAGER_SECURE_PORT: "-1" }, /must be a non-negative integer/],
    [{ KUBERNETES_COMPONENT_TLS_CERT_FILE: "cert.pem" }, /COMPONENT_TLS_CERT_FILE and .*KEY_FILE must be set together/],
    [{ KUBERNETES_COMPONENT_TLS_CERT_FILE: "cert.pem", KUBERNETES_COMPONENT_TLS_KEY_FILE: "key.pem" }, /STORAGE_BACKEND must be etcd or memory/],
    [{ KUBERNETES_AUTHENTICATION_TOKEN_WEBHOOK_VERSION: "v2" }, /must be v1 or v1beta1/],
    [{ KUBERNETES_API_NODE_SCHEME: "other" }, /must be http or https/],
    [{ KUBERNETES_SHUTDOWN_SEND_RETRY_AFTER: "yes" }, /must be true or false/],
    [{ KUBERNETES_APF_QUEUE_WAIT_MS: "0" }, /must be a positive integer/],
    [{ KUBERNETES_STORAGE_BACKEND: "other" }, /STORAGE_BACKEND must be etcd or memory/],
    [{ KUBERNETES_GENERIC_WORKLOAD: "yes" }, /must be true or false/],
    [{ KUBERNETES_FEATURE_GATES: "GenericWorkload=true", KUBERNETES_GENERIC_WORKLOAD: "false" }, /conflicts with KUBERNETES_FEATURE_GATES/],
    [{ KUBERNETES_FEATURE_GATES: "invalid" }, /invalid feature gate entry/],
    [{ KUBERNETES_STORAGE_BACKEND: "etcd", ETCD_ENDPOINTS: "http://127.0.0.1:2379, ",
      ETCD_REQUEST_TIMEOUT_MS: "250", ETCD_COMPACTION_INTERVAL_MS: "0", ETCD_CA_FILE: "ca.pem",
      ETCD_CERT_FILE: "client.pem", ETCD_KEY_FILE: "client.key", ETCD_TLS_RELOAD_INTERVAL_MS: "invalid" },
    /ETCD_TLS_RELOAD_INTERVAL_MS must be a positive integer/],
  ];
  for (const [environment, expected] of cases) assert.match(String(await configurationError(environment)), expected);
});

test("cluster configuration validates storage encryption key files", async () => {
  const directory = await mkdtemp(join(tmpdir(), "cluster-configuration-"));
  const file = join(directory, "key.json");
  try {
    assert.match(String(await configurationError({ KUBERNETES_STORAGE_ENCRYPTION_KEY_FILES: file })), /KEY_FILE is required/);
    assert.match(String(await configurationError({ KUBERNETES_STORAGE_ENCRYPTION_KEY_FILE: file })), /could not read storage encryption key/);
    await writeFile(file, "not JSON");
    assert.match(String(await configurationError({ KUBERNETES_STORAGE_ENCRYPTION_KEY_FILE: file })), /could not read storage encryption key/);
    await writeFile(file, "null");
    assert.match(String(await configurationError({ KUBERNETES_STORAGE_ENCRYPTION_KEY_FILE: file })), /string id and key/);
    await writeFile(file, JSON.stringify({ id: "one" }));
    assert.match(String(await configurationError({ KUBERNETES_STORAGE_ENCRYPTION_KEY_FILE: file })), /string id and key/);
    await writeFile(file, JSON.stringify({ id: "one", key: "YWJj" }));
    assert.match(String(await configurationError({ KUBERNETES_STORAGE_ENCRYPTION_KEY_FILE: file })), /exactly 32 bytes/);
    await writeFile(file, JSON.stringify({ id: "one", key: Buffer.alloc(32, 1).toString("base64") }));
    assert.match(String(await configurationError({ KUBERNETES_STORAGE_BACKEND: "memory", KUBERNETES_STORAGE_ENCRYPTION_KEY_FILE: file })),
      /encryption is configured for the etcd backend/);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("cluster configuration reads and parses the encryption provider file", async () => {
  const directory = await mkdtemp(join(tmpdir(), "cluster-encryption-config-"));
  const file = join(directory, "encryption.yaml");
  try {
    assert.match(String(await configurationError({ KUBERNETES_ENCRYPTION_PROVIDER_CONFIG_FILE: file })),
      /could not read encryption provider configuration file/);
    await writeFile(file, "[");
    assert.match(String(await configurationError({ KUBERNETES_ENCRYPTION_PROVIDER_CONFIG_FILE: file })),
      /could not parse encryption provider configuration/);
  } finally { await rm(directory, { recursive: true, force: true }); }
});
