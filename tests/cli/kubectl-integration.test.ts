import assert from "node:assert/strict";
import { execFile, spawnSync } from "node:child_process";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { promisify } from "node:util";
import { record } from "../../src/api/json.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";

const execute = promisify(execFile);
const kubectlAvailable = spawnSync("kubectl", ["version", "--client"], { stdio: "ignore" }).status === 0 &&
  spawnSync("openssl", ["version"], { stdio: "ignore" }).status === 0;

test("kubectl applies and edits ConfigMaps and updates a Pod image", { skip: !kubectlAvailable, timeout: 60_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "cluster-kubectl-"));
  const certificate = join(directory, "certificate.pem");
  const key = join(directory, "key.pem");
  await execute("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", certificate,
    "-days", "1", "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1"]);
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "integration-token",
    tlsCertificateFile: certificate, tlsKeyFile: key });
  await server.listen();
  const nativeServer = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = nativeServer.address();
  assert.ok(address !== null && typeof address !== "string");
  const args = ["--server=https://127.0.0.1:" + address.port, "--token=integration-token", "--certificate-authority=" + certificate,
    "--kubeconfig=/dev/null", "--cache-dir=" + directory];
  const manifest = join(directory, "configmap.json");
  const editor = join(directory, "editor.cjs");
  const manifestFor = (value: string) => JSON.stringify({
    apiVersion: "v1", kind: "ConfigMap", metadata: { name: "settings", namespace: "default" }, data: { value },
  });
  try {
    await writeFile(manifest, manifestFor("one"));
    await execute("kubectl", [...args, "apply", "--server-side", "--field-manager=integration", "-f", manifest]);
    await writeFile(manifest, manifestFor("two"));
    await execute("kubectl", [...args, "apply", "--server-side", "--field-manager=integration", "-f", manifest]);
    await writeFile(editor, 'const fs = require("node:fs"); const file = process.argv[2]; fs.writeFileSync(file, fs.readFileSync(file, "utf8").replace("value: two", "value: three"));\n');
    await execute("kubectl", [...args, "edit", "configmap", "settings", "-n", "default"], {
      env: { ...process.env, KUBE_EDITOR: `${process.execPath} ${editor}` },
    });
    const result = await execute("kubectl", [...args, "get", "configmap", "settings", "-n", "default", "-o", "json"]);
    const object: unknown = JSON.parse(result.stdout);
    assert.equal(record(record(object)?.data)?.value, "three");
    const table = await execute("kubectl", [...args, "get", "configmap", "settings", "-n", "default"]);
    assert.match(table.stdout, /NAME\s+DATA\s+AGE/);
    assert.match(table.stdout, /settings\s+1\s+/);
    await writeFile(manifest, JSON.stringify({
      apiVersion: "v1", kind: "ConfigMap", metadata: { name: "client-settings", namespace: "default" }, data: { value: "one" },
    }));
    await execute("kubectl", [...args, "apply", "-f", manifest]);
    await writeFile(manifest, JSON.stringify({
      apiVersion: "v1", kind: "ConfigMap", metadata: { name: "client-settings", namespace: "default" }, data: { value: "two" },
    }));
    await execute("kubectl", [...args, "apply", "-f", manifest]);
    const clientResult = await execute("kubectl", [...args, "get", "configmap", "client-settings", "-n", "default", "-o", "json"]);
    const clientObject: unknown = JSON.parse(clientResult.stdout);
    assert.equal(record(record(clientObject)?.data)?.value, "two");
    await writeFile(manifest, JSON.stringify({
      apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default" },
      spec: { containers: [{ name: "app", image: "example:v1" }] },
    }));
    await execute("kubectl", [...args, "create", "-f", manifest]);
    await execute("kubectl", [...args, "set", "image", "pod/web", "app=example:v2", "-n", "default"]);
    const image = await execute("kubectl", [...args, "get", "pod/web", "-n", "default", "-o", "jsonpath={.spec.containers[0].image}"]);
    assert.equal(image.stdout, "example:v2");
    const wide = await execute("kubectl", [...args, "get", "pod/web", "-n", "default", "-o", "wide"]);
    assert.match(wide.stdout, /NAME\s+READY\s+STATUS\s+RESTARTS\s+AGE\s+IP\s+NODE/);
  } finally {
    await server.close();
    await rm(directory, { recursive: true, force: true });
  }
});
