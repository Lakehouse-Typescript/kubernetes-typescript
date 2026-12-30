import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { connect } from "node:net";
import test from "node:test";
import { applyServerSideApply, applyStrategicMergePatch } from "../../../src/api/patch.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

const opensslAvailable = spawnSync("openssl", ["version"], { stdio: "ignore" }).status === 0;
const pods = "/api/v1/namespaces/default/pods", maps = "/api/v1/namespaces/default/configmaps";
const merge = "application/merge-patch+json", apply = "application/apply-patch+yaml";

interface Answer { status: number; body: KubernetesObject & { message?: string } }
type Request = (method: string, path: string, body?: unknown, type?: string) => Promise<Answer>;

async function withServer(run: (request: Request, port: number) => Promise<void>): Promise<void> {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const { port } = (server as unknown as { server: { address(): { port: number } } }).server.address();
  try {
    await run(async (method, path, body, type = "application/json") => {
      const response = await fetch(`http://127.0.0.1:${port}${path}`, {
        method, headers: { authorization: "Bearer admin-token", ...(body === undefined ? {} : { "content-type": type }) },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }),
      });
      return { status: response.status, body: await response.json() as Answer["body"] };
    }, port);
  } finally { await server.close(); }
}

test("a client that resets an upgrade request does not stop the server", async () => {
  await withServer(async (request, port) => {
    for (const credentials of ["", "Authorization: Bearer admin-token\r\n"]) {
      for (let round = 0; round < 10; round++) {
        await new Promise<void>((resolve) => {
          const socket = connect(port, "127.0.0.1", () => {
            socket.write(`GET ${pods}/web/exec?command=ls HTTP/1.1\r\nHost: localhost\r\n${credentials}Connection: Upgrade\r\nUpgrade: websocket\r\n\r\n`);
            setTimeout(() => socket.resetAndDestroy(), round % 4);
          });
          socket.on("error", () => undefined).on("close", () => resolve());
        });
      }
    }
    assert.equal((await request("GET", pods)).status, 200);
  });
});

test("addresses in the status of a Pod and ranges of a Node cannot carry other text", async () => {
  await withServer(async (request) => {
    assert.equal((await request("POST", pods, {
      apiVersion: "v1", kind: "Pod", metadata: { name: "web" }, spec: { containers: [{ name: "app", image: "nginx" }] },
    })).status, 201);
    for (const status of [
      { podIP: "10.0.0.1\n-A INPUT -j ACCEPT" }, { podIPs: [{ ip: "10.0.0.1 -j ACCEPT" }] }, { hostIP: "a\nb" },
      { podIP: "fe80::1%eth0 -j ACCEPT" }, { podIP: "010.0.0.1" }, { podIPs: [{ ip: "10.0.0.1" }, { ip: "10.0.0.2" }] },
    ]) assert.equal((await request("PATCH", pods + "/web/status", { status }, merge)).status, 422, JSON.stringify(status));
    const accepted = await request("PATCH", pods + "/web/status", { status: { podIP: "10.0.0.1", podIPs: [{ ip: "10.0.0.1" }, { ip: "fd00::1" }] } }, merge);
    assert.equal(accepted.status, 200, accepted.body.message);

    const node = (name: string, spec: object) => request("POST", "/api/v1/nodes", { apiVersion: "v1", kind: "Node", metadata: { name }, spec });
    assert.equal((await node("bad", { podCIDR: "10.0.0.0/24\n-A FORWARD -j ACCEPT" })).status, 422);
    const created = await node("good", { podCIDR: "10.0.0.0/24" });
    assert.equal(created.status, 201, created.body.message);
    assert.deepEqual(created.body.spec?.podCIDRs, ["10.0.0.0/24"]);
  });
});

test("a certificate for the client signer cannot ask for the group that can do everything", { skip: !opensslAvailable }, async () => {
  await withServer(async (request) => {
    const sign = (name: string, subject: string, signerName = "kubernetes.io/kube-apiserver-client") => {
      const pem = execFileSync("openssl", ["req", "-new", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes", "-keyout", "/dev/null", "-subj", subject], { stdio: ["ignore", "pipe", "ignore"] });
      return request("POST", "/apis/certificates.k8s.io/v1/certificatesigningrequests", {
        apiVersion: "certificates.k8s.io/v1", kind: "CertificateSigningRequest", metadata: { name },
        spec: { signerName, usages: ["client auth"], request: pem.toString("base64") },
      });
    };
    for (const [name, subject] of [["only", "/O=system:masters/CN=x"], ["second", "/O=team/O=system:masters/CN=x"]] as const) {
      const refused = await sign(name, subject);
      assert.equal(refused.status, 403);
      assert.match(refused.body.message ?? "", /signer with system:masters group is not allowed/);
    }
    assert.equal((await sign("team", "/O=team/CN=system:masters")).status, 201);
    assert.equal((await sign("other-signer", "/O=system:masters/CN=x", "example.com/signer")).status, 201);
  });
});

test("a write that changes nothing keeps the version, and an applied version is a precondition", async () => {
  await withServer(async (request) => {
    const created = await request("POST", maps, { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "plain" }, data: { a: "1" } });
    const version = created.body.metadata.resourceVersion;
    const patched = await request("PATCH", maps + "/plain", { data: { a: "1" } }, merge);
    const replaced = await request("PUT", maps + "/plain", patched.body);
    assert.deepEqual([patched.body.metadata.resourceVersion, replaced.body.metadata.resourceVersion], [version, version]);
    assert.deepEqual(replaced.body.metadata.managedFields, created.body.metadata.managedFields);

    const applied = (data: object, metadata: object = {}) => request("PATCH", maps + "/applied?fieldManager=tool",
      { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "applied", ...metadata }, data }, apply);
    const first = await applied({ a: "1" }), again = await applied({ a: "1" }), old = first.body.metadata.resourceVersion;
    assert.equal(again.body.metadata.resourceVersion, old);
    const changed = await applied({ a: "2" }, { resourceVersion: old });
    assert.equal(changed.status, 200, changed.body.message);
    assert.notEqual(changed.body.metadata.resourceVersion, old);
    assert.equal((await applied({ a: "3" }, { resourceVersion: old })).status, 409);
    const uid = "11111111-1111-1111-1111-111111111111";
    assert.equal((await applied({ a: "3" }, { uid })).status, 422, "the uid of an existing object cannot change");
    assert.equal((await request("PATCH", maps + "/absent?fieldManager=tool",
      { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "absent", uid }, data: {} }, apply)).status, 409);
    assert.deepEqual((await request("GET", maps + "/applied")).body.data, { a: "2" });
  });
});

test("applying and patching large lists takes time in proportion to their size", () => {
  const resource = new ResourceRegistry().getByPlural("deployments", "apps")!;
  const deployment = (size: number, value: string): KubernetesObject => ({
    apiVersion: "apps/v1", kind: "Deployment", metadata: { name: "web", namespace: "default" },
    spec: { template: { spec: { containers: [{ name: "app", image: "nginx", env: Array.from({ length: size }, (_entry, index) => ({ name: "E" + index, value })) }] } } },
  });
  const cost = (size: number): number => {
    const started = process.cpuUsage(), applied = applyServerSideApply(undefined, deployment(size, "1"), resource, "tool", false);
    applyServerSideApply(applied, deployment(size, "2"), resource, "tool", false);
    applyStrategicMergePatch(applied, deployment(size, "3"), resource);
    return process.cpuUsage(started).user;
  };
  cost(500);
  const small = Math.min(cost(500), cost(500), cost(500)), large = Math.min(cost(5_000), cost(5_000));
  assert.ok(large < small * 40, `10 times the entries took ${(large / small).toFixed(1)} times as long`);
});

test("an apply that gives up a list key gets it back from the defaults", async () => {
  await withServer(async (request) => {
    const path = "/api/v1/namespaces/default/services/web?fieldManager=tool";
    const service = (port: object): object => ({ apiVersion: "v1", kind: "Service", metadata: { name: "web" }, spec: { ports: [port] } });
    assert.equal((await request("PATCH", path, service({ port: 80, protocol: "TCP" }), apply)).status, 201);
    const applied = await request("PATCH", path, service({ port: 80 }), apply);
    assert.equal(applied.status, 200, applied.body.message);
    assert.deepEqual(applied.body.spec?.ports, [{ port: 80, protocol: "TCP", targetPort: 80 }]);
  });
});

test("kubectl moves from client-side to server-side apply without conflicts", async () => {
  await withServer(async (request) => {
    const annotation = "kubectl.kubernetes.io/last-applied-configuration";
    const map = (data: Record<string, string>): KubernetesObject => ({ apiVersion: "v1", kind: "ConfigMap", metadata: { name: "settings" }, data });
    const first = map({ color: "red", size: "1" });
    assert.equal((await request("POST", maps + "?fieldManager=kubectl-client-side-apply",
      { ...first, metadata: { name: "settings", annotations: { [annotation]: JSON.stringify(first) } } })).status, 201);
    assert.equal((await request("PATCH", maps + "/settings?fieldManager=editor", { data: { size: "2" } }, merge)).status, 200);

    const refused = await request("PATCH", maps + "/settings?fieldManager=kubectl", map({ color: "blue", size: "3" }), apply);
    assert.equal(refused.status, 409);
    assert.equal(refused.body.message, 'Apply failed with 1 conflict: conflict with "editor" using v1: .data.size');
    const other = await request("PATCH", maps + "/settings?fieldManager=other", map({ color: "blue", size: "2" }), apply);
    assert.equal(other.status, 409, "only kubectl may take over what kubectl applied");

    const applied = await request("PATCH", maps + "/settings?fieldManager=kubectl", map({ color: "blue", size: "2" }), apply);
    assert.equal(applied.status, 200, applied.body.message);
    assert.deepEqual(applied.body.data, { color: "blue", size: "2" });
    assert.deepEqual(JSON.parse(applied.body.metadata.annotations![annotation]!), map({ color: "blue", size: "2" }));
  });
});
