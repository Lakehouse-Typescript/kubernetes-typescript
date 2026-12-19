import assert from "node:assert/strict";
import test from "node:test";
import { KubeApiServer } from "../src/server/kube-api-server.js";
import { decodeKubernetesProtobuf, encodeKubernetesProtobuf } from "../src/api/kubernetes-protobuf.js";
import type { KubernetesObject } from "../src/api/types.js";

test("binding preserves Pod generation while ephemeral container changes advance it", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test-token" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = "http://127.0.0.1:" + port;
  const headers = { authorization: "Bearer test-token", "content-type": "application/json" };
  const pods = "/api/v1/namespaces/default/pods";
  const request = async (path: string, method: string, body: unknown): Promise<Response> =>
    fetch(base + path, { method, headers, body: JSON.stringify(body) });
  try {
    const node = await request("/api/v1/nodes", "POST", {
      apiVersion: "v1", kind: "Node", metadata: { name: "worker" }, spec: {},
    });
    assert.equal(node.status, 201);
    const created = await request(pods, "POST", {
      apiVersion: "v1", kind: "Pod", metadata: { name: "app" },
      spec: { containers: [{ name: "app", image: "example/app" }] },
    });
    assert.equal(created.status, 201);
    assert.equal((await created.json() as KubernetesObject).metadata.generation, 1);
    const binding = await request(pods + "/app/binding", "POST", {
      apiVersion: "v1", kind: "Binding", metadata: { name: "app", namespace: "default" },
      target: { apiVersion: "v1", kind: "Node", name: "worker" },
    });
    assert.equal(binding.status, 201);
    const bound = await fetch(base + pods + "/app", { headers });
    const pod = await bound.json() as KubernetesObject;
    assert.equal(pod.spec?.nodeName, "worker");
    assert.equal(pod.metadata.generation, 1);
    pod.spec!.ephemeralContainers = [{ name: "debugger", image: "example/debug" }];
    const updated = await request(pods + "/app/ephemeralcontainers", "PUT", pod);
    assert.equal(updated.status, 200);
    assert.equal((await updated.json() as KubernetesObject).metadata.generation, 2);
    const protobuf = "application/vnd.kubernetes.protobuf";
    const read = await fetch(base + pods + "/app", { headers: { ...headers, accept: protobuf } });
    const decoded = decodeKubernetesProtobuf(Buffer.from(await read.arrayBuffer())) as unknown as KubernetesObject;
    const ephemeral = (decoded.spec?.ephemeralContainers as Record<string, unknown>[])[0]!;
    assert.equal(ephemeral.name, "debugger");
    assert.equal(ephemeral.image, "example/debug");
    const containers = decoded.spec!.ephemeralContainers as unknown[];
    containers.push({ name: "debugger2", image: "example/debug" });
    const wire = encodeKubernetesProtobuf(decoded);
    assert.ok(wire);
    const replaced = await fetch(base + pods + "/app/ephemeralcontainers", {
      method: "PUT", headers: { ...headers, "content-type": protobuf }, body: new Uint8Array(wire),
    });
    assert.equal(replaced.status, 200);
    assert.equal((await replaced.json() as KubernetesObject).metadata.generation, 3);
  } finally {
    await server.close();
    await server.store.close?.();
  }
});
