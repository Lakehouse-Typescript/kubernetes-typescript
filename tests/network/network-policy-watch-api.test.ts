import assert from "node:assert/strict";
import { createServer } from "node:http";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import { KubernetesApiClient } from "../../src/node/kubernetes-api-client.js";
import { NetworkPolicyAgent } from "../../src/node/network-policy-agent.js";

test("NetworkPolicy resumes healthy API watches and relists expired versions", { timeout: 15_000 }, async () => {
  const versions: string[] = [], snapshots: KubernetesObject[][] = [];
  let podVersion = "1", podLists = 0, sawPeerBeforeRelist = false;
  const pod = (name: string, version: string): KubernetesObject => ({ apiVersion: "v1", kind: "Pod", metadata: {
    name, namespace: "default", uid: name, resourceVersion: version, labels: { app: version },
  }, spec: { nodeName: "worker", containers: [{ name: "app", image: "example" }] }, status: { podIP: "10.0.0.1" } });
  const server = createServer((request, response) => {
    const url = new URL(request.url ?? "/", "http://localhost"), pods = url.pathname === "/api/v1/pods";
    response.setHeader("content-type", "application/json");
    if (url.searchParams.get("watch") !== "true") {
      if (pods) podLists++;
      response.end(JSON.stringify({ metadata: { resourceVersion: pods ? podVersion : "1" },
        items: pods ? [pod("web", podVersion), ...(podVersion === "3" ? [pod("peer", "2")] : [])] : [] }));
      return;
    }
    if (pods) {
      versions.push(url.searchParams.get("resourceVersion") ?? "");
      if (versions.length === 1) {
        podVersion = "2";
        response.end(JSON.stringify({ type: "MODIFIED", object: pod("web", "2") }) + "\n");
        return;
      }
      if (versions.length === 2) {
        podVersion = "3";
        const events = [
          ...(versions[1] === "1" ? [{ type: "MODIFIED", object: pod("web", "2") },
            { type: "ADDED", object: pod("peer", "2") }] : []),
          { type: "MODIFIED", object: pod("web", "3") },
        ];
        response.end(events.map((event) => JSON.stringify(event) + "\n").join(""));
        return;
      }
      if (versions.length === 3) {
        response.writeHead(410).end(JSON.stringify({ reason: "Expired", message: "version expired" }));
        return;
      }
    }
    response.writeHead(200).flushHeaders();
  });
  const controller = new AbortController();
  let running: Promise<void> | undefined;
  try {
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const address = server.address();
    assert.ok(address !== null && typeof address !== "string");
    const client = new KubernetesApiClient(`http://127.0.0.1:${address.port}`, "token");
    const agent = new NetworkPolicyAgent(client, "worker", [], { backend: { podProjection: "network-policy",
      async sync(_policies, _namespaces, pods) {
        snapshots.push(pods);
        if (podLists === 1 && pods.some((item) => item.metadata.uid === "peer")) sawPeerBeforeRelist = true;
      } } });
    await agent.initialize(controller.signal);
    running = agent.run(controller.signal);
    const deadline = Date.now() + 10_000;
    while (versions.length < 4 && Date.now() < deadline) await new Promise((resolve) => setTimeout(resolve, 10));
    assert.deepEqual(versions, ["1", "1", "2", "3"]);
    assert.equal(podLists, 2);
    assert.equal(sawPeerBeforeRelist, true);
    assert.equal(snapshots.at(-1)?.find((item) => item.metadata.uid === "web")?.metadata.labels?.app, "3");
  } finally {
    controller.abort();
    await running;
    server.closeAllConnections();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
});

test("watch bookmarks advance the completed revision checkpoint", async (context) => {
  const controller = new AbortController(), versions: string[] = [], types: string[] = [];
  context.mock.method(globalThis, "fetch", async (input: URL | RequestInfo) => {
    const url = new URL(String(input));
    versions.push(url.searchParams.get("resourceVersion") ?? "");
    if (versions.length > 1) { controller.abort(); return new Response(""); }
    const events = [{ type: "MODIFIED", object: { metadata: { resourceVersion: "2" } } },
      { type: "BOOKMARK", object: { metadata: { resourceVersion: "5" } } }];
    return new Response(events.map((event) => JSON.stringify(event) + "\n").join(""));
  });
  const client = new KubernetesApiClient("http://localhost", "token");
  for await (const event of client.watch("/api/v1/pods", { resourceVersion: "1" }, controller.signal, { replayLastRevision: true })) {
    types.push(event.type);
  }
  assert.deepEqual(versions, ["1", "5"]);
  assert.deepEqual(types, ["MODIFIED", "BOOKMARK"]);
  await assert.rejects(async () => {
    for await (const _event of client.watch("/api/v1/pods", {}, new AbortController().signal, { replayLastRevision: true })) { /* drain */ }
  }, /starting resource version/);
});
