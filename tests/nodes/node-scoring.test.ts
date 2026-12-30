import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import { imagesForNodeStatus } from "../../src/node/node-image-status.js";
import { balancedAllocationScore, feasibleNodeLimit, imageLocalityScores, nodesInZoneOrder } from "../../src/scheduler/node-scoring.js";

function node(name: string, images: unknown[]): KubernetesObject {
  return { apiVersion: "v1", kind: "Node", metadata: { name }, status: { images } };
}

test("balanced allocation rewards improvements and skips best-effort Pods", () => {
  const used = new Map([["cpu", 75n], ["memory", 25n]]);
  const capacity = new Map([["cpu", 100n], ["memory", 100n]]);
  assert.equal(balancedAllocationScore(used, new Map([["memory", 25n]]), capacity), 81);
  assert.equal(balancedAllocationScore(used, new Map(), capacity), 0);
});

test("image locality accounts for image spread and includes init and volume images", () => {
  const size = 600 * 1024 * 1024;
  const nodes = [
    node("a", [{ names: ["app:latest"], sizeBytes: size }, { names: ["init:latest"], sizeBytes: size }]),
    node("b", [{ names: ["app:latest"], sizeBytes: size }]),
  ];
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "p" },
    spec: { containers: [{ image: "app" }], initContainers: [{ image: "init" }],
      volumes: [{ image: { reference: "missing" } }] } };
  const scores = imageLocalityScores(pod, nodes);
  assert.ok((scores.get("a") ?? 0) > (scores.get("b") ?? 0));
  assert.equal(imageLocalityScores(pod, [node("c", [])]).get("c") ?? 0, 0);
});

test("node image inventory sorts, deduplicates names, and honors the limit", () => {
  const images = [
    { id: "small", repo_tags: [], repo_digests: [], size: "5" },
    { id: "large", repo_tags: ["app:latest"], repo_digests: ["app:latest", "app@sha256:abc"], size: "100" },
    { id: "invalid", repo_tags: [], repo_digests: [], size: "bad" },
  ];
  assert.deepEqual(imagesForNodeStatus(images, 1), [{ names: ["app:latest", "app@sha256:abc"], sizeBytes: 100 }]);
  assert.equal(imagesForNodeStatus(images, -1).length, 2);
  assert.deepEqual(imagesForNodeStatus(images, 0), []);
  assert.deepEqual(imagesForNodeStatus([{ id: "", repo_tags: [], repo_digests: [], size: "1" }], 1), []);
  assert.throws(() => imagesForNodeStatus([], -2), /maximum node status images/);
});

test("feasible node limits use the upstream minimum and adaptive percentage", () => {
  assert.equal(feasibleNodeLimit(50, 1, true), 50);
  assert.equal(feasibleNodeLimit(250, 1, true), 100);
  assert.equal(feasibleNodeLimit(250, 50, true), 125);
  assert.equal(feasibleNodeLimit(1_000, 0, true), 420);
  assert.equal(feasibleNodeLimit(10_000, 0, true), 500);
  assert.equal(feasibleNodeLimit(250, 100, false), 1);
  assert.equal(feasibleNodeLimit(0, 0, true), 0);
});

test("node traversal alternates zones", () => {
  const nodes = ["a1", "a2", "b1", "b2", "b3"].map((name) => ({
    ...node(name, []), metadata: { name, labels: { "topology.kubernetes.io/zone": name[0] ?? "" } },
  }));
  assert.deepEqual(nodesInZoneOrder(nodes).map((item) => item.metadata.name), ["a1", "b1", "a2", "b2", "b3"]);
});
