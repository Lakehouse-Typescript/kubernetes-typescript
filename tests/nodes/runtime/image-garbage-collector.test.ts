import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { ImageGarbageCollector } from "../../../src/node/image-garbage-collector.js";
import type { CriV1Client } from "../../../src/runtime/cri-client.js";

function runtime() {
  const images = [
    { id: "sha256:one", repo_tags: ["example/one:v1"], size: "30", pinned: false },
    { id: "sha256:two", repo_tags: ["example/two:v1"], size: "40", pinned: false },
    { id: "sha256:pinned", repo_tags: ["example/pinned:v1"], size: "50", pinned: true },
  ];
  const removed: string[] = [];
  const cri = {
    listImages: async () => ({ images: [...images] }),
    listContainers: async () => ({ containers: [] }),
    removeImage: async ({ image }: { image: { image: string } }) => {
      removed.push(image.image);
      const index = images.findIndex((entry) => entry.id === image.image);
      if (index >= 0) images.splice(index, 1);
    },
  } as unknown as CriV1Client;
  return { cri, images, removed };
}

test("image collection tracks use below pressure and honors minimum age and pinned images", async () => {
  let now = 1_000_000;
  const { cri, removed } = runtime();
  const collector = new ImageGarbageCollector(cri, { minimumAgeMs: 20 }, undefined, () => now);
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "pod" },
    spec: { containers: [{ name: "app", image: "example/one:v1" }] } };
  const low = { capacityBytes: 100n, availableBytes: 50n };
  const high = { capacityBytes: 100n, availableBytes: 10n };
  assert.equal((await collector.collectIfNeeded([pod], low)).triggered, false);
  now += 19;
  assert.equal((await collector.collectIfNeeded([pod], high)).removedImages, 0);
  now++;
  const result = await collector.collectIfNeeded([pod], high);
  assert.equal(result.removedImages, 1);
  assert.deepEqual(removed, ["sha256:two"]);
});

test("image age collection starts after uptime and preserves recently used images", async () => {
  let now = 1_000_000;
  const { cri, removed } = runtime();
  const collector = new ImageGarbageCollector(cri, { minimumAgeMs: 20, maximumAgeMs: 100 }, undefined, () => now);
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "pod" },
    spec: { containers: [{ name: "app", image: "example/one:v1" }] } };
  await collector.collectIfNeeded([pod], undefined);
  now += 100;
  await collector.collectIfNeeded([pod], undefined);
  assert.deepEqual(removed, []);
  now++;
  const result = await collector.collectIfNeeded([pod], undefined);
  assert.equal(result.removedImages, 1);
  assert.deepEqual(removed, ["sha256:two"]);
  now += 101;
  await collector.collectIfNeeded([], undefined);
  assert.deepEqual(removed, ["sha256:two", "sha256:one"]);
  assert.throws(() => new ImageGarbageCollector(cri, { minimumAgeMs: 20, maximumAgeMs: 20 }), /maximum age/);
  assert.throws(() => new ImageGarbageCollector(cri, { highThresholdPercent: 80, lowThresholdPercent: 80 }), /threshold/);
});

test("image volumes protect their images during collection", async () => {
  const { cri, removed } = runtime();
  const collector = new ImageGarbageCollector(cri, { minimumAgeMs: 0 }, undefined, () => 1_000_000);
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "pod" },
    spec: { volumes: [{ name: "assets", image: { reference: "example/two:v1" } }] } };
  await collector.collectIfNeeded([pod], { capacityBytes: 100n, availableBytes: 10n });
  assert.deepEqual(removed, ["sha256:one"]);
});

test("runtime image mounts protect the resolved image after a tag moves", async () => {
  const { cri, removed } = runtime();
  const withMounts = Object.assign(cri, {
    listContainers: async () => ({ containers: [{ id: "container", state: "CONTAINER_RUNNING" }] }),
    containerStatus: async () => ({ status: { mounts: [{ image: { image: "sha256:two" } }] } }),
  });
  const collector = new ImageGarbageCollector(withMounts, { minimumAgeMs: 0 }, undefined, () => 1_000_000);
  await collector.collectIfNeeded([], { capacityBytes: 100n, availableBytes: 10n });
  assert.deepEqual(removed, ["sha256:one"]);
});

test("image collection distinguishes runtime handlers for the same image ID", async () => {
  const { cri } = runtime();
  const removed: unknown[] = [];
  const scoped = Object.assign(cri, {
    listImages: async () => ({ images: [
      { id: "sha256:one", spec: { runtime_handler: "first" }, size: "30" },
      { id: "sha256:one", spec: { runtime_handler: "second" }, size: "40" },
    ] }),
    listContainers: async () => ({ containers: [{ id: "container", state: "CONTAINER_RUNNING",
      image_id: "sha256:one", image: { image: "sha256:one", runtime_handler: "first" } }] }),
    containerStatus: async () => ({ status: {} }),
    removeImage: async (request: unknown) => { removed.push(request); },
  });
  const collector = new ImageGarbageCollector(scoped, { minimumAgeMs: 0, runtimeClassInImage: true }, undefined, () => 1_000_000);
  await collector.collectIfNeeded([], { capacityBytes: 100n, availableBytes: 10n });
  assert.deepEqual(removed, [{ image: { image: "sha256:one", runtime_handler: "second" } }]);
});
