import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { ImageGarbageCollector } from "../../../src/node/image-garbage-collector.js";
import type { ImagePullRecords } from "../../../src/node/image-pull-records.js";
import type { CriV1Client } from "../../../src/runtime/cri-client.js";

function client(options: {
  images?: unknown[];
  containers?: unknown[];
  statuses?: Record<string, unknown>;
  remove?: (request: unknown) => Promise<unknown> | unknown;
} = {}) {
  const removed: unknown[] = [];
  const value = {
    async listImages() { return { images: options.images ?? [] }; },
    async listContainers() { return { containers: options.containers ?? [] }; },
    async containerStatus({ container_id }: { container_id: string }) {
      return options.statuses?.[container_id] ?? { status: {} };
    },
    async removeImage(request: unknown) {
      removed.push(request);
      return options.remove?.(request);
    },
  } as unknown as CriV1Client;
  return { cri: value, removed };
}

function pod(spec: unknown, phase?: string): KubernetesObject {
  return {
    apiVersion: "v1",
    kind: "Pod",
    metadata: { name: "work" },
    ...(phase === undefined ? {} : { status: { phase } }),
    spec: spec as Record<string, unknown> | undefined,
  };
}

const pressure = { capacityBytes: 100n, availableBytes: 0n };

test("image collector validates option bounds and shares concurrent inventory reads", async () => {
  const { cri } = client();
  assert.throws(() => new ImageGarbageCollector(cri, { highThresholdPercent: 101 }), /high threshold/);
  assert.throws(() => new ImageGarbageCollector(cri, { lowThresholdPercent: -1 }), /low threshold/);
  assert.throws(() => new ImageGarbageCollector(cri, { minimumAgeMs: 1.5 }), /minimum age/);
  assert.throws(() => new ImageGarbageCollector(cri, { minimumAgeMs: -1 }), /minimum age/);
  assert.throws(() => new ImageGarbageCollector(cri, { minimumAgeMs: 20, maximumAgeMs: -1 }), /maximum age/);
  assert.throws(() => new ImageGarbageCollector(cri, { minimumAgeMs: 20, maximumAgeMs: 1 }), /maximum age/);

  let now = 1_000;
  let imageCalls = 0;
  let releaseImages: ((value: { images: unknown[] }) => void) | undefined;
  const pending = client();
  pending.cri.listImages = (async () => {
    imageCalls++;
    if (imageCalls > 1) return { images: [] };
    return await new Promise<{ images: unknown[] }>((resolve) => { releaseImages = resolve; });
  }) as unknown as CriV1Client["listImages"];
  const collector = new ImageGarbageCollector(pending.cri, { minimumAgeMs: 0 }, undefined, () => now);
  const first = collector.collectIfNeeded([], undefined);
  const second = collector.collectIfNeeded([], undefined);
  assert.equal(imageCalls, 1);
  releaseImages?.({ images: [] });
  await Promise.all([first, second]);
  now++;
  await collector.collectIfNeeded([], undefined);
  assert.equal(imageCalls, 2);

  const disabledPressure = new ImageGarbageCollector(cri, {
    highThresholdPercent: 100, lowThresholdPercent: 80, minimumAgeMs: 0,
  }, undefined, () => now);
  assert.equal((await disabledPressure.collectIfNeeded([], pressure)).triggered, false);

  const zeroTarget = new ImageGarbageCollector(cri, {
    highThresholdPercent: 100, lowThresholdPercent: 99, minimumAgeMs: 0, maximumAgeMs: 1,
  }, undefined, () => now);
  assert.equal((await zeroTarget.collectIfNeeded([], { capacityBytes: 1n, availableBytes: 0n })).triggered, true);
});

test("image references cover digests, default registries, terminal Pods and malformed CRI data", async () => {
  const { cri, removed } = client({
    images: [
      null,
      { id: 5, size: 1 },
      { id: "", size: 1 },
      { id: "image-busybox", repo_tags: ["busybox:latest"], size: 10 },
      { id: "image-alpine", repo_tags: "index.docker.io/library/alpine:latest", size: "10" },
      { id: "image-digest", repo_digests: ["example/repo@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"], size: 10 },
      { id: "image-raw-digest", repo_tags: ["sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"], size: 10 },
      { id: "image-tag", repo_tags: ["docker://example/team/app"], size: 10 },
      { id: "image-no-size", repo_tags: ["example/no-size:v1"] },
      { id: "orphan-number", repo_tags: ["example/orphan:v1"], size: 12.9 },
      { id: "orphan-invalid", repo_tags: ["example/invalid:v1"], size: "not-a-size" },
      { id: "orphan-negative", repo_tags: ["example/negative:v1"], size: -4 },
    ],
    containers: [
      null,
      { state: "CONTAINER_EXITED", id: "done" },
      { state: 2, id: "done-numeric" },
      { id: 7, image_id: "image-busybox" },
      { id: "empty-mounts", image_id: "image-busybox" },
    ],
    statuses: { "empty-mounts": { status: { mounts: "malformed" } } },
  });
  const collector = new ImageGarbageCollector(cri, { minimumAgeMs: 0 }, undefined, () => 500_000);
  const live = pod({
    containers: [{ image: "busybox" }, { image: "" }, null],
    initContainers: [
      { image: "example/repo@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" },
      { image: "index.docker.io/library/alpine" },
      { image: "docker.io/alpine" },
      { image: "docker://" },
      { image: ":tag" },
      { image: "@sha256:cccccccccccccccccccccccccccccccc" },
    ],
    ephemeralContainers: [{ image: "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb" }],
    volumes: [{ image: { reference: "docker://example/team/app" } }, null],
  });
  const terminal = pod({ containers: [{ image: "example/orphan:v1" }] }, "Succeeded");
  const failed = pod({ containers: [{ image: "example/invalid:v1" }] }, "Failed");
  const incomplete = pod(undefined);
  const result = await collector.collectIfNeeded([live, terminal, failed, incomplete], pressure);
  assert.equal(result.removedImages, 4);
  assert.deepEqual(removed.map((request) => (request as { image: { image: string } }).image.image), [
    "image-no-size", "orphan-number", "orphan-invalid", "orphan-negative",
  ]);
});

test("image collection prunes old IDs and clamps capacity availability", async () => {
  let images: unknown[] = [{ id: "tracked", repo_tags: ["busybox:latest"], size: 1 }];
  const { cri } = client();
  cri.listImages = (async () => ({ images })) as unknown as CriV1Client["listImages"];
  const collector = new ImageGarbageCollector(cri, {}, undefined, () => 500_000);
  await collector.collectIfNeeded([pod({ containers: [{ image: "busybox" }] })], undefined);
  images = [];
  await collector.collectIfNeeded([], { capacityBytes: 100n, availableBytes: 200n });
  const defaultAges = new ImageGarbageCollector(cri, {}, undefined, () => 600_000);
  assert.equal((await defaultAges.collectIfNeeded([], { capacityBytes: 100n, availableBytes: 200n })).triggered, false);
});

test("image removal failures, cancellation and pull-record pruning stay isolated", async () => {
  const originalWarn = console.warn;
  const originalInfo = console.info;
  const warnings: string[] = [];
  console.warn = (...values: unknown[]) => warnings.push(values.map(String).join(" "));
  console.info = () => {};
  try {
    let now = 1_000_000;
    let pruneCalls = 0;
    const records = {
      enabled: true,
      prune() {
        pruneCalls++;
        if (pruneCalls === 1) throw new Error("prune unavailable");
      },
    } as unknown as ImagePullRecords;
    const { cri, removed } = client({
      images: [
        { id: "first", size: "20" },
        { id: "second", size: "20" },
      ],
      remove: (request) => {
        const image = (request as { image: { image: string } }).image.image;
        if (image === "first") throw new Error("first removal failed");
        throw "second removal failed";
      },
    });
    const collector = new ImageGarbageCollector(cri, { minimumAgeMs: 0, maximumAgeMs: 100 }, records, () => now);
    const failed = await collector.collectIfNeeded([], pressure);
    assert.equal(failed.removedImages, 0);
    assert.equal(removed.length, 2);
    assert.equal(pruneCalls, 1);
    assert.ok(warnings.some((message) => message.includes("first removal failed")));
    assert.ok(warnings.some((message) => message.includes("second removal failed")));
    assert.ok(warnings.some((message) => message.includes("Unable to prune image pull records")));

    now++;
    await collector.collectIfNeeded([], undefined);
    assert.equal(pruneCalls, 2);
    now++;
    await collector.collectIfNeeded([], undefined);
    assert.equal(pruneCalls, 2);

    let cancelledRemoveCalls = 0;
    const cancelledRuntime = client({
      images: [{ id: "cancelled", size: 10 }],
      remove: () => { cancelledRemoveCalls++; },
    });
    const cancelledCollector = new ImageGarbageCollector(cancelledRuntime.cri,
      { minimumAgeMs: 0, maximumAgeMs: 50 }, undefined, () => now);
    now += 51;
    const controller = new AbortController();
    controller.abort();
    const cancelled = await cancelledCollector.collectIfNeeded([], pressure, controller.signal);
    assert.equal(cancelled.removedImages, 0);
    assert.equal(cancelledRemoveCalls, 0);
  } finally {
    console.warn = originalWarn;
    console.info = originalInfo;
  }
});

test("image collection handles scoped and unscoped runtime image references", async () => {
  const { cri, removed } = client({
    images: [
      { id: "scoped", spec: { runtime_handler: "kata" }, size: 10 },
      { id: "unscoped", spec: {}, size: 10 },
    ],
    containers: [
      { id: "scoped-running", image_id: "scoped", image: { image: "scoped", runtime_handler: "kata" } },
      { id: "unscoped-running", image_id: "unscoped", image: { image: "unscoped" } },
    ],
    statuses: {
      "scoped-running": { status: { mounts: [{ image: { image: "scoped", runtime_handler: "kata" } }] } },
      "unscoped-running": { status: { mounts: [{ image: { image: "unscoped" } }] } },
    },
  });
  const collector = new ImageGarbageCollector(cri, { minimumAgeMs: 0, runtimeClassInImage: true }, undefined, () => 500_000);
  const result = await collector.collectIfNeeded([], pressure);
  assert.equal(result.removedImages, 0);
  assert.deepEqual(removed, []);
});
