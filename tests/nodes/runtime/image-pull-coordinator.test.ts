import assert from "node:assert/strict";
import test from "node:test";
import { ImagePullCoordinator } from "../../../src/node/image-pull-coordinator.js";

test("image pull failures back off per Pod and image and recover", async () => {
  let now = 0;
  let attempts = 0;
  const coordinator = new ImagePullCoordinator({ qps: 0 }, () => now);
  const fail = async () => { attempts++; throw new Error("registry unavailable"); };
  assert.deepEqual(await coordinator.attempt("pod", "image", fail), { reason: "ErrImagePull", message: "registry unavailable" });
  assert.equal((await coordinator.attempt("pod", "image", fail))?.reason, "ImagePullBackOff");
  assert.equal(attempts, 1);
  assert.deepEqual([...coordinator.duePods()], []);
  now = 10_000;
  assert.deepEqual([...coordinator.duePods()], ["pod"]);
  assert.equal((await coordinator.attempt("pod", "image", fail))?.reason, "ErrImagePull");
  now = 29_999;
  assert.equal((await coordinator.attempt("pod", "image", fail))?.reason, "ImagePullBackOff");
  assert.equal(await coordinator.attempt("other", "image", async () => {}), undefined);
  now = 30_000;
  assert.equal(await coordinator.attempt("pod", "image", async () => {}), undefined);
  assert.deepEqual([...coordinator.duePods()], []);
  assert.equal((await coordinator.attempt("pod", "image", fail))?.reason, "ErrImagePull");
  coordinator.clearPod("pod");
  assert.equal((await coordinator.attempt("pod", "image", fail))?.reason, "ErrImagePull");
});

test("image pulls are serialized by default and queued pulls can be aborted", async () => {
  const coordinator = new ImagePullCoordinator({ qps: 0 });
  let release!: () => void;
  let started!: () => void;
  const firstStarted = new Promise<void>((resolve) => { started = resolve; });
  const first = coordinator.attempt("first", "image", async () => {
    started();
    await new Promise<void>((resolve) => { release = resolve; });
  });
  await firstStarted;
  const controller = new AbortController();
  let secondStarted = false;
  const second = coordinator.attempt("second", "image", async () => { secondStarted = true; }, controller.signal);
  const third = coordinator.attempt("third", "image", async () => {});
  controller.abort();
  await assert.rejects(second);
  assert.equal(secondStarted, false);
  release();
  assert.equal(await first, undefined);
  assert.equal(await third, undefined);
});

test("parallel limits and registry rate limits follow node configuration", async () => {
  assert.throws(() => new ImagePullCoordinator({ serialize: true, maxParallel: 2 }), /serialization/);
  assert.throws(() => new ImagePullCoordinator({ maxParallel: 0 }), /positive/);
  assert.throws(() => new ImagePullCoordinator({ qps: -1 }), /non-negative/);
  let now = 0;
  const coordinator = new ImagePullCoordinator({ maxParallel: 2, qps: 2, burst: 2 }, () => now);
  let running = 0;
  let peak = 0;
  let release!: () => void;
  const gate = new Promise<void>((resolve) => { release = resolve; });
  const pull = async () => { peak = Math.max(peak, ++running); await gate; running--; };
  const first = coordinator.attempt("a", "image", pull);
  const second = coordinator.attempt("b", "image", pull);
  await new Promise<void>((resolve) => setImmediate(resolve));
  assert.equal(peak, 2);
  release();
  await Promise.all([first, second]);
  assert.match((await coordinator.attempt("c", "image", async () => {}))?.message ?? "", /QPS/);
  now = 10_500;
  assert.equal(await coordinator.attempt("c", "image", async () => {}), undefined);
});
