import assert from "node:assert/strict";
import { mkdir, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import test, { type TestContext } from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { StaticPodManager } from "../../../src/node/static-pod-manager.js";
import { fakeRuntime, type ContainerBehaviour, type FakeRuntime } from "../../helpers/fake-container-runtime.js";

const sleep = (milliseconds: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, milliseconds));

async function until(condition: () => boolean, message: string): Promise<void> {
  for (const end = Date.now() + 5_000; !condition(); await sleep(5)) assert.ok(Date.now() < end, message);
}

/** The agent looks for work far more often than in production, so that a missing check shows quickly. */
async function setup(context: TestContext, behaviour: Record<string, ContainerBehaviour> = {}): Promise<FakeRuntime & { signal: AbortSignal }> {
  context.mock.method(console, "error", () => undefined);
  const fake = await fakeRuntime(behaviour), stop = new AbortController();
  const polling = setInterval(() => { void fake.runtime.probeDue(stop.signal); }, 20);
  context.after(async () => {
    clearInterval(polling);
    stop.abort();
    await sleep(20);
    await fake.close();
  });
  return Object.assign(fake, { signal: stop.signal });
}

function pod(containers: Array<Record<string, unknown>>, spec: Record<string, unknown> = {}): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod",
    metadata: { name: "web", namespace: "default", uid: "11111111-1111-4111-8111-111111111111", resourceVersion: "1" },
    spec: { nodeName: "node", automountServiceAccountToken: false, containers, ...spec } };
}

const condition = (status: Record<string, unknown> | undefined, type: string): unknown =>
  (status?.conditions as Array<{ type: string; status: string }> | undefined)?.find((entry) => entry.type === type)?.status;

async function staticPod(fake: FakeRuntime & { signal: AbortSignal }): Promise<{ manager: StaticPodManager; file: string; write(version: string): Promise<void> }> {
  const directory = join(fake.directory, "manifests"), file = join(directory, "etcd.json");
  await mkdir(directory);
  return { file, manager: new StaticPodManager(fake.api, fake.runtime, { nodeName: "node", manifestPath: directory }),
    write: (version) => writeFile(file, JSON.stringify({ apiVersion: "v1", kind: "Pod", metadata: { name: "etcd", namespace: "kube-system" },
      spec: { automountServiceAccountToken: false, containers: ["quick", "slow"].map((name) => ({ name, image: "etcd:" + version })) } })) };
}

test("a static Pod whose manifest is gone stops for good, although one container needs longer", async (context) => {
  const fake = await setup(context, { slow: { stopMs: 250 } });
  const { manager, file, write } = await staticPod(fake);
  await write("1");
  await manager.sync(fake.signal);
  assert.deepEqual(fake.running(), ["quick", "slow"]);
  await rm(file);
  await manager.sync(fake.signal);
  await sleep(100);
  assert.deepEqual(fake.started, ["quick", "slow"], "a container that stopped first must not start again");
  assert.deepEqual(fake.running(), []);
});

test("the new version of a static Pod never runs beside the old one", async (context) => {
  const fake = await setup(context, { slow: { stopMs: 150 } });
  const { manager, write } = await staticPod(fake);
  const versions = (): Array<string | undefined> => [...new Set([...fake.containers.values()]
    .filter(({ state }) => state === "CONTAINER_RUNNING").map(({ labels }) => labels["io.kubernetes.pod.uid"]))];
  let together = 0;
  const watching = setInterval(() => { if (versions().length > 1) together++; }, 5);
  context.after(() => clearInterval(watching));
  await write("1");
  await manager.sync(fake.signal);
  const [first] = versions();
  await write("2");
  await manager.sync(fake.signal);
  await sleep(100);
  assert.equal(versions().length, 1);
  assert.notDeepEqual(versions(), [first]);
  assert.equal(fake.running().length, 2);
  assert.equal(together, 0);
});

test("a node shutdown does not wait for an image pull or for a long deletion", async (context) => {
  for (const work of ["pull", "deletion"]) {
    const fake = await setup(context, { app: { stopMs: 60_000 } });
    let pulling = false;
    fake.override({
      imageStatus: async ({ image }: { image: { image: string } }) =>
        image.image === "missing:1" ? {} : { image: { id: "image", repo_tags: [], repo_digests: [] } },
      pullImage: (_request, options) => new Promise((_, reject) => {
        pulling = true;
        options?.signal?.addEventListener("abort", () => reject(new Error("canceled")), { once: true });
      }),
    });
    const current = pod([{ name: "app", image: "app:1" }, ...(work === "pull" ? [{ name: "late", image: "missing:1" }] : [])],
      { terminationGracePeriodSeconds: 3_600 });
    const background = [fake.runtime.reconcile(current, fake.signal).catch(() => undefined)];
    await until(() => fake.running().includes("app") && (work !== "pull" || pulling), "the container starts");
    if (work === "deletion") {
      background.push(fake.runtime.reconcile({ ...current, metadata: { ...current.metadata, resourceVersion: "9", deletionGracePeriodSeconds: 3_600,
        deletionTimestamp: new Date(Date.now() + 3_600_000).toISOString() } }, fake.signal).catch(() => undefined));
      await sleep(50);
    }
    const start = performance.now();
    await fake.runtime.shutdownPod(current.metadata.uid!, 1, fake.signal);
    assert.ok(performance.now() - start < 3_000, "the Pod gets the time of the shutdown, not its own");
    assert.deepEqual(fake.running(), [], work);
    await Promise.all(background);
  }
});

test("a Pod runs while its container restarts, and is pending until every container has run once", async (context) => {
  const crashing = await setup(context, { app: { lifeMs: 30 } });
  await crashing.runtime.reconcile(pod([{ name: "app", image: "app:1" }]), crashing.signal);
  const waiting = (status: Record<string, unknown> | undefined): boolean =>
    (status?.containerStatuses as Array<{ state?: { waiting?: { reason?: string } } }> | undefined)?.some((entry) => entry.state?.waiting?.reason === "CrashLoopBackOff") === true;
  await until(() => crashing.statuses.some(waiting), "the container waits for its next start");
  assert.equal(crashing.statuses.find(waiting)?.phase, "Running");

  const incomplete = await setup(context);
  incomplete.override({
    imageStatus: async ({ image }: { image: { image: string } }) =>
      image.image === "missing:1" ? {} : { image: { id: "image", repo_tags: [], repo_digests: [] } },
    pullImage: async () => { throw new Error("not found"); },
  });
  await incomplete.runtime.reconcile(pod([{ name: "app", image: "app:1" }, { name: "other", image: "missing:1" }]), incomplete.signal);
  await until(() => incomplete.running().includes("app") && incomplete.statuses.length > 0, "the first container starts");
  assert.equal(incomplete.statuses.at(-1)?.phase, "Pending");
});

test("a Pod keeps its status while the container runtime is away", async (context) => {
  const fake = await setup(context), current = pod([{ name: "app", image: "app:1" }]);
  await fake.runtime.reconcile(current, fake.signal);
  await until(() => condition(fake.statuses.at(-1), "Ready") === "True", "the Pod becomes ready");
  const written = fake.statuses.length;
  let away = true, refused = 0;
  const cri = (fake.runtime as unknown as { cri: Record<string, (...args: unknown[]) => Promise<unknown>> }).cri;
  const calls = Object.fromEntries(Object.entries(cri).map(([name, call]) => [name, async (...args: unknown[]) => {
    if (!away) return call(...args);
    refused++;
    throw Object.assign(new Error("14 UNAVAILABLE: No connection established"), { code: 14 });
  }]));
  fake.override(calls);
  await fake.runtime.reconcile({ ...current, metadata: { ...current.metadata, resourceVersion: "50" } }, fake.signal);
  await until(() => refused > 0, "the agent asks the runtime");
  await sleep(100);
  for (const status of fake.statuses.slice(written)) {
    assert.equal(status.phase, "Running");
    assert.equal(condition(status, "Ready"), "True");
  }
  away = false;
  await sleep(1_200);
  assert.equal(condition(fake.statuses.at(-1), "Ready"), "True");
  assert.deepEqual(fake.started, ["app"], "the container was never restarted");
});
