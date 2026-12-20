import assert from "node:assert/strict";
import { mkdir, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { dropDisabledProcMount, dropDisabledUserNamespaces, validateUserNamespaces } from "../src/api/pod-user-namespaces.js";
import type { KubernetesObject, StatusCause } from "../src/api/types.js";
import { PodUserNamespaces, validateUserNamespaceIdsPerPod } from "../src/node/pod-user-namespaces.js";

async function fixture(account = false) {
  const directory = await mkdtemp(join(tmpdir(), "pod-userns-"));
  const bin = join(directory, "bin"), pods = join(directory, "pods");
  await mkdir(bin);
  await writeFile(join(bin, "getent"), `#!/bin/sh\n${account ? "echo 'kubelet:x:1000:1000::/:/bin/false'" : "exit 2"}\n`, { mode: 0o755 });
  await writeFile(join(bin, "getsubids"), "#!/bin/sh\necho '0: kubelet 65536 131072'\n", { mode: 0o755 });
  const original = process.env.PATH;
  process.env.PATH = bin + ":" + (original ?? "");
  return { pods, async close() {
    if (original === undefined) delete process.env.PATH; else process.env.PATH = original;
    await rm(directory, { recursive: true, force: true });
  } };
}

test("Pod user namespace allocations are durable, exclusive and reusable", async () => {
  const f = await fixture(true);
  try {
    const allocations = new PodUserNamespaces(f.pods, 65_536, 2);
    const [a, b] = await Promise.all([allocations.getOrCreate("a"), allocations.getOrCreate("b")]);
    assert.deepEqual(a.uids, [{ host_id: 65_536, container_id: 0, length: 65_536 }]);
    assert.deepEqual(b.gids, [{ host_id: 131_072, container_id: 0, length: 65_536 }]);
    assert.equal((await stat(join(f.pods, "a", "userns"))).mode & 0o777, 0o600);
    assert.ok(JSON.parse(await readFile(join(f.pods, "a", "userns"), "utf8")) as unknown);
    await assert.rejects(allocations.getOrCreate("c"), /no user namespace ranges/);
    const restored = new PodUserNamespaces(f.pods, 65_536, 2);
    assert.deepEqual((await restored.allocatedPods()).sort(), ["a", "b"]);
    assert.equal(await restored.hasAllocation("a"), true);
    await restored.release("a");
    assert.equal(await restored.hasAllocation("a"), false);
    assert.deepEqual((await restored.getOrCreate("c")).uids, a.uids);
    await restored.release("unknown");
    await assert.rejects(restored.getOrCreate("../escape"), /invalid Pod UID/);
  } finally { await f.close(); }
});

test("Pod user namespace restoration rejects conflicting checkpoints", async () => {
  const f = await fixture();
  try {
    const allocations = new PodUserNamespaces(f.pods, 65_536, 2);
    const first = await allocations.getOrCreate("a");
    assert.equal(first.uids?.[0]?.host_id, 65_536);
    await mkdir(join(f.pods, "duplicate"));
    await writeFile(join(f.pods, "duplicate", "userns"), await readFile(join(f.pods, "a", "userns")));
    await assert.rejects(new PodUserNamespaces(f.pods, 65_536, 2).initialize(), /conflicting user namespace checkpoint/);
    assert.throws(() => validateUserNamespaceIdsPerPod(1000), /multiple of 65536/);
    assert.throws(() => new PodUserNamespaces(f.pods, 65_536, 0), /maxPods/);
  } finally { await f.close(); }
});

test("user namespace validation follows host settings and existing allocations", () => {
  const spec = { hostUsers: false, hostNetwork: true, hostPID: true, hostIPC: true,
    containers: [{ volumeDevices: [{ name: "disk", devicePath: "/dev/disk" }], securityContext: { procMount: "Unmasked" } }],
    initContainers: [{ securityContext: { procMount: "Other" } }] };
  const causes: StatusCause[] = [];
  validateUserNamespaces(spec, "spec", causes, false);
  assert.deepEqual(causes.map((cause) => cause.field), ["spec.hostNetwork", "spec.hostPID", "spec.hostIPC",
    "spec.containers[0].volumeDevices", "spec.initContainers[0].securityContext.procMount"]);
  const grandfathered: StatusCause[] = [];
  validateUserNamespaces(spec, "spec", grandfathered, false, { hostUsers: false, hostNetwork: true,
    containers: [{ volumeDevices: [{ name: "disk" }] }] });
  assert.deepEqual(grandfathered.map((cause) => cause.field), ["spec.hostPID", "spec.hostIPC", "spec.initContainers[0].securityContext.procMount"]);
  const windows: StatusCause[] = [];
  validateUserNamespaces({ hostUsers: true, os: { name: "windows" }, containers: [{ securityContext: { procMount: "Unmasked" } }] },
    "spec", windows, true);
  assert.deepEqual(windows.map((cause) => cause.field), ["spec.hostUsers", "spec.containers[0].securityContext.procMount"]);
  const invalid: StatusCause[] = [];
  validateUserNamespaces({ hostUsers: "false" }, "spec", invalid, true);
  assert.deepEqual(invalid.map((cause) => cause.field), ["spec.hostUsers"]);
});

test("disabled user namespace and proc mount fields preserve existing workloads", () => {
  const pod = (): KubernetesObject => ({ apiVersion: "v1", kind: "Pod", metadata: { name: "pod", namespace: "ns" },
    spec: { hostUsers: false, containers: [{ name: "app", securityContext: { procMount: "Unmasked" } }, { name: "no-context" }],
      initContainers: [{ name: "init", securityContext: { procMount: "Default" } }] } });
  const created = pod();
  dropDisabledUserNamespaces(created);
  dropDisabledProcMount(created);
  assert.equal(created.spec?.hostUsers, undefined);
  assert.equal((created.spec?.containers as Array<{ securityContext: { procMount: string } }>)[0]?.securityContext.procMount, "Default");
  assert.equal((created.spec?.containers as Array<{ name: string }>)[1]?.name, "no-context");
  const previous = pod(), updated = pod();
  dropDisabledUserNamespaces(updated, previous);
  dropDisabledProcMount(updated, previous);
  assert.deepEqual(updated, previous);
});
