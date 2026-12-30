import assert from "node:assert/strict";
import { mkdir, mkdtemp, readFile, readdir, rm, stat, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { createRequire, syncBuiltinESMExports } from "node:module";
import { join } from "node:path";
import test from "node:test";
import { dropDisabledProcMount, dropDisabledUserNamespaces, validateUserNamespaces } from "../../src/api/pod-user-namespaces.js";
import type { KubernetesObject, StatusCause } from "../../src/api/types.js";
import { PodUserNamespaces, validateUserNamespaceIdsPerPod } from "../../src/node/pod-user-namespaces.js";

const fsPromises = createRequire(import.meta.url)("node:fs/promises") as typeof import("node:fs/promises");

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

async function discoveryFixture(options: { getent?: string; uid?: string; gid?: string }) {
  const directory = await mkdtemp(join(tmpdir(), "pod-userns-discovery-"));
  const bin = join(directory, "bin"), pods = join(directory, "pods");
  await mkdir(bin);
  if (options.getent !== undefined) await writeFile(join(bin, "getent"), `#!/bin/sh\n${options.getent}\n`, { mode: 0o755 });
  if (options.uid !== undefined) {
    const gid = options.gid ?? options.uid;
    await writeFile(join(bin, "getsubids"), `#!/bin/sh\nif [ "$1" = "-g" ]; then printf '%s' '${gid}'; else printf '%s' '${options.uid}'; fi\n`, { mode: 0o755 });
  }
  const original = process.env.PATH;
  process.env.PATH = bin;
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

test("Pod user namespace discovery falls back safely and rejects invalid subordinate ranges", async () => {
  for (const options of [
    {},
    { getent: "echo 'kubelet:x:1000:1000::/:/bin/false'" },
  ]) {
    const f = await discoveryFixture(options);
    try {
      const allocations = new PodUserNamespaces(f.pods, 65_536, 2);
      await allocations.initialize();
      assert.equal((await allocations.getOrCreate("fallback")).uids?.[0]?.host_id, 65_536);
    } finally { await f.close(); }
  }

  const valid = "0: kubelet 65536 131072";
  for (const options of [
    { getent: "echo 'kubelet:x:1000:1000::/:/bin/false'", uid: valid, gid: "0: kubelet 196608 131072" },
    { getent: "echo 'kubelet:x:1000:1000::/:/bin/false'", uid: "", gid: "" },
    { getent: "echo 'kubelet:x:1000:1000::/:/bin/false'", uid: `${valid}\n${valid}`, gid: `${valid}\n${valid}` },
    { getent: "echo 'kubelet:x:1000:1000::/:/bin/false'", uid: "0: kubelet not-a-number 131072", gid: "0: kubelet not-a-number 131072" },
    { getent: "echo 'kubelet:x:1000:1000::/:/bin/false'", uid: valid, gid: "0: kubelet 65536 not-a-number" },
    { getent: "echo 'kubelet:x:1000:1000::/:/bin/false'", uid: "0: kubelet 4294967296 131072", gid: "0: kubelet 4294967296 131072" },
    { getent: "exit 1", uid: valid, gid: valid },
  ]) {
    const f = await discoveryFixture(options);
    try {
      let rejected = false;
      try { await new PodUserNamespaces(f.pods, 65_536, 2).initialize(); } catch { rejected = true; }
      assert.equal(rejected, true, JSON.stringify(options));
    }
    finally { await f.close(); }
  }
});

test("Pod user namespace restoration skips unrelated entries and rejects malformed checkpoints", async () => {
  const f = await fixture();
  try {
    await mkdir(f.pods);
    await writeFile(join(f.pods, "ordinary-file"), "not a Pod directory");
    await mkdir(join(f.pods, "empty"));
    await new PodUserNamespaces(f.pods, 65_536, 2).initialize();
  } finally { await f.close(); }

  const malformed = [
    { contents: "x".repeat(4097), message: /invalid user namespace checkpoint/ },
    { directory: true, message: /invalid user namespace checkpoint/ },
    { symlink: true, message: /ELOOP|Too many levels of symbolic links/ },
    { contents: "not-json", message: /JSON/ },
    { contents: JSON.stringify({ uidMappings: [], gidMappings: [{}] }), message: /invalid or conflicting/ },
    { contents: JSON.stringify({ uidMappings: [{ hostId: 65_536, containerId: 0, length: 65_536 }], gidMappings: [] }),
      message: /invalid or conflicting/ },
    { contents: JSON.stringify({ uidMappings: [null], gidMappings: [{}] }), message: /invalid or conflicting/ },
    { contents: JSON.stringify({ uidMappings: [{ hostId: 65_536, containerId: 1, length: 65_536 }],
      gidMappings: [{ hostId: 65_536, containerId: 0, length: 65_536 }] }), message: /invalid or conflicting/ },
    { contents: JSON.stringify({ uidMappings: [{ hostId: 70_000, containerId: 0, length: 65_536 }],
      gidMappings: [{ hostId: 70_000, containerId: 0, length: 65_536 }] }), message: /invalid or conflicting/ },
  ];
  for (const entry of malformed) {
    const f = await fixture();
    try {
      await mkdir(join(f.pods, "bad"), { recursive: true });
      if (entry.directory) await mkdir(join(f.pods, "bad", "userns"));
      else if (entry.symlink) await symlink(join(f.pods, "missing"), join(f.pods, "bad", "userns"));
      else await writeFile(join(f.pods, "bad", "userns"), entry.contents!);
      await assert.rejects(new PodUserNamespaces(f.pods, 65_536, 2).initialize(), entry.message);
    } finally { await f.close(); }
  }

  for (const uid of ["0: kubelet 65536 65536", "0: kubelet 70000 131072"]) {
    const f = await discoveryFixture({ getent: "echo 'kubelet:x:1000:1000::/:/bin/false'", uid });
    try { await assert.rejects(new PodUserNamespaces(f.pods, 65_536, 2).initialize(), /subordinate ID range/); }
    finally { await f.close(); }
  }

  const rangeFixture = await fixture();
  try {
    const allocations = new PodUserNamespaces(rangeFixture.pods, 65_536, 2);
    await allocations.initialize();
    (allocations as unknown as { range: undefined }).range = undefined;
    await assert.rejects(allocations.getOrCreate("no-range"), /range is unavailable/);
  } finally { await rangeFixture.close(); }
});

test("Pod user namespace persistence cleans up failed writes and release syncs missing directories", async () => {
  const failed = await fixture();
  try {
    await mkdir(failed.pods);
    await writeFile(join(failed.pods, "blocked"), "not a directory");
    const allocations = new PodUserNamespaces(failed.pods, 65_536, 2);
    const originalUnlink = fsPromises.unlink;
    fsPromises.unlink = (async (path: import("node:fs").PathLike, ...args: unknown[]) => {
      if (String(path).startsWith(join(failed.pods, "blocked", "userns."))) {
        const error = new Error("temporary checkpoint was never created") as NodeJS.ErrnoException;
        error.code = "ENOENT";
        throw error;
      }
      return Reflect.apply(originalUnlink, fsPromises, [path, ...args]);
    }) as typeof fsPromises.unlink;
    syncBuiltinESMExports();
    try { await assert.rejects(allocations.getOrCreate("blocked"), /could not persist/); }
    finally { fsPromises.unlink = originalUnlink; syncBuiltinESMExports(); }
    assert.equal(await allocations.hasAllocation("blocked"), false);
  } finally { await failed.close(); }

  const cleanupFailure = await fixture();
  try {
    await mkdir(cleanupFailure.pods);
    await writeFile(join(cleanupFailure.pods, "blocked"), "not a directory");
    const originalError = console.error, logged: unknown[][] = [];
    console.error = (...values: unknown[]) => { logged.push(values); };
    try {
      await assert.rejects(new PodUserNamespaces(cleanupFailure.pods, 65_536, 2).getOrCreate("blocked"), /could not persist/);
    } finally { console.error = originalError; }
    assert.equal(logged.length, 1);
  } finally { await cleanupFailure.close(); }

  const cleanupSuccess = await fixture();
  try {
    const allocations = new PodUserNamespaces(cleanupSuccess.pods, 65_536, 2);
    await allocations.initialize();
    const podDirectory = join(cleanupSuccess.pods, "blocked");
    await mkdir(join(podDirectory, "userns"), { recursive: true });
    await assert.rejects(allocations.getOrCreate("blocked"), /could not persist/);
    assert.deepEqual(await readdir(podDirectory), ["userns"]);
  } finally { await cleanupSuccess.close(); }

  const missing = await fixture();
  try {
    const allocations = new PodUserNamespaces(missing.pods, 65_536, 2);
    await allocations.getOrCreate("released");
    await rm(join(missing.pods, "released"), { recursive: true });
    await allocations.release("released");
    assert.equal(await allocations.hasAllocation("released"), false);
  } finally { await missing.close(); }

  const broken = await fixture();
  try {
    const allocations = new PodUserNamespaces(broken.pods, 65_536, 2);
    await allocations.getOrCreate("broken");
    await rm(join(broken.pods, "broken"), { recursive: true });
    await writeFile(join(broken.pods, "broken"), "not a directory");
    await assert.rejects(allocations.release("broken"), /could not release/);
  } finally { await broken.close(); }

  const denied = await fixture();
  try {
    const allocations = new PodUserNamespaces(denied.pods, 65_536, 2);
    await allocations.getOrCreate("denied");
    const originalOpen = fsPromises.open;
    fsPromises.open = (async (path: import("node:fs").PathLike, ...args: unknown[]) => {
      if (String(path) === join(denied.pods, "denied")) {
        const error = new Error("directory sync denied") as NodeJS.ErrnoException;
        error.code = "EACCES";
        throw error;
      }
      return Reflect.apply(originalOpen, fsPromises, [path, ...args]);
    }) as typeof fsPromises.open;
    syncBuiltinESMExports();
    try { await assert.rejects(allocations.release("denied"), /could not release/); }
    finally { fsPromises.open = originalOpen; syncBuiltinESMExports(); }
  } finally { await denied.close(); }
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
