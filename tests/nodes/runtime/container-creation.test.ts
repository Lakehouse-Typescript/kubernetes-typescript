import assert from "node:assert/strict";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { PodRuntimeReconciler } from "../../../src/node/pod-runtime-reconciler.js";
import { containerHash } from "../../../src/node/container-annotations.js";

type Value = Record<string, unknown>;
type Creation = { config: { metadata: { attempt: number }; mounts: Array<{ container_path: string; host_path: string }>; linux: {
  resources: Value; security_context: { namespace_options: Value } } } };

async function fixture() {
  const directory = await mkdtemp(join(tmpdir(), "container-creation-"));
  const calls: string[] = [], creations: Creation[] = [];
  const hookSignals: Array<AbortSignal | undefined> = [];
  let settingsError = false, imageError = false, emptyId = false, hookSuccess = true;
  let targetContainers: unknown[] = [];
  let configuredDeviceOptions: Value | undefined;
  let configuredDraDevices: string[] = [];
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    podDataDirectory: join(directory, "pods"), podLogsDirectory: join(directory, "logs"), clusterDomain: "cluster.local",
    seccompDefault: true, seccompProfileDirectory: join(directory, "seccomp"), handlerFeatures: {},
    cpuManager: { affinity() { return "0-1"; }, disableContainerQuota() { return false; } },
    deviceManager: { options() { return configuredDeviceOptions; }, async preStart() {} },
    draPlugins: { containerDevices() { return configuredDraDevices.map((name) => ({ name })); } },
    volumeManager: { async containerSettings() {
      if (settingsError) throw new Error("volume configuration unavailable");
      return { command: [], args: [], envs: [], mounts: [], devices: [] };
    } },
    async ensureImageVolumes() { return new Map(); },
    async ensureImageForPod() { return imageError ? { reason: "ErrImagePull", message: "image unavailable" }
      : { reference: "sha256:image", runtimeHandler: "" }; },
    recordPodEvent(_pod: KubernetesObject, type: string, reason: string) { calls.push(type + "/" + reason); },
    probeRunner: { async runLifecycle(action: { action: Value; signal?: AbortSignal }) {
      calls.push(action.action.exec === undefined ? "hook" : "exec-hook");
      hookSignals.push(action.signal);
      return hookSuccess;
    } },
    cri: {
      async listContainers() { return { containers: targetContainers }; },
      async createContainer(request: Creation) { calls.push("create"); creations.push(request); return { container_id: emptyId ? "" : "created" }; },
      async startContainer() { calls.push("start"); },
      async stopContainer() { calls.push("stop"); },
      async imageStatus() { return { image: { uid: { value: "1000" }, username: "app" } }; },
      async containerStatus() { return { status: { state: "CONTAINER_RUNNING", image_id: "sha256:image", started_at: "1700000000000000000" } }; },
      async ensureCompatible() { return { runtime_name: "containerd" }; },
    },
  }) as unknown as { createAndStartContainer(pod: KubernetesObject, spec: Value, sandbox: string, config: Value,
    name: string, podName: string, namespace: string, uid: string, image: string, labels: Record<string, string>, attempt: number,
    init: boolean, volumes: Value, ip: string, signal?: AbortSignal, ephemeral?: boolean, ips?: string[]):
    Promise<{ state: string; status: Value; restartRequested?: boolean }> };
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "test", uid: "uid" },
    spec: { containers: [{ name: "app" }], terminationGracePeriodSeconds: 5 } };
  const create = (spec: Value = {}, ephemeral = false, init = false, podIPs = ["10.2.0.3"], sandboxConfig: Value = {},
    signal?: AbortSignal) => runtime.createAndStartContainer(pod,
    { name: "app", image: "example/app:v1", ...spec }, "sandbox", sandboxConfig, "app", "web", "test", "uid", "example/app:v1",
    {}, 0, init, {}, podIPs[0] ?? "", signal, ephemeral, podIPs);
  const ensure = (previousStatus: Value) => (runtime as unknown as {
    ensureContainer(pod: KubernetesObject, spec: Value, sandbox: string, config: Value, podName: string, namespace: string,
      uid: string, init: boolean, volumes: Value, previousStatus: Value, ip: string, signal?: AbortSignal,
      ephemeral?: boolean, resizeAdmitted?: boolean, ips?: string[]): Promise<{ status: Value }>;
  }).ensureContainer(pod, { name: "app", image: "example/app:v1" }, "sandbox", {}, "web", "test", "uid", false, {},
    previousStatus, "10.2.0.3", undefined, false, true, ["10.2.0.3"]);
  return { directory, calls, creations, hookSignals, pod, create, close: () => rm(directory, { recursive: true, force: true }),
    ensure,
    settingsError: () => { settingsError = true; }, imageError: () => { imageError = true; },
    configureDevices: (options: Value, names: string[]) => { configuredDeviceOptions = options; configuredDraDevices = names; },
    emptyId: () => { emptyId = true; }, targetAvailable: () => { targetContainers = [{ id: "target", created_at: "1", state: "CONTAINER_RUNNING",
      metadata: { name: "app" }, labels: { "io.kubernetes.pod.uid": "uid", "io.kubernetes.container.type": "container" } }]; },
    targetTie: () => { targetContainers = ["first-target", "second-target"].map((id) => ({ id, created_at: "1", state: "CONTAINER_RUNNING",
      metadata: { name: "app" }, labels: { "io.kubernetes.pod.uid": "uid", "io.kubernetes.container.type": "container" } })); },
    hookSuccess: (value: boolean) => { hookSuccess = value; } };
}

test("container creation prepares Pod files, resources and running status", async () => {
  const f = await fixture();
  try {
    const result = await f.create({ resources: { requests: { cpu: "100m" }, limits: { cpu: "1", memory: "128Mi" } } });
    assert.equal(result.state, "running");
    assert.equal(result.status.containerID, "containerd://created");
    assert.deepEqual(f.calls, ["create", "Normal/Created", "start", "Normal/Started"]);
    const config = f.creations[0]!.config;
    assert.equal(config.linux.resources.cpu_quota, "100000");
    assert.equal(config.linux.resources.memory_limit_in_bytes, "134217728");
    const hosts = config.mounts.find((mount) => mount.container_path === "/etc/hosts")!;
    assert.match(await readFile(hosts.host_path, "utf8"), /10\.2\.0\.3/);
    assert.ok(config.mounts.some((mount) => mount.container_path === "/dev/termination-log"));
  } finally { await f.close(); }
});

test("a CRI container gets the kubelet's annotations and none of the Pod's", async () => {
  const f = await fixture();
  try {
    // containerd injects the host devices that a cdi.k8s.io annotation of a container names.
    f.pod.metadata.annotations = { "cdi.k8s.io/stolen": "vendor.example/gpu=all", "io.kubernetes.container.hash": "forged", note: "mine" };
    f.pod.metadata.deletionGracePeriodSeconds = 0;
    f.configureDevices({ annotations: { "devices.example.com/active": "true", "io.kubernetes.container.restartCount": "forged" } }, []);
    const preStop = { exec: { command: ["sh", "-c", "sleep 1"] } }, ports = [{ name: "http", containerPort: 80, protocol: "TCP" }];
    await f.create({ terminationMessagePath: "/dev/termination-log", terminationMessagePolicy: "File", lifecycle: { preStop }, ports });
    await f.create();
    const [full, plain] = f.creations.map((creation) => (creation.config as unknown as Value).annotations);
    assert.deepEqual(full, {
      "devices.example.com/active": "true",
      "io.kubernetes.container.hash": "fb1c717f",
      "io.kubernetes.container.restartCount": "0",
      "io.kubernetes.container.terminationMessagePath": "/dev/termination-log",
      "io.kubernetes.container.terminationMessagePolicy": "File",
      "io.kubernetes.pod.deletionGracePeriod": "0",
      "io.kubernetes.pod.terminationGracePeriod": "5",
      "io.kubernetes.container.preStopHandler": JSON.stringify(preStop),
      "io.kubernetes.container.ports": JSON.stringify(ports),
    });
    assert.equal(Object.keys(plain as Value).some((key) => /preStop|ports|cdi|note/.test(key)), false);
  } finally { await f.close(); }
});

test("the container hash equals the kubelet's", () => {
  // The first value is the constant of upstream's container_hash_test.go, the others come from its Go code.
  assert.equal(containerHash("test_container", "foo/image:v1"), "8e45cbd0");
  assert.equal(containerHash("app", "example/app:v1"), "fb1c717f");
  assert.equal(containerHash("web", "registry.example/a/b@sha256:0123"), "df97a267");
});

test("container creation advances the restart count after the prior container disappears", async () => {
  const f = await fixture();
  try {
    const result = await f.ensure({ restartCount: 2, containerID: "containerd://previous", state: { running: {} } });
    assert.equal(result.status.restartCount, 3);
    assert.equal(f.creations[0]?.config.metadata.attempt, 3);
  } finally { await f.close(); }
});

test("container creation composes device, security, init and namespace settings", async () => {
  const f = await fixture();
  try {
    f.pod.spec = {
      ...f.pod.spec,
      hostPID: true,
      hostNetwork: true,
      hostIPC: true,
      shareProcessNamespace: true,
      initContainers: [{ name: "app", restartPolicy: "Always" }],
      securityContext: {
        runAsNonRoot: true,
        runAsUser: 1000,
        runAsGroup: 2000,
        privileged: true,
        readOnlyRootFilesystem: true,
        allowPrivilegeEscalation: false,
        fsGroup: 3000,
        supplementalGroups: [4000, "invalid", 5000],
        supplementalGroupsPolicy: "Strict",
        seLinuxOptions: { user: "system_u", role: "object_r", type: "container_t", level: "s0" },
      },
    };
    f.configureDevices({
      cdiDevices: ["example.com/device"],
      mounts: [{ container_path: "/dev/example", host_path: "/var/lib/device" }],
      devices: [{ container_path: "/dev/example0", host_path: "/dev/example0", permissions: "rw" }],
      envs: { DEVICE_MODE: "shared" },
      annotations: { "devices.example.com/active": "true" },
    }, ["example.com/device", "example.com/second"]);

    const result = await f.create({
      restartPolicy: "Always",
      terminationMessagePath: "/var/log/app-termination",
      stdin: true,
      stdinOnce: true,
      tty: true,
      securityContext: {
        procMount: "Unmasked",
        capabilities: { add: ["CAP_NET_ADMIN", 3], drop: ["ALL"] },
        seccompProfile: { type: "Localhost", localhostProfile: "profiles/app.json" },
        appArmorProfile: { type: "Localhost", localhostProfile: "app-profile" },
      },
    }, false, true, ["10.2.0.3"], {
      linux: { security_context: { namespace_options: { userns_options: { mode: "POD" } } } },
    });
    assert.equal(result.state, "running");
    const config = f.creations[0]!.config as unknown as Value;
    assert.equal(config.stdin, true);
    assert.equal(config.stdin_once, true);
    assert.equal(config.tty, true);
    assert.equal((config.CDI_devices as Array<{ name: string }>).length, 2);
    assert.equal((config.envs as Array<{ key: string }>).some((entry) => entry.key === "DEVICE_MODE"), true);
    assert.equal((config.devices as unknown[]).length, 1);
    assert.equal((config.mounts as Array<{ container_path: string }>).some((mount) => mount.container_path === "/etc/hosts"), true);
    assert.equal((config.mounts as Array<{ container_path: string }>).some((mount) => mount.container_path === "/var/log/app-termination"), true);
    assert.equal((config.mounts as Array<{ container_path: string }>).some((mount) => mount.container_path === "/dev/example"), true);
    assert.equal((config.annotations as Value)["devices.example.com/active"], "true");
    assert.equal((config.labels as Value)["io.kubernetes.container.type"], "init");
    assert.equal((config.labels as Value)["io.kubernetes.container.restart-policy"], "Always");
    assert.equal((config.labels as Value)["io.kubernetes.container.init-index"], "0");

    const linux = config.linux as Value;
    const security = linux.security_context as Value;
    const namespaces = security.namespace_options as Value;
    assert.equal(security.privileged, true);
    assert.equal(security.readonly_rootfs, true);
    assert.equal(security.no_new_privs, true);
    assert.deepEqual(security.run_as_user, { value: 1000 });
    assert.deepEqual(security.run_as_group, { value: 2000 });
    assert.deepEqual(security.supplemental_groups, [3000, 4000, 5000]);
    assert.equal(security.supplemental_groups_policy, "Strict");
    assert.deepEqual(security.selinux_options, { user: "system_u", role: "object_r", type: "container_t", level: "s0" });
    assert.equal((security.capabilities as Value).add_capabilities instanceof Array, true);
    assert.equal((security.seccomp as Value).profile_type, "Localhost");
    assert.equal(security.apparmor_profile, "localhost/app-profile");
    assert.deepEqual(security.masked_paths, []);
    assert.deepEqual(security.readonly_paths, []);
    assert.equal(namespaces.network, "NODE");
    assert.equal(namespaces.pid, "NODE");
    assert.equal(namespaces.ipc, "NODE");
    assert.deepEqual(namespaces.userns_options, { mode: "POD" });
  } finally { await f.close(); }
});

test("container creation omits generated files when the Pod has no network addresses or termination path", async () => {
  const f = await fixture();
  try {
    const result = await f.create({ terminationMessagePath: "" }, false, false, []);
    assert.equal(result.state, "running");
    const mounts = f.creations[0]!.config.mounts;
    assert.equal(mounts.some((mount) => mount.container_path === "/etc/hosts"), false);
    assert.equal(mounts.some((mount) => mount.container_path === "/dev/termination-log"), false);
  } finally { await f.close(); }
});

test("container preparation reports volume and image failures before creating a container", async () => {
  const volume = await fixture(), image = await fixture();
  try {
    volume.settingsError();
    assert.deepEqual((await volume.create()).status.state, { waiting: {
      reason: "CreateContainerConfigError", message: "volume configuration unavailable",
    } });
    image.imageError();
    assert.deepEqual((await image.create()).status.state, { waiting: { reason: "ErrImagePull", message: "image unavailable" } });
    assert.deepEqual(volume.creations, []);
    assert.deepEqual(image.creations, []);
  } finally { await Promise.all([volume.close(), image.close()]); }
});

test("ephemeral container waits for its target and then shares its namespace", async () => {
  const f = await fixture();
  try {
    const waiting = await f.create({ targetContainerName: "app" }, true);
    assert.equal(waiting.state, "waiting");
    assert.equal(f.creations.length, 0);
    f.targetAvailable();
    const running = await f.create({ targetContainerName: "app" }, true);
    assert.equal(running.status.ready, false);
    assert.equal(f.creations[0]?.config.linux.security_context.namespace_options.pid, "TARGET");
    assert.equal(f.creations[0]?.config.linux.security_context.namespace_options.target_id, "target");
  } finally { await f.close(); }
});

test("ephemeral namespace sharing preserves CRI order when target timestamps tie", async () => {
  const f = await fixture();
  try {
    f.targetTie();
    const running = await f.create({ targetContainerName: "app" }, true);
    assert.equal(running.status.ready, false);
    assert.equal(f.creations[0]?.config.linux.security_context.namespace_options.target_id, "first-target");
  } finally { await f.close(); }
});

test("failed lifecycle hooks report warnings and stop the container", async () => {
  const f = await fixture();
  try {
    f.hookSuccess(false);
    const result = await f.create({ lifecycle: { postStart: { exec: { command: ["true"] } }, preStop: { exec: { command: ["true"] } } } });
    assert.equal(result.restartRequested, true);
    assert.deepEqual(f.calls, ["create", "Normal/Created", "start", "Normal/Started", "exec-hook", "Warning/FailedPostStartHook",
      "exec-hook", "Warning/FailedPreStopHook", "stop"]);
  } finally { await f.close(); }
});

test("preStop hooks combine the reconciliation signal with their timeout", async () => {
  const f = await fixture();
  const controller = new AbortController();
  try {
    f.hookSuccess(false);
    await f.create({ lifecycle: { postStart: { exec: { command: ["true"] } }, preStop: { exec: { command: ["true"] } } } },
      false, false, ["10.2.0.3"], {}, controller.signal);
    assert.equal(f.hookSignals[0], controller.signal);
    assert.notEqual(f.hookSignals[1], controller.signal);
    assert.equal(f.hookSignals[1]?.aborted, false);
  } finally { await f.close(); }
});

test("an empty runtime container ID is reported", async () => {
  const f = await fixture();
  try {
    f.emptyId();
    await assert.rejects(f.create(), /empty ID for container app/);
    assert.deepEqual(f.calls, ["create"]);
  } finally { await f.close(); }
});
