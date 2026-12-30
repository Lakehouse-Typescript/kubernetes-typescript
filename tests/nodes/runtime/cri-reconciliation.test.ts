import assert from "node:assert/strict";
import { mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { mockNodeInterfaces } from "../../helpers/node-interfaces.js";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import { record, records } from "../../../src/api/json.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { CsiNodePluginManager } from "../../../src/node/csi-node-plugins.js";
import { DRANodePluginManager } from "../../../src/node/dra-node-plugins.js";
import { KubernetesApiClient } from "../../../src/node/kubernetes-api-client.js";
import { NodeAgent } from "../../../src/node/node-agent.js";
import { PodRuntimeReconciler } from "../../../src/node/pod-runtime-reconciler.js";
import { CriV1Client } from "../../../src/runtime/cri-client.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

type JsonRecord = Record<string, unknown>;

test("CRI TCP endpoints accept host and port and reject URL extras", () => {
  for (const endpoint of ["tcp://127.0.0.1:12345", "tcp://127.0.0.1:12345/"]) {
    const client = new CriV1Client({ runtimeEndpoint: endpoint });
    assert.equal(client.runtimeEndpoint, "127.0.0.1:12345");
    client.close();
  }
  for (const endpoint of ["tcp://localhost", "tcp://localhost:12345/path", "tcp://user@localhost:12345",
    "tcp://localhost:12345?query", "tcp://localhost:12345#fragment"]) {
    assert.throws(() => new CriV1Client({ runtimeEndpoint: endpoint }), /CRI TCP endpoint/);
  }
});

test("Pod reconciliation crosses CRI gRPC and Kubernetes API boundaries", { timeout: 30_000 }, async (context) => {
  mockNodeInterfaces(context);
  const directory = await mkdtemp(join(tmpdir(), "cri-reconcile-"));
  const rpc = new grpc.Server();
  const definition = protoLoader.loadSync("upstream/v1.37/cri-api/runtime/v1/api.proto", {
    keepCase: true, longs: String, enums: String, defaults: true, arrays: true, objects: true, oneofs: true,
  });
  const services = grpc.loadPackageDefinition(definition) as unknown as {
    runtime: { v1: { RuntimeService: grpc.ServiceClientConstructor; ImageService: grpc.ServiceClientConstructor } };
  };
  const sandboxes = new Map<string, JsonRecord>();
  const containers = new Map<string, JsonRecord>();
  const calls: string[] = [];
  const pullRequests: JsonRecord[] = [];
  const imageStatusRequests: JsonRecord[] = [];
  const createRequests: JsonRecord[] = [];
  const updates: JsonRecord[] = [];
  let imagePresent = false;
  let removeWhileStopping = false;
  const unary = (name: string, operation: (request: JsonRecord) => JsonRecord): grpc.handleUnaryCall<JsonRecord, JsonRecord> =>
    (call, callback) => {
      calls.push(name);
      try {
        callback(null, operation(call.request));
      } catch (error) {
        callback({ code: grpc.status.INTERNAL, message: String(error) }, null);
      }
    };
  const matches = (value: JsonRecord, filter: JsonRecord) => {
    const labels = record(value.labels) ?? {};
    return Object.entries(record(filter.label_selector) ?? {}).every(([key, expected]) => labels[key] === expected) &&
      (!filter.pod_sandbox_id || value.pod_sandbox_id === filter.pod_sandbox_id);
  };
  rpc.addService(services.runtime.v1.RuntimeService.service, {
    Version: unary("Version", () => ({ version: "0.1.0", runtime_name: "test", runtime_version: "1.0.0", runtime_api_version: "v1" })),
    Status: unary("Status", () => ({ status: { conditions: [
      { type: "RuntimeReady", status: true }, { type: "NetworkReady", status: true },
    ] } })),
    ImageFsInfo: unary("ImageFsInfo", () => ({})),
    ListPodSandbox: unary("ListPodSandbox", (request) => ({ items: [...sandboxes.values()].filter((item) => matches(item, record(request.filter) ?? {})) })),
    RunPodSandbox: unary("RunPodSandbox", (request) => {
      const config = record(request.config) ?? {};
      sandboxes.set("sandbox-1", { id: "sandbox-1", metadata: config.metadata, labels: config.labels, state: "SANDBOX_READY", created_at: "1000000000" });
      return { pod_sandbox_id: "sandbox-1" };
    }),
    PodSandboxStatus: unary("PodSandboxStatus", () => ({ status: { ...sandboxes.get("sandbox-1"),
      network: { ip: "10.244.0.2", additional_ips: [{ ip: "fd00::2" }] } } })),
    ListContainers: unary("ListContainers", (request) => ({ containers: [...containers.values()].filter((item) => matches(item, record(request.filter) ?? {})) })),
    CreateContainer: unary("CreateContainer", (request) => {
      createRequests.push(request);
      const config = record(request.config) ?? {};
      containers.set("container-1", {
        id: "container-1", pod_sandbox_id: request.pod_sandbox_id, metadata: config.metadata,
        image: config.image, image_ref: "sha256:example", labels: config.labels,
        state: "CONTAINER_CREATED", created_at: "1000000000",
      });
      return { container_id: "container-1" };
    }),
    StartContainer: unary("StartContainer", () => {
      const container = containers.get("container-1");
      if (container === undefined) throw new Error("container missing");
      container.state = "CONTAINER_RUNNING";
      return {};
    }),
    ContainerStatus: unary("ContainerStatus", () => ({ status: { ...containers.get("container-1"), started_at: "1000000000" } })),
    UpdatePodSandboxResources: unary("UpdatePodSandboxResources", (request) => { updates.push(request); return {}; }),
    UpdateContainerResources: unary("UpdateContainerResources", (request) => { updates.push(request); return {}; }),
    ReopenContainerLog: unary("ReopenContainerLog", () => ({})),
    StopContainer: unary("StopContainer", () => ({})),
    RemoveContainer: unary("RemoveContainer", () => {
      if (removeWhileStopping) { removeWhileStopping = false; throw new Error("container is still running, to stop first"); }
      containers.delete("container-1");
      return {};
    }),
    StopPodSandbox: unary("StopPodSandbox", () => ({})),
    RemovePodSandbox: unary("RemovePodSandbox", (request) => { sandboxes.delete(String(request.pod_sandbox_id)); return {}; }),
  });
  rpc.addService(services.runtime.v1.ImageService.service, {
    ImageStatus: unary("ImageStatus", (request) => {
      imageStatusRequests.push(request);
      return imagePresent ? { image: { id: "sha256:example" } } : {};
    }),
    PullImage: unary("PullImage", (request) => {
      pullRequests.push(request);
      if (record(request.auth)?.password === "wrong") throw new Error("Registry denied credentials");
      imagePresent = true;
      return { image_ref: "sha256:example" };
    }),
  });
  const port = await new Promise<number>((resolve, reject) => rpc.bindAsync("127.0.0.1:0", grpc.ServerCredentials.createInsecure(),
    (error, boundPort) => error ? reject(error) : resolve(boundPort)));
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "integration-token" });
  const cri = new CriV1Client({ runtimeEndpoint: `tcp://127.0.0.1:${port}` });
  try {
    await server.listen();
    const native = (server as unknown as { server: { address(): { port: number } } }).server;
    const endpoint = `http://127.0.0.1:${native.address().port}`;
    const api = new KubernetesApiClient(endpoint, "integration-token");
    const send = (path: string, method: string, body: unknown, patch = false) => fetch(endpoint + path, {
      method, headers: { authorization: "Bearer integration-token",
        "content-type": patch ? "application/merge-patch+json" : "application/json" }, body: JSON.stringify(body),
    });
    if (process.platform === "linux") {
      const node = new NodeAgent({ nodeName: "worker", nodeIps: ["192.0.2.1", "2001:db8::1"], externalCloudProvider: true,
        apiEndpoint: endpoint, apiToken: "integration-token",
        runtimeEndpoint: `tcp://127.0.0.1:${port}`, podDataDirectory: join(directory, "node-pods") });
      try {
        const internals = node as unknown as {
          updateNodeStatus(signal: AbortSignal): Promise<void>;
          lastNodeStatusReportAt: number;
          podRuntime: { writeStatus(pod: KubernetesObject, status: JsonRecord): Promise<void> };
        };
        const signal = new AbortController().signal;
        await internals.updateNodeStatus(signal);
        const registered = await api.get<KubernetesObject>("/api/v1/nodes/worker");
        assert.equal(registered.metadata.annotations?.["alpha.kubernetes.io/provided-node-ip"], "192.0.2.1,2001:db8::1");
        assert.deepEqual(records(record(registered.status)?.addresses).filter((address) => address.type === "InternalIP")
          .map((address) => address.address), ["192.0.2.1", "2001:db8::1"]);
        assert.equal(record(record(record(registered.status)?.daemonEndpoints)?.kubeletEndpoint)?.Port, 10250);
        assert.ok(records(record(registered.status)?.conditions).some((condition) => condition.type === "Ready" && condition.status === "True"));
        await internals.updateNodeStatus(signal);
        const unchanged = await api.get<KubernetesObject>("/api/v1/nodes/worker");
        assert.equal(unchanged.metadata.resourceVersion, registered.metadata.resourceVersion);
        internals.lastNodeStatusReportAt = 0;
        await internals.updateNodeStatus(signal);
        const reported = await api.get<KubernetesObject>("/api/v1/nodes/worker");
        assert.notEqual(reported.metadata.resourceVersion, unchanged.metadata.resourceVersion);
        await api.patch("/api/v1/nodes/worker", { metadata: { annotations: { "alpha.kubernetes.io/provided-node-ip": null } } });
        await internals.updateNodeStatus(signal);
        assert.equal((await api.get<KubernetesObject>("/api/v1/nodes/worker")).metadata.annotations?.["alpha.kubernetes.io/provided-node-ip"],
          "192.0.2.1,2001:db8::1");
        const extended = "scheduling.k8s.io/foo";
        const extendedStatus = await fetch(endpoint + "/api/v1/nodes/worker/status", {
          method: "PATCH", headers: { authorization: "Bearer integration-token", "content-type": "application/strategic-merge-patch+json" },
          body: JSON.stringify({ status: { capacity: { [extended]: "5" }, allocatable: { [extended]: "5" } } }),
        });
        assert.equal(extendedStatus.status, 200, await extendedStatus.text());
        await internals.updateNodeStatus(signal);
        const refreshed = await api.get<KubernetesObject>("/api/v1/nodes/worker");
        assert.equal(record(record(refreshed.status)?.capacity)?.[extended], "5");
        assert.equal(record(record(refreshed.status)?.allocatable)?.[extended], "5");
        await api.patchStatus("/api/v1/nodes/worker", undefined, {
          capacity: { [extended]: null }, allocatable: { [extended]: null },
        });
        await api.patch("/api/v1/nodes/worker", { spec: { providerID: "example://worker" } });
        await api.patchStatus("/api/v1/nodes/worker", undefined, { addresses: [
          { type: "ExternalIP", address: "192.0.2.9" }, { type: "InternalIP", address: "2001:db8::9" },
        ] });
        await internals.updateNodeStatus(signal);
        const addressPod = await api.create<KubernetesObject>("/api/v1/namespaces/default/pods", {
          apiVersion: "v1", kind: "Pod", metadata: { name: "node-address-check", namespace: "default" },
          spec: { nodeName: "worker", automountServiceAccountToken: false, containers: [{ name: "web", image: "example:v1" }] },
        });
        await internals.podRuntime.writeStatus(addressPod, { phase: "Pending" });
        const addressStatus = record((await api.get<KubernetesObject>("/api/v1/namespaces/default/pods/node-address-check")).status);
        assert.equal(addressStatus?.hostIP, "2001:db8::9");
        assert.deepEqual(addressStatus?.hostIPs, [{ ip: "2001:db8::9" }, { ip: "192.0.2.9" }]);
      } finally { node.close(); }
    } else {
      const node = await send("/api/v1/nodes", "POST", { apiVersion: "v1", kind: "Node", metadata: { name: "worker" } });
      assert.equal(node.status, 201, await node.text());
    }
    const capacity = await send("/api/v1/nodes/worker/status", "PATCH", { status: {
      allocatable: { cpu: "4", memory: "8Gi", pods: "100" },
    } }, true);
    assert.equal(capacity.status, 200, await capacity.text());
    const response = await fetch(endpoint + "/api/v1/namespaces/default/pods", {
      method: "POST", headers: { authorization: "Bearer integration-token", "content-type": "application/json" },
      body: JSON.stringify({ apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default" },
        spec: { nodeName: "worker", hostname: "web-host", subdomain: "web-svc",
          hostAliases: [{ ip: "192.0.2.8", hostnames: ["alias", "alias.example"] }],
          automountServiceAccountToken: false, containers: [{ name: "web", image: "example:v1",
          env: [{ name: "TEXT", value: "hello world" }, { name: "BASE64", value: "YWJj" }, { name: "UNICODE", value: "Grüße" }],
          args: ["$(TEXT)"],
          resources: { requests: { cpu: "100m", memory: "32Mi" } } }] } }),
    });
    assert.equal(response.status, 201, await response.clone().text());
    const pod = await response.json() as KubernetesObject;
    const csi = new CsiNodePluginManager(api, "worker", join(directory, "csi"));
    const dra = new DRANodePluginManager(api, join(directory, "dra"), join(directory, "dra-state.json"));
    const runtime = new PodRuntimeReconciler(api, cri, "worker", "192.0.2.1", csi, dra, join(directory, "pods"),
      undefined, undefined, undefined, undefined, undefined, undefined, undefined, undefined, join(directory, "logs"),
      undefined, undefined, undefined, true, true);
    await runtime.reconcile(pod);
    const stored = await api.get<KubernetesObject>("/api/v1/namespaces/default/pods/web");
    const status = record(stored.status) ?? {};
    assert.equal(status.phase, "Running", JSON.stringify(status));
    assert.equal(status.podIP, "10.244.0.2");
    assert.equal(records(status.containerStatuses)[0]?.containerID, "test://container-1");
    assert.ok(records(status.conditions).some((condition) => condition.type === "Ready" && condition.status === "True"));
    assert.ok(calls.includes("PullImage"));
    const submitted = record(createRequests[0]?.config);
    assert.deepEqual(records(submitted?.envs).map((entry) => [entry.key, Buffer.from(entry.value as Buffer).toString("utf8")]),
      [["TEXT", "hello world"], ["BASE64", "YWJj"], ["UNICODE", "Grüße"]]);
    assert.deepEqual(submitted?.args, ["hello world"]);
    const hostsMount = records(submitted?.mounts).find((mount) => mount.container_path === "/etc/hosts");
    assert.equal(hostsMount?.readonly, false);
    assert.equal(hostsMount?.selinux_relabel, true);
    assert.equal(hostsMount?.host_path, join(directory, "pods", String(pod.metadata.uid), "etc-hosts"));
    const hosts = await readFile(String(hostsMount?.host_path), "utf8");
    assert.match(hosts, /10\.244\.0\.2\tweb-host\.web-svc\.default\.svc\.cluster\.local\tweb-host\n/);
    assert.match(hosts, /fd00::2\tweb-host\.web-svc\.default\.svc\.cluster\.local\tweb-host\n/);
    assert.match(hosts, /192\.0\.2\.8\talias\talias\.example\n/);
    await runtime.reconcile(stored);
    assert.equal(calls.filter((name) => name === "RunPodSandbox").length, 1);
    assert.equal(calls.filter((name) => name === "CreateContainer").length, 1);
    const logDirectory = join(directory, "logs", `default_web_${String(pod.metadata.uid)}`, "web");
    await writeFile(join(logDirectory, "0.log"), "container output");
    await runtime.rotatePodContainerLogs(1, 3);
    assert.ok(calls.includes("ReopenContainerLog"));
    assert.ok((await readdir(logDirectory)).some((name) => name.startsWith("0.log.")));
    const resize = await send("/api/v1/namespaces/default/pods/web/resize", "PATCH", { spec: {
      containers: [{ name: "web", image: "example:v1", resources: { requests: { cpu: "200m", memory: "32Mi" } } }],
    } }, true);
    const resizeBody = await resize.text();
    assert.equal(resize.status, 200, resizeBody);
    await runtime.reconcile(JSON.parse(resizeBody) as KubernetesObject);
    const resized = await api.get<KubernetesObject>("/api/v1/namespaces/default/pods/web");
    assert.equal(record(record(records(record(resized.status)?.containerStatuses)[0]?.resources)?.requests)?.cpu, "200m", JSON.stringify(resized.status));
    assert.ok(calls.includes("UpdateContainerResources"));
    assert.equal(record(updates.find((update) => update.container_id === "container-1")?.linux)?.cpu_shares, "204");
    assert.equal(calls.filter((name) => name === "CreateContainer").length, 1);
    const appliedUpdates = updates.length;
    const oversized = await send("/api/v1/namespaces/default/pods/web/resize", "PATCH", { spec: {
      containers: [{ name: "web", image: "example:v1", resources: { requests: { cpu: "5", memory: "32Mi" } } }],
    } }, true);
    const oversizedBody = await oversized.text();
    assert.equal(oversized.status, 200, oversizedBody);
    await runtime.reconcile(JSON.parse(oversizedBody) as KubernetesObject);
    const pending = await api.get<KubernetesObject>("/api/v1/namespaces/default/pods/web");
    const pendingStatus = record(pending.status) ?? {};
    assert.ok(records(pendingStatus.conditions).some((condition) =>
      condition.type === "PodResizePending" && condition.reason === "Infeasible" && condition.status === "True"),
    JSON.stringify(pendingStatus));
    assert.equal(record(record(records(pendingStatus.containerStatuses)[0]?.resources)?.requests)?.cpu, "200m");
    assert.equal(updates.length, appliedUpdates);
    await runtime.terminatePod(String(pod.metadata.uid), 0);
    assert.equal(containers.size, 0);
    const explicitHostsResponse = await send("/api/v1/namespaces/default/pods", "POST", {
      apiVersion: "v1", kind: "Pod", metadata: { name: "explicit-hosts" },
      spec: { nodeName: "worker", automountServiceAccountToken: false, volumes: [{ name: "hosts", emptyDir: {} }],
        containers: [{ name: "web", image: "example:v1", volumeMounts: [{ name: "hosts", mountPath: "/etc/hosts" }] }] },
    });
    assert.equal(explicitHostsResponse.status, 201, await explicitHostsResponse.clone().text());
    const explicitHostsPod = await explicitHostsResponse.json() as KubernetesObject;
    await runtime.reconcile(explicitHostsPod);
    const noCpuRequest = record(record(record(createRequests.at(-1)?.config)?.linux)?.resources);
    assert.equal(noCpuRequest?.cpu_shares, "2");
    const explicitHostsMounts = records(record(createRequests.at(-1)?.config)?.mounts)
      .filter((mount) => mount.container_path === "/etc/hosts");
    assert.equal(explicitHostsMounts.length, 1);
    assert.ok(!String(explicitHostsMounts[0]?.host_path).endsWith("/etc-hosts"));
    await runtime.terminatePod(String(explicitHostsPod.metadata.uid), 0);
    assert.equal(sandboxes.size, 0);
    assert.ok(calls.indexOf("StopContainer") < calls.indexOf("RemoveContainer"));
    const labels = { "io.kubernetes.pod.namespace": "default", "io.kubernetes.pod.name": "web",
      "io.kubernetes.pod.uid": String(pod.metadata.uid), "kubernetes-typescript.io/node-name": "worker" };
    sandboxes.set("live", { id: "live", labels });
    sandboxes.set("orphan", { id: "orphan", labels: { ...labels, "io.kubernetes.pod.name": "missing", "io.kubernetes.pod.uid": "orphan-uid" } });
    await runtime.cleanupOrphanedPodSandboxes([]);
    assert.equal(sandboxes.has("live"), true);
    assert.equal(sandboxes.has("orphan"), false);
    sandboxes.delete("live");
    await runtime.retirePod(String(pod.metadata.uid), 0);
    const sandboxRuns = calls.filter((name) => name === "RunPodSandbox").length;
    await runtime.reconcile(stored);
    assert.equal(calls.filter((name) => name === "RunPodSandbox").length, sandboxRuns);
    for (const [name, password] of [["valid", "right"], ["invalid", "wrong"]]) {
      const secret = await send("/api/v1/namespaces/default/secrets", "POST", {
        apiVersion: "v1", kind: "Secret", metadata: { name }, type: "kubernetes.io/dockerconfigjson",
        stringData: { ".dockerconfigjson": JSON.stringify({ auths: { "private.example": { username: "user", password } } }) },
      });
      assert.equal(secret.status, 201, await secret.text());
    }
    const createPrivatePod = async (name: string, secret: string, policy = "IfNotPresent"): Promise<KubernetesObject> => {
      const response = await send("/api/v1/namespaces/default/pods", "POST", {
        apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default" },
        spec: { nodeName: "worker", automountServiceAccountToken: false, imagePullSecrets: [{ name: secret }],
          containers: [{ name: "web", image: "private.example/app:v1", imagePullPolicy: policy }] },
      });
      assert.equal(response.status, 201, await response.clone().text());
      return await response.json() as KubernetesObject;
    };
    imagePresent = false;
    const firstPrivate = await createPrivatePod("private-first", "valid");
    await runtime.reconcile(firstPrivate);
    assert.equal(record(pullRequests.at(-1)?.auth)?.password, "right");
    await runtime.terminatePod(String(firstPrivate.metadata.uid), 0);
    const beforeDenied = pullRequests.length;
    const denied = await createPrivatePod("private-denied", "invalid");
    await runtime.reconcile(denied);
    assert.equal(pullRequests.length, beforeDenied + 1);
    assert.equal(record(pullRequests.at(-1)?.auth)?.password, "wrong");
    assert.equal(containers.size, 0);
    const waitingReason = (value: KubernetesObject) =>
      record(record(records(record(value.status)?.containerStatuses)[0]?.state)?.waiting)?.reason;
    assert.equal(waitingReason(denied), "ErrImagePull");
    await runtime.reconcile(denied);
    assert.equal(waitingReason(denied), "ImagePullBackOff");
    assert.equal(pullRequests.length, beforeDenied + 1);
    await runtime.terminatePod(String(denied.metadata.uid), 0);
    const never = await createPrivatePod("private-never", "invalid", "Never");
    await runtime.reconcile(never);
    assert.equal(waitingReason(never), "ErrImageNeverPull");
    assert.equal(pullRequests.length, beforeDenied + 1);
    await runtime.terminatePod(String(never.metadata.uid), 0);
    const authorized = await createPrivatePod("private-reuse", "valid");
    await runtime.reconcile(authorized);
    assert.equal(pullRequests.length, beforeDenied + 1);
    assert.equal(containers.size, 1);
    await runtime.terminatePod(String(authorized.metadata.uid), 0);
    const createImagePod = async (name: string, image: string): Promise<KubernetesObject> => {
      const response = await send("/api/v1/namespaces/default/pods", "POST", {
        apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default" },
        spec: { nodeName: "worker", automountServiceAccountToken: false,
          containers: [{ name: "web", image, imagePullPolicy: "Always" }] },
      });
      assert.equal(response.status, 201, await response.clone().text());
      return await response.json() as KubernetesObject;
    };
    const invalid = await createImagePod("invalid-image", "team/Invalid");
    const beforeInvalid = pullRequests.length;
    await runtime.reconcile(invalid);
    assert.equal(waitingReason(invalid), "InvalidImageName");
    assert.equal(pullRequests.length, beforeInvalid);
    await runtime.terminatePod(String(invalid.metadata.uid), 0);
    const untagged = await createImagePod("untagged-image", "example");
    await runtime.reconcile(untagged);
    assert.equal(record(pullRequests.at(-1)?.image)?.image, "example:latest");
    await runtime.terminatePod(String(untagged.metadata.uid), 0);
    const imageVolumePod = async (name: string, secret: string): Promise<KubernetesObject> => {
      const response = await send("/api/v1/namespaces/default/pods", "POST", {
        apiVersion: "v1", kind: "Pod", metadata: { name, annotations: { example: "value" } },
        spec: { nodeName: "worker", automountServiceAccountToken: false, imagePullSecrets: [{ name: secret }],
          volumes: [{ name: "assets", image: { reference: "private.example/assets:v1", pullPolicy: "Always" } }],
          containers: [{ name: "web", image: "example:v1", volumeMounts: [
            { name: "assets", mountPath: "/assets", subPath: "public", readOnly: true },
          ] }] },
      });
      assert.equal(response.status, 201, await response.clone().text());
      return await response.json() as KubernetesObject;
    };
    const mounted = await imageVolumePod("image-volume", "valid");
    await runtime.reconcile(mounted);
    const mount = records(record(createRequests.at(-1)?.config)?.mounts)[0];
    assert.equal(mount?.container_path, "/assets");
    assert.equal(mount?.readonly, true);
    assert.equal(mount?.host_path, "");
    assert.equal(mount?.image_sub_path, "public");
    assert.equal(record(mount?.image)?.image, "sha256:example");
    assert.equal(record(mount?.image)?.user_specified_image, "private.example/assets:v1");
    assert.equal(record(record(mount?.image)?.annotations)?.example, "value");
    const mountedStatus = records(record(mounted.status)?.containerStatuses)[0];
    assert.equal(record(record(records(mountedStatus?.volumeMounts)[0]?.volumeStatus)?.image)?.imageRef, "sha256:example");
    await runtime.terminatePod(String(mounted.metadata.uid), 0);
    const deniedVolume = await imageVolumePod("image-volume-denied", "invalid");
    const createsBeforeDenied = createRequests.length;
    await runtime.reconcile(deniedVolume);
    assert.equal(waitingReason(deniedVolume), "ErrImagePull");
    assert.equal(createRequests.length, createsBeforeDenied);
    await runtime.terminatePod(String(deniedVolume.metadata.uid), 0);
    const runtimeClass = await send("/apis/node.k8s.io/v1/runtimeclasses", "POST", {
      apiVersion: "node.k8s.io/v1", kind: "RuntimeClass", metadata: { name: "isolated" }, handler: "isolated-runtime",
    });
    assert.equal(runtimeClass.status, 201, await runtimeClass.text());
    const isolatedResponse = await send("/api/v1/namespaces/default/pods", "POST", {
      apiVersion: "v1", kind: "Pod", metadata: { name: "isolated", annotations: { example: "runtime" } },
      spec: { nodeName: "worker", runtimeClassName: "isolated", automountServiceAccountToken: false,
        volumes: [{ name: "assets", image: { reference: "assets:v1", pullPolicy: "Always" } }],
        containers: [{ name: "web", image: "example:v1", volumeMounts: [{ name: "assets", mountPath: "/assets" }] }] },
    });
    assert.equal(isolatedResponse.status, 201, await isolatedResponse.clone().text());
    const isolated = await isolatedResponse.json() as KubernetesObject;
    await runtime.reconcile(isolated);
    assert.equal(record(pullRequests.at(-1)?.image)?.runtime_handler, "isolated-runtime");
    assert.equal(record(imageStatusRequests.at(-1)?.image)?.runtime_handler, "isolated-runtime");
    const isolatedMount = records(record(createRequests.at(-1)?.config)?.mounts)[0];
    assert.equal(record(isolatedMount?.image)?.runtime_handler, "isolated-runtime");
    assert.equal(record(record(isolatedMount?.image)?.annotations)?.example, "runtime");
    removeWhileStopping = true;
    const removes = calls.filter((name) => name === "RemoveContainer").length;
    await runtime.terminatePod(String(isolated.metadata.uid), 0);
    assert.equal(calls.filter((name) => name === "RemoveContainer").length, removes + 2);
    const missingVolume = await send("/api/v1/namespaces/default/pods", "POST", {
      apiVersion: "v1", kind: "Pod", metadata: { name: "missing-volume" },
      spec: { nodeName: "worker", automountServiceAccountToken: false,
        volumes: [{ name: "settings", configMap: { name: "missing-settings" } }],
        containers: [{ name: "web", image: "example:v1", volumeMounts: [{ name: "settings", mountPath: "/settings" }] }] },
    });
    assert.equal(missingVolume.status, 201, await missingVolume.clone().text());
    const waitingPod = await missingVolume.json() as KubernetesObject;
    await runtime.reconcile(waitingPod);
    const waitingStatus = record((await api.get<KubernetesObject>("/api/v1/namespaces/default/pods/missing-volume")).status);
    assert.equal(waitingStatus?.phase, "Pending");
    assert.ok(records(waitingStatus?.conditions).some((condition) =>
      condition.type === "Ready" && condition.reason === "ContainersNotReady" &&
      condition.message === "containers with unready status: [web]"));
    assert.equal(record(record(records(waitingStatus?.containerStatuses)[0]?.state)?.waiting)?.reason, "ContainerCreating");
    await runtime.terminatePod(String(waitingPod.metadata.uid), 0);
  } finally {
    cri.close();
    rpc.forceShutdown();
    await server.close();
    await rm(directory, { recursive: true, force: true });
  }
});
