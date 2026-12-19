import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import { promisify } from "node:util";
import { record, records } from "../src/api/json.js";
import type { KubernetesObject } from "../src/api/types.js";
import { KubernetesApiClient, KubernetesApiError } from "../src/node/kubernetes-api-client.js";
import { memoryHigh, systemPageSize } from "../src/node/memory-qos.js";
import { parseCgroupDriver, podCgroupParent } from "../src/node/node-cgroups.js";
import { CriV1Client } from "../src/runtime/cri-client.js";

const endpoint = process.env.KUBERNETES_TEST_CLUSTER_ENDPOINT;
const runtimeEndpoint = process.env.KUBERNETES_RUNTIME_ENDPOINT;
const useKubectl = process.env.KUBERNETES_TEST_CLUSTER_KUBECTL === "true";
const useMemoryQoS = process.env.KUBERNETES_TEST_MEMORY_QOS === "true";
const execute = promisify(execFile);

test("isolated cluster schedules, routes, rolls out and scales a real workload", {
  skip: !endpoint || !runtimeEndpoint, timeout: 240_000,
}, async () => {
  const api = new KubernetesApiClient(endpoint!, "smoke-token");
  const cri = new CriV1Client({ runtimeEndpoint, requestTimeoutMs: 30_000 });
  const namespace = `smoke-${randomUUID().slice(0, 10)}`;
  const core = `/api/v1/namespaces/${namespace}`;
  const deploymentPath = `/apis/apps/v1/namespaces/${namespace}/deployments/web`;
  let namespaceUid: string | undefined;
  const waitForDeployment = async (replicas: number): Promise<void> => {
    const deadline = Date.now() + 120_000;
    let last: KubernetesObject | undefined;
    while (Date.now() < deadline) {
      last = await api.get<KubernetesObject>(deploymentPath);
      const status = record(last.status) ?? {};
      if (status.observedGeneration === last.metadata.generation && status.updatedReplicas === replicas &&
        status.availableReplicas === replicas && status.replicas === replicas) return;
      await delay(1_000);
    }
    const pods = await api.list(`${core}/pods`);
    throw new Error(`Deployment did not become ready: ${JSON.stringify({ status: last?.status, pods: pods.items.map((pod) => ({
      name: pod.metadata.name, status: pod.status, node: record(pod.spec)?.nodeName,
    })) })}`);
  };
  const deleteNamespace = async (uid: string): Promise<void> => {
    await api.delete(`/api/v1/namespaces/${namespace}`, { preconditions: { uid } });
    const deadline = Date.now() + 60_000;
    while (Date.now() < deadline) {
      try { await api.get(`/api/v1/namespaces/${namespace}`); }
      catch (error) {
        if (!(error instanceof KubernetesApiError) || error.statusCode !== 404) throw error;
        const sandboxes = await cri.listPodSandboxes({ filter: { label_selector: { "io.kubernetes.pod.namespace": namespace } } });
        if (sandboxes.items.length === 0) return;
      }
      await delay(1_000);
    }
    throw new Error("Namespace and its runtime sandboxes must be removed");
  };
  try {
    const ns = await api.create<KubernetesObject>("/api/v1/namespaces", {
      apiVersion: "v1", kind: "Namespace", metadata: { name: namespace },
    });
    namespaceUid = String(ns.metadata.uid);
    await api.create(`${core}/services`, {
      apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace },
      spec: { selector: { app: "web" }, ports: [{ name: "http", port: 80, targetPort: 18080 }] },
    });
    await api.create(`/apis/apps/v1/namespaces/${namespace}/deployments`, {
      apiVersion: "apps/v1", kind: "Deployment", metadata: { name: "web", namespace },
      spec: { replicas: 2, selector: { matchLabels: { app: "web" } }, template: {
        metadata: { labels: { app: "web" } }, spec: { automountServiceAccountToken: false, terminationGracePeriodSeconds: 0,
          ...(useMemoryQoS ? { resources: { requests: { cpu: "50m", memory: "32Mi" }, limits: { cpu: "100m", memory: "64Mi" } } } : {}),
          containers: [{ name: "web", image: "localhost/smoke:local", imagePullPolicy: "Never",
            ...(useMemoryQoS ? { resources: { requests: { cpu: "50m", memory: "32Mi" }, limits: { cpu: "100m", memory: "64Mi" } } } : {}),
            command: ["/bin/sh", "-c", "mkdir -p /tmp/web && printf real-cluster > /tmp/web/index.html && echo web-started && exec httpd -f -p 18080 -h /tmp/web"],
            ports: [{ containerPort: 18080 }], readinessProbe: { httpGet: { path: "/", port: 18080 }, periodSeconds: 1 },
          }],
        },
      } },
    });
    await waitForDeployment(2);
    const pods = await api.list(`${core}/pods`);
    if (useMemoryQoS) {
      const driver = parseCgroupDriver(process.env.KUBERNETES_TEST_CGROUP_DRIVER, "KUBERNETES_TEST_CGROUP_DRIVER") ?? "cgroupfs";
      const high = memoryHigh(33_554_432n, 67_108_864n, 0.9, systemPageSize());
      assert.ok(high);
      assert.equal(pods.items.length, 2);
      for (const pod of pods.items) {
        const group = join("/sys/fs/cgroup", podCgroupParent(driver, "Burstable", String(pod.metadata.uid)));
        assert.equal((await readFile(join(group, "memory.low"), "utf8")).trim(), "33554432");
        assert.equal((await readFile(join(group, "memory.high"), "utf8")).trim(), String(high));
      }
    }
    const readyPod = pods.items.find((pod) => records(record(pod.status)?.containerStatuses).some((status) => status.ready === true));
    assert.ok(readyPod, "A ready Pod must exist");
    const container = records(record(readyPod.status)?.containerStatuses)[0];
    const id = String(container?.containerID ?? "").split("://")[1];
    assert.ok(id);
    let response = "";
    for (let attempt = 0; attempt < 30; attempt++) {
      const result = await cri.execSync({ container_id: id, cmd: ["wget", "-T", "2", "-Y", "off", "-O", "-", "http://web/"], timeout: 5 });
      if (result.exit_code === 0) { response = result.stdout.toString(); break; }
      await delay(500);
    }
    assert.equal(response, "real-cluster", "Service DNS and routing must reach a ready Pod");
    if (useKubectl) {
      const kubeconfig = join(tmpdir(), "smoke-kubeconfig.json");
      await writeFile(kubeconfig, JSON.stringify({ apiVersion: "v1", kind: "Config", "current-context": "smoke",
        clusters: [{ name: "smoke", cluster: { server: endpoint, "certificate-authority": process.env.KUBERNETES_SMOKE_API_CA } }],
        users: [{ name: "smoke", user: { token: "smoke-token" } }],
        contexts: [{ name: "smoke", context: { cluster: "smoke", user: "smoke" } }] }), { mode: 0o600 });
      const kubectl = async (...args: string[]) => (await execute("kubectl", ["--kubeconfig", kubeconfig, "-n", namespace, ...args],
        { timeout: 30_000 })).stdout;
      const podName = String(readyPod.metadata.name);
      assert.match(await kubectl("logs", podName), /web-started/);
      assert.equal(await kubectl("exec", podName, "--", "/bin/sh", "-c", "printf streaming-ok"), "streaming-ok");
      const manifest = join(tmpdir(), "smoke-configmap.json");
      const writeConfigMap = (name: string, value: string) => writeFile(manifest, JSON.stringify({
        apiVersion: "v1", kind: "ConfigMap", metadata: { name, namespace }, data: { value },
      }));
      await writeConfigMap("client-apply", "first");
      await kubectl("apply", "-f", manifest);
      await writeConfigMap("client-apply", "second");
      await kubectl("apply", "-f", manifest);
      await writeConfigMap("server-apply", "first");
      await kubectl("apply", "--server-side", "-f", manifest);
      await writeConfigMap("server-apply", "second");
      await kubectl("apply", "--server-side", "-f", manifest);
      for (const name of ["client-apply", "server-apply"]) {
        const config = await api.get<KubernetesObject>(`${core}/configmaps/${name}`);
        assert.equal(record(config.data)?.value, "second");
      }
    }
    await api.patch(deploymentPath, { spec: { template: { metadata: { annotations: { revision: "2" } } } } });
    await waitForDeployment(2);
    if (useKubectl) {
      await execute("kubectl", ["--kubeconfig", join(tmpdir(), "smoke-kubeconfig.json"), "-n", namespace,
        "rollout", "status", "deployment/web", "--timeout=60s"], { timeout: 70_000 });
    }
    await api.patch(deploymentPath, { spec: { replicas: 1 } });
    await waitForDeployment(1);
  } catch (error) {
    console.error("Isolated cluster check failed", error);
    throw error;
  } finally {
    try {
      if (namespaceUid !== undefined) await deleteNamespace(namespaceUid);
    } finally { cri.close(); }
  }
});
