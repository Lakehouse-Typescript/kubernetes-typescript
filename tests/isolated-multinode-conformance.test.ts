import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { isIP } from "node:net";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import { record, records } from "../src/api/json.js";
import type { KubernetesObject } from "../src/api/types.js";
import { KubernetesApiClient, KubernetesApiError } from "../src/node/kubernetes-api-client.js";
import { CriV1Client } from "../src/runtime/cri-client.js";

const endpoint = process.env.KUBERNETES_TEST_MULTINODE_ENDPOINT;
const runtimes = [process.env.KUBERNETES_TEST_MULTINODE_RUNTIME_A, process.env.KUBERNETES_TEST_MULTINODE_RUNTIME_B];
const dualStack = process.env.KUBERNETES_TEST_MULTINODE_DUAL_STACK === "true";

test("a shortened Pod deadline stops the running container and records an event", {
  skip: !endpoint || runtimes.some((runtime) => !runtime), timeout: 120_000,
}, async () => {
  const api = new KubernetesApiClient(endpoint!, "smoke-token");
  const clients = runtimes.map((runtimeEndpoint) => new CriV1Client({ runtimeEndpoint: runtimeEndpoint!, requestTimeoutMs: 30_000 }));
  const namespace = `deadline-${randomUUID().slice(0, 10)}`;
  const core = `/api/v1/namespaces/${namespace}`;
  let uid: string | undefined;
  const cleanup = async (): Promise<void> => {
    if (uid === undefined) return;
    await api.delete(`/api/v1/namespaces/${namespace}`, { preconditions: { uid } });
    const deadline = Date.now() + 60_000;
    while (Date.now() < deadline) {
      let deleted = false;
      try { await api.get(`/api/v1/namespaces/${namespace}`); }
      catch (error) {
        if (!(error instanceof KubernetesApiError) || error.statusCode !== 404) throw error;
        deleted = true;
      }
      if (deleted) {
        const sandboxes = await Promise.all(clients.map((client) => client.listPodSandboxes({
          filter: { label_selector: { "io.kubernetes.pod.namespace": namespace } },
        })));
        if (sandboxes.every((result) => result.items.length === 0)) return;
      }
      await delay(1_000);
    }
    assert.fail("The deadline namespace and its runtime sandboxes must be cleaned up");
  };
  try {
    const ns = await api.create<KubernetesObject>("/api/v1/namespaces", {
      apiVersion: "v1", kind: "Namespace", metadata: { name: namespace },
    });
    uid = String(ns.metadata.uid);
    await api.create(core + "/pods", {
      apiVersion: "v1", kind: "Pod", metadata: { name: "deadline", namespace },
      spec: { automountServiceAccountToken: false, activeDeadlineSeconds: 60, terminationGracePeriodSeconds: 1,
        containers: [{ name: "work", image: "localhost/smoke:local", imagePullPolicy: "Never",
          command: ["/bin/sh", "-c", "exec sleep 3600"] }] },
    });
    const waitForStatus = async (phase: string): Promise<Record<string, unknown>> => {
      const deadline = Date.now() + 60_000;
      let status: Record<string, unknown> = {};
      while (Date.now() < deadline) {
        status = record((await api.get<KubernetesObject>(core + "/pods/deadline")).status) ?? {};
        if (status.phase === phase) return status;
        await delay(500);
      }
      assert.fail(`Pod did not reach ${phase}: ${JSON.stringify(status)}`);
    };
    const running = await waitForStatus("Running");
    assert.equal(typeof running.startTime, "string");
    await api.patch(core + "/pods/deadline", { spec: { activeDeadlineSeconds: 1 } });
    const failed = await waitForStatus("Failed");
    assert.equal(failed.reason, "DeadlineExceeded");
    assert.equal(failed.startTime, running.startTime);
    const eventDeadline = Date.now() + 15_000;
    let found = false;
    while (Date.now() < eventDeadline && !found) {
      found = (await api.list(core + "/events")).items.some((event) => event.reason === "DeadlineExceeded" && event.type === "Normal");
      if (!found) await delay(500);
    }
    assert.ok(found, "A Normal DeadlineExceeded event must be recorded");
  } finally {
    try { await cleanup(); }
    finally { for (const client of clients) client.close(); }
  }
});

test("separate nodes schedule Pods and route Services and DNS in both directions", {
  skip: !endpoint || runtimes.some((runtime) => !runtime), timeout: 240_000,
}, async () => {
  const api = new KubernetesApiClient(endpoint!, "smoke-token");
  const clients = runtimes.map((runtimeEndpoint) => new CriV1Client({ runtimeEndpoint: runtimeEndpoint!, requestTimeoutMs: 30_000 }));
  const namespace = `multi-${randomUUID().slice(0, 10)}`;
  const core = `/api/v1/namespaces/${namespace}`;
  let uid: string | undefined;
  const cleanup = async (): Promise<void> => {
    if (uid === undefined) return;
    await api.delete(`/api/v1/namespaces/${namespace}`, { preconditions: { uid } });
    const deadline = Date.now() + 60_000;
    while (Date.now() < deadline) {
      let deleted = false;
      try { await api.get(`/api/v1/namespaces/${namespace}`); }
      catch (error) {
        if (!(error instanceof KubernetesApiError) || error.statusCode !== 404) throw error;
        deleted = true;
      }
      if (deleted) {
        const sandboxes = await Promise.all(clients.map((client) => client.listPodSandboxes({
          filter: { label_selector: { "io.kubernetes.pod.namespace": namespace } },
        })));
        if (sandboxes.every((result) => result.items.length === 0)) return;
      }
      await delay(1_000);
    }
    assert.fail("Namespace and both runtimes must be cleaned up");
  };
  try {
    const ns = await api.create<KubernetesObject>("/api/v1/namespaces", {
      apiVersion: "v1", kind: "Namespace", metadata: { name: namespace },
    });
    uid = String(ns.metadata.uid);
    for (const name of ["a", "b"]) {
      await api.create(core + "/services", {
        apiVersion: "v1", kind: "Service", metadata: { name: "web-" + name, namespace },
        spec: { selector: { app: "web-" + name }, ports: [{ port: 80, targetPort: 18080 }],
          ...(dualStack ? { ipFamilyPolicy: "RequireDualStack", ipFamilies: ["IPv4", "IPv6"] } : {}) },
      });
      await api.create(core + "/pods", {
        apiVersion: "v1", kind: "Pod", metadata: { name: "web-" + name, namespace, labels: { app: "web-" + name } },
        spec: { nodeSelector: { "kubernetes.io/hostname": "smoke-node-" + name }, automountServiceAccountToken: false,
          terminationGracePeriodSeconds: 0, containers: [{ name: "web", image: "localhost/smoke:local", imagePullPolicy: "Never",
            command: ["/bin/sh", "-c", `mkdir -p /tmp/web && printf node-${name} > /tmp/web/index.html && exec httpd -f -p 18080 -h /tmp/web`],
            ports: [{ containerPort: 18080 }], readinessProbe: { httpGet: { path: "/", port: 18080 }, periodSeconds: 1 } }] },
      });
    }
    const deadline = Date.now() + 120_000;
    let pods: KubernetesObject[] = [];
    const ready = (pod: KubernetesObject): boolean => {
      const status = record(pod.status);
      return typeof status?.podIP === "string" && status.podIP !== "" &&
        records(status.containerStatuses).some((container) => container.ready === true);
    };
    while (Date.now() < deadline) {
      pods = (await api.list(core + "/pods")).items;
      if (pods.length === 2 && pods.every(ready)) break;
      await delay(1_000);
    }
    assert.equal(pods.length, 2);
    assert.ok(pods.every(ready), "Pods must be ready with IP addresses: " + JSON.stringify(pods.map((pod) => ({
      name: pod.metadata.name, node: pod.spec?.nodeName, status: pod.status,
    }))));
    for (const [index, name] of ["a", "b"].entries()) {
      const pod = pods.find((item) => item.metadata.name === "web-" + name);
      assert.ok(pod, `Pod ${name} must exist: ${JSON.stringify(pods)}`);
      assert.equal(record(pod.spec)?.nodeName, "smoke-node-" + name);
      const status = record(pod.status);
      const id = String(records(status?.containerStatuses)[0]?.containerID ?? "").split("://")[1];
      assert.ok(id, `Pod ${name} must be running: ${JSON.stringify(status)}`);
      const nodeProxy = `/api/v1/nodes/smoke-node-${name}:10250/proxy`;
      const desired = await api.list(nodeProxy + "/pods");
      assert.ok(desired.items.some((item) => item.metadata.uid === pod.metadata.uid));
      const running = await api.list(nodeProxy + "/runningpods/");
      const runtimePod = running.items.find((item) => item.metadata.uid === pod.metadata.uid);
      assert.ok(runtimePod, `Pod ${name} must appear in the runtime list`);
      assert.ok(records(runtimePod.spec?.containers).some((container) => container.name === "web"));
      const other = pods.find((item) => item.metadata.name === "web-" + (name === "a" ? "b" : "a"));
      const remoteIp = String(record(other?.status)?.podIP ?? "");
      assert.match(remoteIp, /^10\.244\.[12]\./);
      const remote = name === "a" ? "b" : "a";
      const urls = [`http://${remoteIp}:18080/`, `http://web-${remote}/`];
      if (dualStack) {
        const otherIps = records(record(other?.status)?.podIPs).map((entry) => String(entry.ip));
        const hostIps = records(status?.hostIPs).map((entry) => String(entry.ip));
        const ipv6 = otherIps.find((address) => isIP(address) === 6);
        const service = await api.get<KubernetesObject>(core + "/services/web-" + remote);
        const serviceIps = Array.isArray(service.spec?.clusterIPs) ? service.spec.clusterIPs : [];
        const serviceIpv6 = serviceIps.find((address): address is string => typeof address === "string" && isIP(address) === 6);
        assert.deepEqual(otherIps.map((address) => isIP(address)), [4, 6]);
        assert.deepEqual(hostIps.map((address) => isIP(address)), [4, 6]);
        assert.ok(ipv6 && serviceIpv6);
        urls.push(`http://[${ipv6}]:18080/`, `http://[${serviceIpv6}]/`);
      }
      for (const url of urls) {
        let output = "";
        for (let attempt = 0; attempt < 40; attempt++) {
          const result = await clients[index]!.execSync({ container_id: id, cmd: ["wget", "-T", "2", "-Y", "off", "-O", "-", url], timeout: 5 });
          if (result.exit_code === 0) { output = result.stdout.toString(); break; }
          await delay(500);
        }
        assert.equal(output, "node-" + remote, `Cross-node request to ${url}`);
      }
    }
    if (dualStack) {
      for (const [index, name] of ["a", "b"].entries()) {
        await api.create(core + "/pods", {
          apiVersion: "v1", kind: "Pod", metadata: { name: "host-" + name, namespace },
          spec: { nodeSelector: { "kubernetes.io/hostname": "smoke-node-" + name }, hostNetwork: true,
            automountServiceAccountToken: false, terminationGracePeriodSeconds: 0,
            containers: [{ name: "pause", image: "localhost/smoke:local", imagePullPolicy: "Never",
              command: ["/bin/sh", "-c", "exec sleep 3600"] }] },
        });
        const deadline = Date.now() + 60_000;
        let status: Record<string, unknown> = {};
        while (Date.now() < deadline) {
          status = record((await api.get<KubernetesObject>(core + "/pods/host-" + name)).status) ?? {};
          if (status.phase === "Running") break;
          await delay(500);
        }
        assert.equal(status.phase, "Running", JSON.stringify(status));
        const addresses = records(status.hostIPs).map((entry) => String(entry.ip));
        assert.deepEqual(addresses, [`10.200.0.${index + 2}`, `fd00:200::${index + 2}`]);
        assert.deepEqual(records(status.podIPs).map((entry) => entry.ip), addresses);
        assert.equal(status.podIP, addresses[0]);
      }
    }
    if (process.env.KUBERNETES_TEST_MULTINODE_POLICY === "true") {
      const source = pods.find((pod) => pod.metadata.name === "web-a");
      const target = pods.find((pod) => pod.metadata.name === "web-b");
      const containerId = String(records(record(source?.status)?.containerStatuses)[0]?.containerID ?? "").split("://")[1];
      const targetIp = String(record(target?.status)?.podIP ?? "");
      assert.ok(containerId);
      assert.match(targetIp, /^10\.244\.[12]\./);
      const checkTraffic = async (allowed: boolean): Promise<void> => {
        const deadline = Date.now() + 30_000;
        while (Date.now() < deadline) {
          const result = await clients[0]!.execSync({ container_id: containerId,
            cmd: ["wget", "-T", "1", "-Y", "off", "-O", "-", `http://${targetIp}:18080/`], timeout: 3 });
          if (allowed ? result.exit_code === 0 && result.stdout.toString() === "node-b" : result.exit_code !== 0) return;
          await delay(500);
        }
        assert.fail(`Cross-node traffic did not become ${allowed ? "allowed" : "denied"}`);
      };
      const policyPath = `/apis/networking.k8s.io/v1/namespaces/${namespace}/networkpolicies`;
      const policy = (name: string, spec: Record<string, unknown>) => api.create(policyPath, {
        apiVersion: "networking.k8s.io/v1", kind: "NetworkPolicy", metadata: { name, namespace }, spec,
      });
      await policy("deny-ingress", { podSelector: { matchLabels: { app: "web-b" } }, policyTypes: ["Ingress"], ingress: [] });
      await checkTraffic(false);
      await policy("allow-ingress", { podSelector: { matchLabels: { app: "web-b" } }, policyTypes: ["Ingress"],
        ingress: [{ from: [{ podSelector: { matchLabels: { app: "web-a" } } }], ports: [{ port: 18080 }] }] });
      await checkTraffic(true);
      await policy("deny-egress", { podSelector: { matchLabels: { app: "web-a" } }, policyTypes: ["Egress"], egress: [] });
      await checkTraffic(false);
      await policy("allow-egress", { podSelector: { matchLabels: { app: "web-a" } }, policyTypes: ["Egress"],
        egress: [{ to: [{ podSelector: { matchLabels: { app: "web-b" } } }], ports: [{ port: 18080 }] }] });
      await checkTraffic(true);
    }
  } finally {
    try { await cleanup(); }
    finally { for (const client of clients) client.close(); }
  }
});
