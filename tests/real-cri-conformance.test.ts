import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { setTimeout as delay } from "node:timers/promises";
import { isIP } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { record, records } from "../src/api/json.js";
import type { KubernetesObject } from "../src/api/types.js";
import { CsiNodePluginManager } from "../src/node/csi-node-plugins.js";
import { ClusterDnsServer } from "../src/node/cluster-dns-server.js";
import { DRANodePluginManager } from "../src/node/dra-node-plugins.js";
import { KubernetesApiClient } from "../src/node/kubernetes-api-client.js";
import { LinuxIptablesNetworkPolicyBackend, type NetworkPolicyBackend, type NetworkPolicyPolicyState } from "../src/node/network-policy-agent.js";
import { LinuxNftablesNetworkPolicyBackend } from "../src/node/nftables-network-policy.js";
import { LinuxNftablesServiceProxyBackend } from "../src/node/nftables-service-proxy.js";
import { PodRuntimeReconciler } from "../src/node/pod-runtime-reconciler.js";
import { LinuxIptablesServiceProxyBackend, type ServiceProxyBackend } from "../src/node/service-proxy.js";
import { CriV1Client } from "../src/runtime/cri-client.js";
import { KubeApiServer } from "../src/server/kube-api-server.js";

const endpoint = process.env.KUBERNETES_TEST_CRI_ENDPOINT;
const image = process.env.KUBERNETES_TEST_CRI_IMAGE;
const podNetwork = process.env.KUBERNETES_TEST_CRI_POD_NETWORK === "true";
const serviceProxy = process.env.KUBERNETES_TEST_CRI_ISOLATED_PROXY === "true";
const networkPolicy = process.env.KUBERNETES_TEST_CRI_ISOLATED_POLICY === "true";
const clusterDns = process.env.KUBERNETES_TEST_CRI_ISOLATED_DNS === "true";
const nftables = process.env.KUBERNETES_TEST_CRI_ISOLATED_NFTABLES === "true";

test("Pod lifecycle and optional networking use a real CRI runtime", {
  skip: !endpoint || !image, timeout: 120_000,
}, async () => {
  const directory = await mkdtemp(join(tmpdir(), "real-cri-"));
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "smoke-token" });
  const cri = new CriV1Client({ runtimeEndpoint: endpoint, requestTimeoutMs: 30_000 });
  let runtime: PodRuntimeReconciler | undefined;
  let uid: string | undefined;
  let logPath: string | undefined;
  let proxy: ServiceProxyBackend | undefined;
  let policyBackend: NetworkPolicyBackend | undefined;
  let dns: ClusterDnsServer | undefined;
  let clientUid: string | undefined;
  let failure: unknown;
  try {
    await server.listen();
    const native = (server as unknown as { server: { address(): { port: number } } }).server;
    const api = new KubernetesApiClient(`http://127.0.0.1:${native.address().port}`, "smoke-token");
    const name = "smoke-" + randomUUID().slice(0, 12);
    const pod = await api.create<KubernetesObject>("/api/v1/namespaces/default/pods", {
      apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", labels: { app: "server" } },
      spec: { nodeName: "smoke-node", hostNetwork: !podNetwork, dnsPolicy: "Default", automountServiceAccountToken: false,
        containers: [{ name: "app", image, imagePullPolicy: "Never", command: ["/bin/sh", "-c", podNetwork
          ? "mkdir -p /tmp/smoke-http && printf real-network > /tmp/smoke-http/index.html && exec httpd -f -p 18080 -h /tmp/smoke-http"
          : "sleep 120"] }] },
    });
    uid = String(pod.metadata.uid);
    logPath = join(directory, "logs", `default_${name}_${uid}`, "app", "0.log");
    const csi = new CsiNodePluginManager(api, "smoke-node", join(directory, "csi"));
    const dra = new DRANodePluginManager(api, join(directory, "dra"), join(directory, "dra-state.json"));
    runtime = new PodRuntimeReconciler(api, cri, "smoke-node", "127.0.0.1", csi, dra, join(directory, "pods"),
      undefined, undefined, undefined, undefined, undefined, undefined, undefined, undefined, join(directory, "logs"));
    await runtime.reconcile(pod);
    const stored = await api.get<KubernetesObject>(`/api/v1/namespaces/default/pods/${name}`);
    assert.equal(record(stored.status)?.phase, "Running", JSON.stringify(stored.status));
    const status = records(record(stored.status)?.containerStatuses)[0];
    const containerId = String(status?.containerID ?? "").split("://")[1];
    assert.ok(containerId);
    const result = await cri.execSync({ container_id: containerId, cmd: ["/bin/sh", "-c", "printf real-cri"], timeout: 10 });
    assert.equal(result.exit_code, 0);
    assert.equal(result.stdout.toString(), "real-cri");
    if (podNetwork) {
      const podIp = String(record(stored.status)?.podIP ?? "");
      assert.ok(isIP(podIp), "Pod must receive an IP from the CNI");
      let body = "";
      for (let attempt = 0; attempt < 30; attempt++) {
        try {
          const response = await fetch(`http://${isIP(podIp) === 6 ? `[${podIp}]` : podIp}:18080/`, {
            signal: AbortSignal.timeout(1_000),
          });
          if (response.ok) { body = await response.text(); break; }
        } catch { /* Wait for the container's HTTP server. */ }
        await delay(200);
      }
      assert.equal(body, "real-network");
      if (serviceProxy) {
        const service = await api.create<KubernetesObject>("/api/v1/namespaces/default/services", {
          apiVersion: "v1", kind: "Service", metadata: { name, namespace: "default" },
          spec: { ports: [{ name: "http", port: 80, targetPort: 18080, protocol: "TCP" }] },
        });
        const slice = await api.create<KubernetesObject>("/apis/discovery.k8s.io/v1/namespaces/default/endpointslices", {
          apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice",
          metadata: { name, namespace: "default", labels: { "kubernetes.io/service-name": name } },
          addressType: "IPv4", ports: [{ name: "http", port: 18080, protocol: "TCP" }],
          endpoints: [{ addresses: [podIp], nodeName: "smoke-node", conditions: { ready: true } }],
        });
        proxy = nftables ? new LinuxNftablesServiceProxyBackend() : new LinuxIptablesServiceProxyBackend();
        await proxy.sync([service], [slice], "smoke-node", undefined, new AbortController().signal);
        const clusterIp = String(record(service.spec)?.clusterIP ?? "");
        assert.ok(isIP(clusterIp));
        const response = await fetch(`http://${clusterIp}/`, { signal: AbortSignal.timeout(5_000) });
        assert.equal(await response.text(), "real-network");
        if (clusterDns) {
          dns = new ClusterDnsServer(api, { bindAddresses: ["10.244.0.1"] });
          await dns.listen();
        }
        if (networkPolicy || clusterDns) {
          const clientName = `${name}-client`;
          const client = await api.create<KubernetesObject>("/api/v1/namespaces/default/pods", {
            apiVersion: "v1", kind: "Pod", metadata: { name: clientName, namespace: "default", labels: { app: "client" } },
            spec: { nodeName: "smoke-node", dnsPolicy: clusterDns ? "None" : "Default", automountServiceAccountToken: false,
              ...(clusterDns ? { dnsConfig: { nameservers: ["10.244.0.1"],
                searches: ["default.svc.cluster.local", "svc.cluster.local", "cluster.local"],
                options: [{ name: "ndots", value: "5" }] } } : {}),
              containers: [{ name: "client", image, imagePullPolicy: "Never", command: ["sleep", "120"] }] },
          });
          clientUid = String(client.metadata.uid);
          await runtime.reconcile(client);
          const storedClient = await api.get<KubernetesObject>(`/api/v1/namespaces/default/pods/${clientName}`);
          const clientStatus = records(record(storedClient.status)?.containerStatuses)[0];
          const clientId = String(clientStatus?.containerID ?? "").split("://")[1];
          assert.ok(clientId);
          if (clusterDns) {
            for (const host of [`${name}.default.svc.cluster.local`, name]) {
              const result = await cri.execSync({ container_id: clientId,
                cmd: ["wget", "-T", "2", "-Y", "off", "-O", "-", `http://${host}/`], timeout: 5 });
              assert.equal(result.exit_code, 0, result.stderr.toString());
              assert.equal(result.stdout.toString(), "real-network");
            }
          }
          if (networkPolicy) {
          const requestFromClient = () => cri.execSync({ container_id: clientId,
            cmd: ["wget", "-T", "2", "-Y", "off", "-O", "-", `http://${clusterIp}/`], timeout: 5 });
          const baseline = await requestFromClient();
          assert.equal(baseline.exit_code, 0, baseline.stderr.toString());
          assert.equal(baseline.stdout.toString(), "real-network");
            const policyPath = "/apis/networking.k8s.io/v1/namespaces/default/networkpolicies";
            const deny = await api.create<KubernetesObject>(policyPath, {
              apiVersion: "networking.k8s.io/v1", kind: "NetworkPolicy", metadata: { name: `${name}-deny`, namespace: "default" },
              spec: { podSelector: { matchLabels: { app: "server" } }, policyTypes: ["Ingress"], ingress: [] },
            });
            const namespace = await api.get<KubernetesObject>("/api/v1/namespaces/default");
            const namespaces = new Map([["default", namespace]]);
            const state = (object: KubernetesObject, direction: "Ingress" | "Egress" = "Ingress"): NetworkPolicyPolicyState => ({
              object, namespace: "default", spec: record(object.spec) ?? {}, policyTypes: new Set([direction]),
            });
            policyBackend = nftables ? new LinuxNftablesNetworkPolicyBackend() : new LinuxIptablesNetworkPolicyBackend();
            await policyBackend.sync([state(deny)], namespaces, [stored, storedClient], [], "smoke-node");
            assert.notEqual((await requestFromClient()).exit_code, 0, "Ingress must be denied");
            const allow = await api.create<KubernetesObject>(policyPath, {
              apiVersion: "networking.k8s.io/v1", kind: "NetworkPolicy", metadata: { name: `${name}-allow`, namespace: "default" },
              spec: { podSelector: { matchLabels: { app: "server" } }, policyTypes: ["Ingress"],
                ingress: [{ from: [{ podSelector: { matchLabels: { app: "client" } } }], ports: [{ port: 18080 }] }] },
            });
            await policyBackend.sync([state(deny), state(allow)], namespaces, [stored, storedClient], [], "smoke-node");
            const permitted = await requestFromClient();
            assert.equal(permitted.exit_code, 0);
            assert.equal(permitted.stdout.toString(), "real-network");
            const denyEgress = await api.create<KubernetesObject>(policyPath, {
              apiVersion: "networking.k8s.io/v1", kind: "NetworkPolicy", metadata: { name: `${name}-deny-egress`, namespace: "default" },
              spec: { podSelector: { matchLabels: { app: "client" } }, policyTypes: ["Egress"], egress: [] },
            });
            await policyBackend.sync([state(deny), state(allow), state(denyEgress, "Egress")], namespaces, [stored, storedClient], [], "smoke-node");
            assert.notEqual((await requestFromClient()).exit_code, 0, "Egress must be denied");
            const allowEgress = await api.create<KubernetesObject>(policyPath, {
              apiVersion: "networking.k8s.io/v1", kind: "NetworkPolicy", metadata: { name: `${name}-allow-egress`, namespace: "default" },
              spec: { podSelector: { matchLabels: { app: "client" } }, policyTypes: ["Egress"],
                egress: [{ to: [{ podSelector: { matchLabels: { app: "server" } } }], ports: [{ port: 18080 }] }] },
            });
            await policyBackend.sync([state(deny), state(allow), state(denyEgress, "Egress"), state(allowEgress, "Egress")],
              namespaces, [stored, storedClient], [], "smoke-node");
            const allowedEgress = await requestFromClient();
            assert.equal(allowedEgress.exit_code, 0, allowedEgress.stderr.toString());
            assert.equal(allowedEgress.stdout.toString(), "real-network");
          }
        }
      }
    }
    await runtime.reconcile(stored);
    const containers = await cri.listContainers({ filter: { label_selector: { "io.kubernetes.pod.uid": uid } } });
    assert.equal(containers.containers.length, 1);
  } catch (error) {
    const output = logPath === undefined ? "" : await readFile(logPath, "utf8").catch(() => "");
    failure = new Error(`Real CRI smoke check failed. Container log ${JSON.stringify(output)}`, { cause: error });
  } finally {
    dns?.close();
    if (policyBackend !== undefined) {
      try { await policyBackend.sync([], new Map(), [], [], "smoke-node"); }
      catch (error) { failure ??= error; }
    }
    if (proxy !== undefined) {
      try {
        await proxy.sync([], [], "smoke-node", undefined, new AbortController().signal);
        await proxy.stop?.();
      } catch (error) { failure ??= error; }
    }
    try {
      if (clientUid !== undefined && runtime !== undefined) {
        try { await runtime.terminatePod(clientUid, 0); }
        catch (error) { failure ??= error; }
      }
      if (uid !== undefined && runtime !== undefined) {
        try {
          await runtime.terminatePod(uid, 0);
          const sandboxes = await cri.listPodSandboxes({ filter: { label_selector: { "io.kubernetes.pod.uid": uid } } });
          assert.equal(sandboxes.items.length, 0);
        }
        catch (error) { failure ??= error; }
      }
    }
    finally {
      cri.close();
      await server.close();
      await rm(directory, { recursive: true, force: true });
    }
  }
  if (failure !== undefined) throw failure;
});
