import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { managedPodHosts, podIpsFromStatus, podKernelHostname } from "../../../src/node/pod-hosts-file.js";
import { podHostnameCauses } from "../../../src/api/pod-hostnames.js";

const pod: KubernetesObject = {
  apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "demo" },
  spec: { hostname: "server", subdomain: "servers" },
};

test("managed hosts includes each address and the pod's qualified and short names", () => {
  const hosts = managedPodHosts(pod, ["10.0.0.2", "fd00::2", "invalid"], "example.local");
  assert.match(hosts, /^# Kubernetes-managed hosts file\.\n127\.0\.0\.1\tlocalhost\n/);
  assert.match(hosts, /10\.0\.0\.2\tserver\.servers\.demo\.svc\.example\.local\tserver\n/);
  assert.match(hosts, /fd00::2\tserver\.servers\.demo\.svc\.example\.local\tserver\n/);
  assert.doesNotMatch(hosts, /invalid/);
  assert.deepEqual(podIpsFromStatus({ podIPs: [{ ip: "10.0.0.2" }, { ip: "fd00::2" }, { ip: "invalid" }] }),
    ["10.0.0.2", "fd00::2"]);
});

test("host network preserves node hosts and appends safe aliases", () => {
  const hostPod = { ...pod, spec: { hostNetwork: true, hostAliases: [
    { ip: "192.0.2.1", hostnames: ["one", "two", "bad\nentry"] },
  ] } };
  assert.equal(managedPodHosts(hostPod, [], "cluster.local", "127.0.0.1 localhost\n"),
    "# Kubernetes-managed hosts file (host network).\n127.0.0.1 localhost\n\n# Entries added by HostAliases.\n192.0.2.1\tone\ttwo\n");
  assert.throws(() => managedPodHosts(hostPod, [], "cluster.local"), /Node hosts file/);
});

test("a pod without a subdomain uses its short name", () => {
  assert.match(managedPodHosts({ ...pod, spec: {} }, ["10.0.0.2"], "cluster.local"), /10\.0\.0\.2\tweb\n/);
});

test("kernel hostnames follow subdomains and overrides", () => {
  assert.equal(podKernelHostname({ ...pod, spec: { setHostnameAsFQDN: true } }, "cluster.local"), "web");
  assert.equal(podKernelHostname({ ...pod, spec: { ...pod.spec, setHostnameAsFQDN: true } }, "cluster.local"),
    "server.servers.demo.svc.cluster.local");
  const override = { ...pod, spec: { ...pod.spec, hostnameOverride: "other.example" } };
  assert.equal(podKernelHostname(override, "cluster.local"), "other.example");
  assert.match(managedPodHosts(override, ["10.0.0.2"], "cluster.local"), /10\.0\.0\.2\tother\.example\n/);
  assert.equal(podKernelHostname({ ...pod, spec: { hostNetwork: true } }, "cluster.local"), undefined);
  assert.throws(() => podKernelHostname({ ...pod, spec: { hostname: "a".repeat(60), subdomain: "s", setHostnameAsFQDN: true } }, "cluster.local"), /nodename limit/);
});

test("hostname and host alias validation reports precise fields", () => {
  assert.deepEqual(podHostnameCauses({ hostnameOverride: "a".repeat(64),
    hostAliases: [{ ip: "192.0.2.1", hostnames: ["a".repeat(100)] }] }), []);
  assert.deepEqual(podHostnameCauses({ hostname: "bad.name", subdomain: "Bad", hostnameOverride: "bad_name",
    hostNetwork: true, setHostnameAsFQDN: true, hostAliases: [{ ip: "bad", hostnames: ["bad name"] }] })
    .map((cause) => cause.field), ["spec.hostname", "spec.subdomain", "spec.hostnameOverride", "spec.hostnameOverride",
    "spec.hostnameOverride", "spec.hostAliases[0].ip", "spec.hostAliases[0].hostnames[0]"]);
  assert.deepEqual(podHostnameCauses({ hostname: "web", subdomain: "service", hostnameOverride: "web.example",
    hostAliases: [{ ip: "fd00::2", hostnames: ["web.example"] }] }), []);
  assert.deepEqual(podHostnameCauses({ hostAliases: [null] }).map((cause) => cause.field), ["spec.hostAliases[0]"]);
});
