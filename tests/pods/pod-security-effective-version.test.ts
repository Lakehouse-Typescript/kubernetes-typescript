import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { PodSecurityAdmission } from "../../src/cluster/pod-security-admission.js";
import type { PodSecurityConfiguration } from "../../src/cluster/pod-security-policy.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

const registry = new ResourceRegistry();
const namespaces = registry.getByPlural("namespaces")!, pods = registry.getByPlural("pods")!;
const label = "pod-security.kubernetes.io/";

function namespace(name: string, labels: Record<string, string> = {}): KubernetesObject {
  return { apiVersion: "v1", kind: "Namespace", metadata: { name, labels } };
}

function sysctlPod(sysctl: string): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name: "tuned", namespace: "tuned" },
    spec: { securityContext: { sysctls: [{ name: sysctl, value: "1" }] }, containers: [{ name: "app", image: "app" }] } };
}

test("Pod Security never applies a policy newer than the emulated version", async () => {
  for (const version of ["latest", "v1.37", "v1.99"]) {
    const store = new MemoryObjectStore();
    try {
      await store.create(namespaces, namespace("tuned", { [label + "enforce"]: "baseline", [label + "enforce-version"]: version }));
      const emulated = new PodSecurityAdmission(store, registry, {}, "1.36");
      await assert.rejects(emulated.admit(pods, sysctlPod("net.ipv4.tcp_slow_start_after_idle")),
        (error: unknown) => error instanceof ApiError && error.reason === "Forbidden" && /forbidden sysctls/.test(error.message));
      await emulated.admit(pods, sysctlPod("net.ipv4.tcp_rmem"));
      await new PodSecurityAdmission(store, registry).admit(pods, sysctlPod("net.ipv4.tcp_slow_start_after_idle"));
    } finally { await store.close(); }
  }
});

test("policy labels on an exempt namespace return a warning", async () => {
  const store = new MemoryObjectStore();
  const warnings = async (object: KubernetesObject, previous?: KubernetesObject, defaults?: PodSecurityConfiguration["defaults"]) =>
    (await new PodSecurityAdmission(store, registry, { ...(defaults === undefined ? {} : { defaults }),
      exemptions: { namespaces: ["exempt"] } }).admit(namespaces, object, previous)).warnings;
  const ignored = (policy: string) => ['namespace "exempt" is exempt from Pod Security, and the policy (' + policy + ") will be ignored"];
  const restricted = namespace("exempt", { [label + "enforce"]: "restricted" });
  try {
    assert.deepEqual(await warnings(restricted), ignored("enforce=restricted:latest"));
    assert.deepEqual(await warnings(namespace("exempt", { [label + "enforce"]: "restricted", [label + "enforce-version"]: "v1.0",
      [label + "audit"]: "restricted", [label + "warn"]: "baseline" }), namespace("exempt")),
    ignored("enforce=restricted:v1.0, audit=restricted:latest, warn=baseline:latest"));

    assert.deepEqual(await warnings(restricted, restricted), []);
    assert.deepEqual(await warnings(namespace("exempt", { [label + "enforce"]: "privileged" })), []);
    assert.deepEqual(await warnings(namespace("exempt")), []);
    assert.deepEqual(await warnings(restricted, undefined, { enforce: "restricted", warn: "restricted" }), []);
    assert.deepEqual(await warnings(namespace("other", { [label + "enforce"]: "restricted" })), []);
  } finally { await store.close(); }
});
