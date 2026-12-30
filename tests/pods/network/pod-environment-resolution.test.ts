import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import type { CsiNodePluginManager } from "../../../src/node/csi-node-plugins.js";
import { KubernetesApiError, type KubernetesApiClient } from "../../../src/node/kubernetes-api-client.js";
import { PodVolumeManager } from "../../../src/node/pod-volume-manager.js";

type Value = Record<string, unknown>;
function object(kind: string, name: string, fields: Value, namespace = "ns"): KubernetesObject {
  return { apiVersion: "v1", kind, metadata: { name, namespace }, ...fields };
}

test("Pod environments resolve sources, field references, resources and service links", async () => {
  const root = await mkdtemp(join(tmpdir(), "kts-environment-"));
  const reads: string[] = [];
  const objects: Record<string, unknown> = {
    "/api/v1/namespaces/ns/configmaps/config": { data: { A: "config", "bad=key": "skip", EMPTY: "" } },
    "/api/v1/namespaces/ns/secrets/secret": { data: { A: Buffer.from("secret").toString("base64") } },
    "/api/v1/nodes/worker": { status: { allocatable: { cpu: "4", memory: "8Gi", "ephemeral-storage": "10Gi" } } },
  };
  const api = { async get(path: string) {
    reads.push(path);
    if (path.endsWith("/broken")) throw new KubernetesApiError(503, "Unavailable", "unavailable");
    if (!(path in objects)) throw new KubernetesApiError(404, "NotFound", "missing");
    return objects[path];
  } } as unknown as KubernetesApiClient;
  const services = [
    object("Service", "kubernetes", { spec: { clusterIP: "10.96.0.1", ports: [{ port: 443 }] } }, "default"),
    object("Service", "web", { spec: { clusterIP: "2001:db8::1", ports: [{ name: "http", port: 80 }] } }),
  ];
  const manager = new PodVolumeManager(api, root, {} as CsiNodePluginManager, "worker", false, () => services);
  const container: Value = { name: "app", resources: { requests: { cpu: "250m" } },
    envFrom: [{ prefix: "C_", configMapRef: { name: "config" } }, { secretRef: { name: "secret" } },
      { configMapRef: { name: "absent", optional: true } }],
    env: [
      { name: "COPY", value: "$(C_A)/$(A)/$$(A)/$(UNKNOWN)" },
      { name: "A", value: "override" },
      { name: "NAME", valueFrom: { fieldRef: { fieldPath: "metadata.name" } } },
      { name: "LABEL", valueFrom: { fieldRef: { fieldPath: "metadata.labels['app']" } } },
      { name: "IPS", valueFrom: { fieldRef: { fieldPath: "status.podIPs" } } },
      { name: "SA", valueFrom: { fieldRef: { fieldPath: "spec.serviceAccountName" } } },
      { name: "CPU", valueFrom: { resourceFieldRef: { resource: "limits.cpu", divisor: "1m" } } },
      { name: "MEM", valueFrom: { resourceFieldRef: { resource: "limits.memory", divisor: "1Gi" } } },
      { name: "INIT", valueFrom: { resourceFieldRef: { containerName: "init", resource: "requests.cpu", divisor: "1m" } } },
      { name: "OPTIONAL", valueFrom: { secretKeyRef: { name: "missing", key: "x", optional: true } } },
      { name: "OPTIONAL_MISSING_OBJECT", valueFrom: { configMapKeyRef: { name: "absent", key: "x", optional: true } } },
      { name: "MISSING_KEY", valueFrom: { configMapKeyRef: { name: "config", key: "none", optional: true } } },
      { name: "REUSED", valueFrom: { configMapKeyRef: { name: "config", key: "A" } } },
    ], command: ["echo", "$(COPY)"], args: ["$(CPU)"] };
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: {
    name: "web", namespace: "ns", uid: "uid", labels: { app: "web" },
  }, spec: { containers: [container], initContainers: [{ name: "init", resources: { requests: { cpu: "500m" } } }] },
  status: { podIPs: [{ ip: "10.0.0.1" }, { ip: "2001:db8::1" }] } };
  try {
    const prepared = await manager.prepare(pod);
    const settings = await manager.containerSettings(container, prepared);
    const env = new Map(settings.envs.map(({ key, value }) => [key, value!.toString()]));
    assert.equal(env.get("COPY"), "config/secret/$(A)/$(UNKNOWN)");
    assert.equal(env.get("A"), "override");
    assert.equal(env.get("NAME"), "web");
    assert.equal(env.get("LABEL"), "web");
    assert.equal(env.get("IPS"), "10.0.0.1,2001:db8::1");
    assert.equal(env.get("SA"), "default");
    assert.equal(env.get("CPU"), "4000");
    assert.equal(env.get("MEM"), "8");
    assert.equal(env.get("INIT"), "500");
    assert.equal(env.get("REUSED"), "config");
    assert.equal(env.has("OPTIONAL"), false);
    assert.equal(env.has("OPTIONAL_MISSING_OBJECT"), false);
    assert.equal(env.has("MISSING_KEY"), false);
    assert.equal(env.get("WEB_PORT"), "tcp://[2001:db8::1]:80");
    assert.equal(env.get("KUBERNETES_SERVICE_PORT"), "443");
    assert.deepEqual(settings.args, ["4000"]);
    assert.equal(reads.filter((path) => path.endsWith("/config")).length, 1);
    assert.equal(reads.filter((path) => path.endsWith("/worker")).length, 1);
    const failures: Array<[Value, RegExp]> = [
      [{ envFrom: [{}] }, /select one/],
      [{ envFrom: [{ configMapRef: {} }] }, /requires a name/],
      [{ envFrom: [{ secretRef: { name: "broken", optional: true } }] }, /unavailable/],
      [{ env: [{ name: "X", valueFrom: { fieldRef: {} } }] }, /fieldPath is required/],
      [{ env: [{ name: "X", valueFrom: { fieldRef: { fieldPath: "unknown" } } }] }, /not supported/],
      [{ env: [{ name: "X", valueFrom: { resourceFieldRef: { containerName: "missing", resource: "limits.cpu" } } }] }, /was not found/],
      [{ env: [{ name: "X", valueFrom: { secretKeyRef: { name: "secret" } } }] }, /requires name and key/],
      [{ env: [{ name: "X", valueFrom: { configMapKeyRef: { name: "broken", key: "x" } } }] }, /unavailable/],
      [{ env: [{ name: "X", valueFrom: { configMapKeyRef: { name: "config", key: "missing" } } }] }, /does not contain key/],
      [{ env: [{ name: "X", valueFrom: {} }] }, /must select/],
    ];
    for (const [invalid, error] of failures) await assert.rejects(manager.containerSettings(invalid, prepared), error);
    pod.spec!.enableServiceLinks = false;
    const disabled = await manager.containerSettings({ name: "app" }, prepared);
    assert.ok(disabled.envs.some((entry) => entry.key === "KUBERNETES_SERVICE_HOST"));
    assert.equal(disabled.envs.some((entry) => entry.key === "WEB_SERVICE_HOST"), false);
  } finally { await rm(root, { recursive: true, force: true }); }
});
