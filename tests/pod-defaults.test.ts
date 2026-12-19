import assert from "node:assert/strict";
import test from "node:test";
import { normalizeObject, ResourceRegistry } from "../src/api/resources.js";
import { defaultPodLevelResources } from "../src/api/pod-level-defaults.js";
import { RuntimeApiConfig } from "../src/api/runtime-config.js";
import { ServedResourceRegistry } from "../src/api/served-resource-registry.js";
import type { KubernetesObject } from "../src/api/types.js";
import { KubeApiServer } from "../src/server/kube-api-server.js";

test("Pod and template defaults follow their Kubernetes version and scope", () => {
  const catalog = new ResourceRegistry();
  const old = new ServedResourceRegistry(catalog, new RuntimeApiConfig(undefined, catalog.list(), { emulationVersion: "1.36" }));
  const input = { metadata: { name: "p" }, spec: { terminationGracePeriodSeconds: -1, containers: [
    { name: "app", image: "registry:5000/app", resources: { limits: { cpu: "500m" } },
      readinessProbe: { httpGet: { port: 8080 } }, env: [{ name: "NAME", valueFrom: { fieldRef: { fieldPath: "metadata.name" } } }] },
  ] }, status: { podIP: "10.0.0.1" } };
  assert.throws(() => normalizeObject(input, old.getByPlural("pods")!, "default"), /invalid/);
  const pod = normalizeObject(input, catalog.getByPlural("pods")!, "default");
  const container = (pod.spec!.containers as Array<Record<string, unknown>>)[0]!;
  assert.equal(pod.spec!.terminationGracePeriodSeconds, 1);
  assert.equal(pod.spec!.schedulerName, "default-scheduler");
  assert.deepEqual(pod.status!.podIPs, [{ ip: "10.0.0.1" }]);
  assert.equal(container.imagePullPolicy, "Always");
  assert.deepEqual(container.resources, { limits: { cpu: "500m" }, requests: { cpu: "500m" } });
  assert.deepEqual(container.readinessProbe, { httpGet: { port: 8080, path: "/", scheme: "HTTP" },
    timeoutSeconds: 1, periodSeconds: 10, successThreshold: 1, failureThreshold: 3 });
  const oldPod = normalizeObject({ ...input, spec: { ...input.spec, terminationGracePeriodSeconds: 1 } }, old.getByPlural("pods")!, "default");
  assert.equal(oldPod.status!.podIPs, undefined);
  const template = normalizeObject({ metadata: { name: "t" }, template: { spec: { containers: [input.spec.containers[0]] } } },
    catalog.getByPlural("podtemplates")!, "default");
  const templateSpec = (template.template as { spec: Record<string, unknown> }).spec;
  assert.equal(templateSpec.restartPolicy, "Always");
  assert.equal(templateSpec.enableServiceLinks, undefined);
  assert.deepEqual((templateSpec.containers as Array<{ resources: unknown }>)[0]!.resources, { limits: { cpu: "500m" } });
});

test("Pod-level defaults aggregate sidecars and validate quantities", () => {
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "p" }, spec: {
    resources: { limits: { cpu: "4", memory: "4Gi" } },
    containers: [{ resources: { requests: { cpu: "500m", memory: "1Gi" } } },
      { resources: { requests: { cpu: "250m", memory: "512Mi" } } }],
    initContainers: [{ restartPolicy: "Always", resources: { requests: { cpu: "250m", memory: "512Mi" } } },
      { resources: { requests: { cpu: "2", memory: "1Gi" } } }],
  } };
  defaultPodLevelResources(pod, true);
  assert.deepEqual(pod.spec!.resources, { limits: { cpu: "4", memory: "4Gi" }, requests: { cpu: "2250m", memory: "2Gi" } });
  const pods = new ResourceRegistry().getByPlural("pods")!;
  const input = { metadata: { name: "p" }, spec: { containers: [{ name: "app", image: "app", resources: { requests: { cpu: "1" } } }],
    resources: { requests: { cpu: "500m" } } } };
  assert.throws(() => normalizeObject(input, pods, "default"), /invalid/);
  assert.throws(() => normalizeObject({ ...input, spec: { ...input.spec, resources: { limits: { storage: "1Gi" } } } }, pods, "default"), /invalid/);
});

test("image volumes default pull policies and validate their references and mounts", () => {
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods")!;
  const input = { metadata: { name: "p" }, spec: {
    containers: [{ name: "app", image: "app", volumeMounts: [{ name: "assets", mountPath: "/assets" }] }],
    volumes: [
      { name: "assets", image: { reference: "registry:5000/assets" } },
      { name: "tagged", image: { reference: "assets:v1" } },
      { name: "invalid", image: { reference: "Invalid" } },
    ],
  } };
  const pod = normalizeObject(input, pods, "default");
  const volumes = pod.spec!.volumes as Array<{ image: { pullPolicy: string } }>;
  assert.deepEqual(volumes.map((volume) => volume.image.pullPolicy), ["Always", "IfNotPresent", "IfNotPresent"]);
  assert.throws(() => normalizeObject({ ...input, spec: { ...input.spec,
    volumes: [{ name: "assets", image: {} }] } }, pods, "default"), /invalid/);
  assert.throws(() => normalizeObject({ ...input, spec: { ...input.spec,
    volumes: [{ name: "assets", image: { reference: "assets", pullPolicy: "Sometimes" } }] } }, pods, "default"), /invalid/);
  const withoutBindOptions = normalizeObject({ ...input, spec: { ...input.spec,
    containers: [{ name: "app", image: "app", volumeMounts: [{ name: "assets", mountPath: "/assets",
      bindMountOptions: ["noexec"] }] }] } }, pods, "default");
  assert.equal(((withoutBindOptions.spec?.containers as Array<{ volumeMounts: Array<Record<string, unknown>> }>)[0]!.volumeMounts[0]!).bindMountOptions, undefined);
});

test("probe protocol gates control defaulting and validation", async () => {
  for (const enabled of [false, true]) {
    const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token", h2cContainerProbe: enabled });
    await server.listen();
    const native = (server as unknown as { server: { address(): { port: number } } }).server;
    const post = (name: string, action: Record<string, unknown>) => fetch(`http://127.0.0.1:${native.address().port}/api/v1/namespaces/default/pods`, {
      method: "POST", headers: { authorization: "Bearer admin-token", "content-type": "application/json" },
      body: JSON.stringify({ metadata: { name }, spec: { containers: [{ name: "app", image: "app", readinessProbe: { httpGet: action } }] } }),
    });
    try {
      const response = await post("probe", { port: 8080 });
      const pod = await response.json() as { spec: { containers: Array<{ readinessProbe: { httpGet: { protocol?: string } } }> } };
      assert.equal(response.status, 201, JSON.stringify(pod));
      assert.equal(pod.spec.containers[0]!.readinessProbe.httpGet.protocol, enabled ? "HTTP1" : undefined);
      const h2 = await post("h2", { port: 8080, scheme: "HTTPS", protocol: "HTTP2" });
      assert.equal(h2.status, enabled ? 422 : 201, await h2.text());
    } finally { await server.close(); }
  }
});

test("fixed pod-level defaulting observes containers added during admission", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  const internal = server as unknown as { runAdmissionWebhooks: (...args: unknown[]) => Promise<KubernetesObject | undefined> };
  const original = internal.runAdmissionWebhooks.bind(server);
  let seenRequests: unknown;
  internal.runAdmissionWebhooks = async (...args) => {
    const result = await original(...args);
    if (args[0] === "mutatingwebhookconfigurations" && args[3] === "CREATE" && result?.kind === "Pod") {
      seenRequests = (result.spec?.resources as { requests?: unknown })?.requests;
      (result.spec!.containers as unknown[]).push({ name: "sidecar", image: "sidecar", resources: { requests: { cpu: "1" } } });
    }
    return result;
  };
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } } }).server;
  try {
    const response = await fetch(`http://127.0.0.1:${native.address().port}/api/v1/namespaces/default/pods`, {
      method: "POST", headers: { authorization: "Bearer admin-token", "content-type": "application/json" },
      body: JSON.stringify({ metadata: { name: "p" }, spec: { resources: { limits: { cpu: "3" } },
        containers: [{ name: "app", image: "app", resources: { requests: { cpu: "1" } } }] } }),
    });
    const pod = await response.json() as { spec: { resources: { requests: { cpu: string } } } };
    assert.equal(response.status, 201, JSON.stringify(pod));
    assert.equal(seenRequests, undefined);
    assert.equal(pod.spec.resources.requests.cpu, "2");
  } finally { await server.close(); }
});
