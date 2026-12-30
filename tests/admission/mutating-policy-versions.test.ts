import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

test("mutating policy versions share storage, validation and admission", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const group = "admissionregistration.k8s.io";
  const resource = registry.getByPlural("mutatingadmissionpolicies", group, "v1alpha1")!;
  const legacy = { ...resource, storageVersion: "v1alpha1" };
  const policy: KubernetesObject = {
    apiVersion: group + "/v1alpha1", kind: "MutatingAdmissionPolicy",
    metadata: { name: "labels.example.com", uid: "policy-uid" },
    spec: {
      reinvocationPolicy: "Never",
      matchConstraints: { resourceRules: [{ apiGroups: [""], apiVersions: ["v1"], operations: ["CREATE"], resources: ["configmaps"] }] },
      mutations: [{ patchType: "JSONPatch", jsonPatch: {
        expression: '[JSONPatch{op:"add",path:"/data/managed",value:"yes"}]',
      } }],
    },
  };
  await store.create(legacy, policy);
  const server = new KubeApiServer({ runtimeConfig: "admissionregistration.k8s.io/v1alpha1=true,admissionregistration.k8s.io/v1beta1=true", host: "127.0.0.1", port: 0, store, bearerToken: "admin-token" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = "http://127.0.0.1:" + port;
  const path = "/apis/" + group + "/";
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  const post = (url: string, body: unknown) => fetch(base + url, { method: "POST", headers, body: JSON.stringify(body) });
  try {
    const read = await fetch(base + path + "v1/mutatingadmissionpolicies/labels.example.com", { headers });
    const current = await read.json() as KubernetesObject;
    assert.equal(read.status, 200);
    assert.equal(current.apiVersion, group + "/v1");
    assert.deepEqual(current.spec, policy.spec);
    assert.equal(await store.get(legacy, undefined, "labels.example.com"), undefined);

    const binding = await post(path + "v1beta1/mutatingadmissionpolicybindings", {
      apiVersion: group + "/v1beta1", kind: "MutatingAdmissionPolicyBinding",
      metadata: { name: "binding.example.com" }, spec: { policyName: "labels.example.com" },
    });
    assert.equal(binding.status, 201, await binding.text());
    const invalid = await post(path + "v1alpha1/mutatingadmissionpolicies", {
      ...policy, metadata: { name: "invalid.example.com" },
      spec: { ...policy.spec, mutations: [{ patchType: "JSONPatch", applyConfiguration: { expression: "Object{}" } }] },
    });
    assert.equal(invalid.status, 422, await invalid.text());
    const created = await post("/api/v1/namespaces/default/configmaps", {
      apiVersion: "v1", kind: "ConfigMap", metadata: { name: "app" }, data: { original: "kept" },
    });
    const configMap = await created.json() as KubernetesObject;
    assert.equal(created.status, 201, JSON.stringify(configMap));
    assert.deepEqual(configMap.data, { original: "kept", managed: "yes" });
    const alpha = await fetch(base + path + "v1alpha1/mutatingadmissionpolicybindings/binding.example.com", { headers });
    assert.equal((await alpha.json() as KubernetesObject).apiVersion, group + "/v1alpha1");
  } finally {
    await server.close();
    await server.store.close?.();
  }
});
