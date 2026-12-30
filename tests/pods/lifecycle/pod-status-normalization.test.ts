import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("Pod status updates preserve the spec and validate restored metadata", async () => {
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods")!;
  const store = new MemoryObjectStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "test",
    shutdownGracePeriodMs: 0 });
  const owner = { apiVersion: "batch/v1", kind: "Job", name: "job", uid: "job-uid" };
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod",
    metadata: { name: "pod", namespace: "default", ownerReferences: [owner] },
    spec: { containers: [{ name: "app", image: "example/app" }] }, status: { phase: "Running" } };
  await store.create(pods, pod);
  const invalid = await store.create(pods, { ...pod, metadata: { name: "invalid", namespace: "default",
    managedFields: [{ manager: 123, operation: "Update", fieldsType: "FieldsV1", fieldsV1: {} }] } } as unknown as KubernetesObject);
  await server.listen();
  const base = `http://127.0.0.1:${server.address!.port}/api/v1/namespaces/default/pods/`;
  const send = (name: string, method: string, body: unknown, contentType: string) => fetch(base + name + "/status", {
    method, headers: { authorization: "Bearer test", "content-type": contentType }, body: JSON.stringify(body),
  });
  try {
    const response = await send("pod", "PATCH", {
      metadata: { ownerReferences: [], labels: { team: "one" } },
      spec: { containers: [{ name: "app", image: "ignored" }] },
      status: { phase: "Running", podIP: "10.0.0.1" },
    }, "application/merge-patch+json");
    assert.equal(response.status, 200, await response.clone().text());
    const result = await response.json() as KubernetesObject;
    assert.deepEqual(result.metadata.ownerReferences, [owner]);
    assert.equal(result.metadata.labels?.team, "one");
    assert.equal((result.spec?.containers as Array<{ image: string }>)[0]?.image, "example/app");
    assert.deepEqual(result.status?.podIPs, [{ ip: "10.0.0.1" }]);

    const rejected = await send("invalid", "PUT", { apiVersion: "v1", kind: "Pod",
      metadata: { name: "invalid", namespace: "default", resourceVersion: invalid.metadata.resourceVersion },
      status: { phase: "Pending" } }, "application/json");
    assert.equal(rejected.status, 422);
    const error = await rejected.json() as { details: { causes: Array<{ field: string }> } };
    assert.equal(error.details.causes[0]?.field, "metadata.managedFields[0].manager");
  } finally {
    await server.close();
    await store.close();
  }
});

test("Pod status changes from a mutating webhook receive full validation", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test", shutdownGracePeriodMs: 0 });
  await server.listen();
  const base = `http://127.0.0.1:${server.address!.port}`;
  const client = (server as unknown as { webhookClient: {
    postReview: (target: unknown, review: Record<string, unknown>) => Promise<unknown>;
  } }).webhookClient;
  let invalid = false;
  client.postReview = async (_target, review) => {
    const request = review.request as { uid: string };
    const patch = invalid ? [{ op: "replace", path: "/status/phase", value: 123 }] : [
      { op: "add", path: "/status/message", value: "admitted" },
      { op: "replace", path: "/spec/containers/0/image", value: "ignored" },
    ];
    return { apiVersion: review.apiVersion, kind: "AdmissionReview", response: {
      uid: request.uid, allowed: true, patchType: "JSONPatch", patch: Buffer.from(JSON.stringify(patch)).toString("base64"),
    } };
  };
  const send = (path: string, method: string, body: unknown) => fetch(base + path, { method, headers: {
    authorization: "Bearer test", "content-type": method === "PATCH" ? "application/merge-patch+json" : "application/json",
  }, body: JSON.stringify(body) });
  try {
    const pods = "/api/v1/namespaces/default/pods";
    const created = await send(pods, "POST", { apiVersion: "v1", kind: "Pod", metadata: { name: "pod" },
      spec: { containers: [{ name: "app", image: "example/app" }] } });
    assert.equal(created.status, 201, await created.text());
    const config = await send("/apis/admissionregistration.k8s.io/v1/mutatingwebhookconfigurations", "POST", {
      apiVersion: "admissionregistration.k8s.io/v1", kind: "MutatingWebhookConfiguration",
      metadata: { name: "status.example.com" }, webhooks: [{ name: "status.example.com",
        clientConfig: { url: "https://example.test/review" }, admissionReviewVersions: ["v1"], sideEffects: "None",
        rules: [{ apiGroups: [""], apiVersions: ["v1"], operations: ["UPDATE"], resources: ["pods/status"] }] }],
    });
    assert.equal(config.status, 201, await config.text());
    const updated = await send(pods + "/pod/status", "PATCH", { status: { phase: "Running" } });
    assert.equal(updated.status, 200, await updated.clone().text());
    const result = await updated.json() as KubernetesObject;
    assert.equal(result.status?.message, "admitted");
    assert.equal((result.spec?.containers as Array<{ image: string }>)[0]?.image, "example/app");
    invalid = true;
    const rejected = await send(pods + "/pod/status", "PATCH", { status: { phase: "Running" } });
    assert.equal(rejected.status, 422);
  } finally {
    await server.close();
  }
});
