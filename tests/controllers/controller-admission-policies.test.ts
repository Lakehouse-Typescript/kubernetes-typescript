import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import { ApiError } from "../../src/api/errors.js";
import { ReplicaController } from "../../src/cluster/replica-controller.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";

const admission = "admissionregistration.k8s.io";

function resourceOf(server: KubeApiServer, plural: string, group = "", version?: string) {
  const resource = server.registry.getByPlural(plural, group, version);
  assert.ok(resource, plural);
  return resource;
}

async function policy(server: KubeApiServer, name: string, rule: object, expression: string): Promise<void> {
  await server.store.create(resourceOf(server, "validatingadmissionpolicies", admission, "v1"), {
    apiVersion: admission + "/v1", kind: "ValidatingAdmissionPolicy", metadata: { name },
    spec: { failurePolicy: "Fail", matchConstraints: { resourceRules: [rule] }, validations: [{ expression, message: name }] },
  } as KubernetesObject);
  await server.store.create(resourceOf(server, "validatingadmissionpolicybindings", admission, "v1"), {
    apiVersion: admission + "/v1", kind: "ValidatingAdmissionPolicyBinding", metadata: { name },
    spec: { policyName: name, validationActions: ["Deny"] },
  } as KubernetesObject);
}

const pod = (name: string, image: string, extra: object = {}): KubernetesObject => ({
  apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default" },
  spec: { containers: [{ name: "app", image }], ...extra },
});

function denied(message: string) {
  return (error: unknown): boolean => error instanceof ApiError && error.message.includes(message);
}

async function withServer(run: (server: KubeApiServer) => Promise<void>): Promise<void> {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0 });
  await server.listen();
  try { await run(server); } finally { await server.close(); }
}

test("a policy about Pods also holds for the Pods of a ReplicaSet", async () => {
  await withServer(async (server) => {
    await policy(server, "trusted-images", { apiGroups: [""], apiVersions: ["v1"], operations: ["CREATE"], resources: ["pods"] },
      "object.spec.containers.all(c, c.image.startsWith('registry.example/'))");
    const pods = resourceOf(server, "pods"), sets = resourceOf(server, "replicasets", "apps");
    const replicaSet = (name: string, image: string): KubernetesObject => ({
      apiVersion: "apps/v1", kind: "ReplicaSet", metadata: { name, namespace: "default" },
      spec: { replicas: 1, selector: { matchLabels: { app: name } },
        template: { metadata: { labels: { app: name } }, spec: { containers: [{ name: "app", image }] } } },
    });
    await server.controllerStore.create(sets, replicaSet("bad", "evil/image"));
    await server.controllerStore.create(sets, replicaSet("good", "registry.example/image"));
    const stop = new AbortController();
    const running = new ReplicaController(server.controllerStore, server.registry).run(stop.signal);
    try {
      const deadline = Date.now() + 10_000;
      let images: unknown[] = [];
      while (images.length === 0 && Date.now() < deadline) {
        await new Promise((resolve) => setTimeout(resolve, 50));
        images = (await server.store.list(pods, "default")).items.map((item) => (item.spec!.containers as { image: string }[])[0]!.image);
      }
      assert.deepEqual(images, ["registry.example/image"]);
    } finally { stop.abort(); await running.catch(() => undefined); }
  });
});

test("policies see defaults, status writes, bindings and deletions of controllers", async () => {
  await withServer(async (server) => {
    const pods = resourceOf(server, "pods");
    const rule = (operation: string, resource: string) => ({ apiGroups: [""], apiVersions: ["v1"], operations: [operation], resources: [resource] });
    await policy(server, "defaulted", rule("CREATE", "pods"), "object.spec.serviceAccountName == 'default'");
    await policy(server, "no-spec-updates", rule("UPDATE", "pods"), "request.userInfo.username != 'system:kube-controller-manager'");
    await policy(server, "no-failed-status", rule("UPDATE", "pods/status"), "object.status.phase != 'Failed'");
    await policy(server, "no-forbidden-node", rule("CREATE", "pods/binding"), "object.target.name != 'forbidden'");
    await policy(server, "protected", rule("DELETE", "pods"), "!('keep' in oldObject.metadata.?labels.orValue({}))");

    const created = await server.controllerStore.create(pods, pod("web", "nginx"));
    const status = await server.controllerStore.update(pods, { ...created, status: { ...created.status, phase: "Running" } });
    await assert.rejects(server.controllerStore.update(pods, { ...status, status: { ...status.status, phase: "Failed" } }), denied("no-failed-status"));
    const labelled = { ...status, metadata: { ...status.metadata, labels: { keep: "yes" } } };
    await assert.rejects(server.controllerStore.update(pods, labelled), denied("no-spec-updates"));
    const kept = await server.schedulerStore.update(pods, labelled);
    const bound = (node: string): KubernetesObject => ({ ...kept, spec: { ...kept.spec, nodeName: node } });
    await assert.rejects(server.schedulerStore.update(pods, bound("forbidden"), undefined, { subresource: "binding" }), denied("no-forbidden-node"));
    const placed = await server.schedulerStore.update(pods, bound("allowed"), undefined, { subresource: "binding" });

    await assert.rejects(server.controllerStore.delete(pods, "default", "web"), denied("protected"));
    await assert.rejects(server.controllerStore.update(pods, {
      ...placed, metadata: { ...placed.metadata, deletionTimestamp: new Date().toISOString() },
    }), denied("protected"));
    await assert.rejects(server.deleteObjectFromGarbageCollector(pods, placed, "Background"), denied("protected"));
    await assert.rejects(server.controllerStore.transact([
      { type: "create", resource: pods, object: pod("other", "nginx") },
      { type: "delete", resource: pods, object: placed, expectedResourceVersion: placed.metadata.resourceVersion! },
    ]), denied("protected"));
    assert.deepEqual((await server.store.list(pods, "default")).items.map((item) => item.metadata.name), ["web"]);
  });
});

test("a mutating webhook changes a controller's Pod, and may write to the same namespace while it decides", async () => {
  await withServer(async (server) => {
    const pods = resourceOf(server, "pods"), maps = resourceOf(server, "configmaps");
    const reviews: Record<string, unknown>[] = [];
    const client = (server as unknown as { webhookClient: {
      postReview: (target: unknown, review: Record<string, unknown>) => Promise<unknown>;
    } }).webhookClient;
    client.postReview = async (_target, review) => {
      const request = review.request as Record<string, unknown>;
      reviews.push(request);
      await server.store.create(maps, { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "seen-" + reviews.length, namespace: "default" } });
      const patch = [{ op: "add", path: "/spec/containers/-", value: { name: "sidecar", image: "proxy" } }];
      return { apiVersion: "admission.k8s.io/v1", kind: "AdmissionReview", response: {
        uid: request.uid, allowed: true, patchType: "JSONPatch", patch: Buffer.from(JSON.stringify(patch)).toString("base64"),
      } };
    };
    await server.store.create(resourceOf(server, "mutatingwebhookconfigurations", admission, "v1"), {
      apiVersion: admission + "/v1", kind: "MutatingWebhookConfiguration", metadata: { name: "sidecar" },
      webhooks: [{ name: "sidecar.example.com", admissionReviewVersions: ["v1"], sideEffects: "None", failurePolicy: "Fail", timeoutSeconds: 5,
        clientConfig: { url: "https://example.test/review" },
        rules: [{ apiGroups: [""], apiVersions: ["v1"], operations: ["CREATE"], resources: ["pods"] }] }],
    } as KubernetesObject);
    const created = await server.controllerStore.create(pods, pod("web", "nginx"));
    const containers = created.spec!.containers as Record<string, unknown>[];
    assert.deepEqual(containers.map((container) => container.name), ["app", "sidecar"]);
    assert.equal(containers[1]!.terminationMessagePath, "/dev/termination-log");
    assert.equal(reviews.length, 1);
    assert.deepEqual([reviews[0]!.operation, reviews[0]!.name, reviews[0]!.namespace], ["CREATE", "web", "default"]);
    assert.equal((reviews[0]!.userInfo as { username: string }).username, "system:kube-controller-manager");
  });
});
