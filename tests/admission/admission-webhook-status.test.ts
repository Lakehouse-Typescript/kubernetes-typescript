import assert from "node:assert/strict";
import test from "node:test";
import { KubeApiServer } from "../../src/server/kube-api-server.js";

test("webhook rejections preserve status reasons and call failures return internal errors", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } } }).server;
  const base = "http://127.0.0.1:" + native.address().port;
  const client = (server as unknown as { webhookClient: {
    postReview: (target: unknown, review: Record<string, unknown>) => Promise<unknown>;
  } }).webhookClient;
  let fail = false;
  client.postReview = async (_target, review) => {
    if (fail) throw new Error("connection refused");
    const request = review.request as Record<string, unknown>;
    return { apiVersion: review.apiVersion, kind: "AdmissionReview", response: {
      uid: request.uid, allowed: false, status: { code: 422, reason: "Invalid", message: "value rejected" },
    } };
  };
  const post = (path: string, body: unknown) => fetch(base + path, {
    method: "POST", headers: { authorization: "Bearer admin-token", "content-type": "application/json" }, body: JSON.stringify(body),
  });
  try {
    const config = await post("/apis/admissionregistration.k8s.io/v1/validatingwebhookconfigurations", {
      apiVersion: "admissionregistration.k8s.io/v1", kind: "ValidatingWebhookConfiguration", metadata: { name: "example.com" },
      webhooks: [{ name: "validate.example.com", clientConfig: { url: "https://example.test/review" },
        admissionReviewVersions: ["v1"], sideEffects: "None", rules: [
          { apiGroups: [""], apiVersions: ["v1"], operations: ["CREATE"], resources: ["configmaps"] },
        ] }],
    });
    assert.equal(config.status, 201, await config.text());
    const create = () => post("/api/v1/namespaces/default/configmaps", { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "app" } });
    const rejected = await create();
    const status = await rejected.json() as { reason: string; message: string };
    assert.equal(rejected.status, 422);
    assert.equal(status.reason, "Invalid");
    assert.match(status.message, /value rejected/);
    fail = true;
    const failed = await create();
    assert.equal(failed.status, 500);
    assert.match((await failed.json() as { message: string }).message, /connection refused/);
  } finally { await server.close(); }
});

test("webhook namespace selectors use namespace labels for namespaced and Namespace requests", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } } }).server;
  const base = "http://127.0.0.1:" + native.address().port;
  const client = (server as unknown as { webhookClient: {
    postReview: (target: unknown, review: Record<string, unknown>) => Promise<unknown>;
  } }).webhookClient;
  const reviewed: Array<[unknown, unknown]> = [];
  client.postReview = async (_target, review) => {
    const request = review.request as Record<string, unknown>;
    const object = request.object as { metadata: { name: string } };
    reviewed.push([(request.resource as Record<string, unknown>).resource, object.metadata.name]);
    return { apiVersion: review.apiVersion, kind: "AdmissionReview", response: { uid: request.uid, allowed: true } };
  };
  const create = async (path: string, body: unknown) => {
    const response = await fetch(base + path, { method: "POST", headers: {
      authorization: "Bearer admin-token", "content-type": "application/json",
    }, body: JSON.stringify(body) });
    assert.equal(response.status, 201, await response.text());
  };
  const namespace = (name: string, team: string) => ({ apiVersion: "v1", kind: "Namespace", metadata: { name, labels: { team } } });
  try {
    await create("/api/v1/namespaces", namespace("blue", "blue"));
    await create("/api/v1/namespaces", namespace("green", "green"));
    await create("/apis/admissionregistration.k8s.io/v1/validatingwebhookconfigurations", {
      apiVersion: "admissionregistration.k8s.io/v1", kind: "ValidatingWebhookConfiguration", metadata: { name: "selector.example.com" },
      webhooks: [{ name: "selector.example.com", clientConfig: { url: "https://example.test/review" }, admissionReviewVersions: ["v1"],
        sideEffects: "None", namespaceSelector: { matchLabels: { team: "blue" } }, rules: [{ apiGroups: [""],
          apiVersions: ["v1"], operations: ["CREATE"], resources: ["configmaps", "namespaces", "nodes"] }] }],
    });
    const config = { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "app" } };
    await create("/api/v1/namespaces/blue/configmaps", config);
    await create("/api/v1/namespaces/green/configmaps", config);
    await create("/api/v1/namespaces", namespace("another-blue", "blue"));
    await create("/api/v1/namespaces", namespace("another-green", "green"));
    await create("/api/v1/nodes", { apiVersion: "v1", kind: "Node", metadata: { name: "worker" } });
    assert.deepEqual(reviewed, [["configmaps", "app"], ["namespaces", "another-blue"], ["nodes", "worker"]]);
  } finally { await server.close(); }
});

test("mutating webhooks are reinvoked after a later webhook changes the object", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } } }).server;
  const base = "http://127.0.0.1:" + native.address().port;
  const client = (server as unknown as { webhookClient: {
    postReview: (target: { path: string }, review: Record<string, unknown>) => Promise<unknown>;
  } }).webhookClient;
  const calls: string[] = [];
  client.postReview = async (target, review) => {
    const request = review.request as { uid: string; object: { data: { stage: string } } };
    calls.push(target.path);
    const patch = target.path === "/first"
      ? [{ op: "add", path: "/metadata/annotations", value: { stage: request.object.data.stage } }]
      : [{ op: "replace", path: "/data/stage", value: "second" }];
    return { apiVersion: review.apiVersion, kind: "AdmissionReview", response: {
      uid: request.uid, allowed: true, patchType: "JSONPatch", patch: Buffer.from(JSON.stringify(patch)).toString("base64"),
    } };
  };
  const post = (path: string, body: unknown) => fetch(base + path, { method: "POST", headers: {
    authorization: "Bearer admin-token", "content-type": "application/json",
  }, body: JSON.stringify(body) });
  try {
    const config = await post("/apis/admissionregistration.k8s.io/v1/mutatingwebhookconfigurations", {
      apiVersion: "admissionregistration.k8s.io/v1", kind: "MutatingWebhookConfiguration", metadata: { name: "mutate.example.com" },
      webhooks: ["first", "second"].map((name) => ({ name: name + ".example.com", clientConfig: { url: "https://example.test/" + name },
        admissionReviewVersions: ["v1"], sideEffects: "None", reinvocationPolicy: name === "first" ? "IfNeeded" : "Never",
        rules: [{ apiGroups: [""], apiVersions: ["v1"], operations: ["CREATE"], resources: ["configmaps"] }] })),
    });
    assert.equal(config.status, 201, await config.text());
    const response = await post("/api/v1/namespaces/default/configmaps", { apiVersion: "v1", kind: "ConfigMap",
      metadata: { name: "app" }, data: { stage: "first" } });
    const result = await response.json() as { metadata: { annotations: Record<string, string> }; data: { stage: string } };
    assert.equal(response.status, 201, JSON.stringify(result));
    assert.deepEqual(calls, ["/first", "/second", "/first"]);
    assert.equal(result.data.stage, "second");
    assert.equal(result.metadata.annotations.stage, "second");
  } finally { await server.close(); }
});

test("webhook object selectors match both the old and new object on updates", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } } }).server;
  const base = "http://127.0.0.1:" + native.address().port;
  const client = (server as unknown as { webhookClient: {
    postReview: (target: unknown, review: Record<string, unknown>) => Promise<unknown>;
  } }).webhookClient;
  const calls: string[] = [];
  client.postReview = async (_target, review) => {
    const request = review.request as { uid: string; operation: string };
    calls.push(request.operation);
    return { apiVersion: review.apiVersion, kind: "AdmissionReview", response: { uid: request.uid, allowed: true } };
  };
  const send = (path: string, method: string, body: unknown) => fetch(base + path, { method, headers: {
    authorization: "Bearer admin-token", "content-type": method === "PATCH" ? "application/merge-patch+json" : "application/json",
  }, body: JSON.stringify(body) });
  try {
    const config = await send("/apis/admissionregistration.k8s.io/v1/validatingwebhookconfigurations", "POST", {
      apiVersion: "admissionregistration.k8s.io/v1", kind: "ValidatingWebhookConfiguration", metadata: { name: "select.example.com" },
      webhooks: [{ name: "select.example.com", clientConfig: { url: "https://example.test/review" }, admissionReviewVersions: ["v1"],
        sideEffects: "None", objectSelector: { matchLabels: { track: "on" } }, rules: [{ apiGroups: [""], apiVersions: ["v1"],
          operations: ["CREATE", "UPDATE"], resources: ["configmaps"] }] }],
    });
    assert.equal(config.status, 201, await config.text());
    const path = "/api/v1/namespaces/default/configmaps";
    const created = await send(path, "POST", { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "app", labels: { track: "off" } } });
    assert.equal(created.status, 201, await created.text());
    for (const track of ["on", "off", "off"]) {
      const response = await send(path + "/app", "PATCH", { metadata: { labels: { track } }, data: { value: String(calls.length) } });
      assert.equal(response.status, 200, await response.text());
    }
    assert.deepEqual(calls, ["UPDATE", "UPDATE"]);
  } finally { await server.close(); }
});
