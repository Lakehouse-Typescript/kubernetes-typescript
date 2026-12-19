import assert from "node:assert/strict";
import test from "node:test";
import { KubeApiServer } from "../src/server/kube-api-server.js";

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
