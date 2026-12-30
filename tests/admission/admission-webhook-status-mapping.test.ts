import assert from "node:assert/strict";
import test from "node:test";
import { KubeApiServer } from "../../src/server/kube-api-server.js";

test("webhook denial status codes map to Kubernetes API errors", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } } }).server;
  const base = "http://127.0.0.1:" + native.address().port;
  const client = (server as unknown as { webhookClient: {
    postReview: (target: unknown, review: Record<string, unknown>) => Promise<unknown>;
  } }).webhookClient;
  let webhookResponse: Record<string, unknown> = {};
  client.postReview = async (_target, review) => {
    const request = review.request as Record<string, unknown>;
    return { apiVersion: review.apiVersion, kind: "AdmissionReview", response: {
      uid: request.uid, ...webhookResponse,
    } };
  };
  const post = (path: string, body: unknown) => fetch(base + path, {
    method: "POST", headers: { authorization: "Bearer admin-token", "content-type": "application/json" },
    body: JSON.stringify(body),
  });

  try {
    const config = await post("/apis/admissionregistration.k8s.io/v1/validatingwebhookconfigurations", {
      apiVersion: "admissionregistration.k8s.io/v1", kind: "ValidatingWebhookConfiguration", metadata: { name: "mapping.example.com" },
      webhooks: [{ name: "mapping.example.com", clientConfig: { url: "https://example.test/review" },
        admissionReviewVersions: ["v1"], sideEffects: "None", rules: [
          { apiGroups: [""], apiVersions: ["v1"], operations: ["CREATE"], resources: ["configmaps"] },
        ] }],
    });
    assert.equal(config.status, 201, await config.text());

    const cases: Array<[unknown, number, string]> = [
      [{ code: 400 }, 400, "BadRequest"],
      [{ code: 401 }, 401, "Unauthorized"],
      [{ code: 404 }, 404, "NotFound"],
      [{ code: 409 }, 409, "Conflict"],
      [{ code: 422 }, 422, "Invalid"],
      [{ code: 429 }, 429, "TooManyRequests"],
      [{ code: 500 }, 500, "InternalError"],
      [{ code: 599 }, 599, "InternalError"],
      [{ code: 418 }, 418, "Forbidden"],
      [{ code: 404, reason: "ResourceMissing" }, 404, "ResourceMissing"],
      [{ code: 399 }, 400, "BadRequest"],
      [{ code: 600 }, 400, "BadRequest"],
      [{ code: 400.5 }, 400, "BadRequest"],
      [{ code: "404" }, 400, "BadRequest"],
      [null, 400, "BadRequest"],
    ];

    for (const [index, [status, expectedCode, expectedReason]] of cases.entries()) {
      webhookResponse = { allowed: false, status };
      const response = await post("/api/v1/namespaces/default/configmaps", {
        apiVersion: "v1", kind: "ConfigMap", metadata: { name: "object-" + index },
      });
      const result = await response.json() as { code: number; reason: string };
      assert.equal(response.status, expectedCode, JSON.stringify(status));
      assert.equal(result.code, expectedCode, JSON.stringify(status));
      assert.equal(result.reason, expectedReason, JSON.stringify(status));
    }

    webhookResponse = { allowed: true, warnings: ["w".repeat(200)] };
    const warned = await post("/api/v1/namespaces/default/configmaps", {
      apiVersion: "v1", kind: "ConfigMap", metadata: { name: "with-warning" },
    });
    assert.equal(warned.status, 201, await warned.text());
    assert.match(warned.headers.get("warning") ?? "", new RegExp("w".repeat(120)));

    webhookResponse = { allowed: true, warnings: [42] };
    const invalidWarnings = await post("/api/v1/namespaces/default/configmaps", {
      apiVersion: "v1", kind: "ConfigMap", metadata: { name: "with-invalid-warning" },
    });
    assert.equal(invalidWarnings.status, 500);
    assert.match((await invalidWarnings.json() as { message: string }).message, /invalid warnings/);

    webhookResponse = { allowed: true, patchType: "JSONPatch", patch: Buffer.from("[]").toString("base64") };
    const invalidMutation = await post("/api/v1/namespaces/default/configmaps", {
      apiVersion: "v1", kind: "ConfigMap", metadata: { name: "with-invalid-mutation" },
    });
    assert.equal(invalidMutation.status, 500);
    assert.match((await invalidMutation.json() as { message: string }).message, /validating webhook returned a mutation patch/);
  } finally {
    await server.close();
  }
});
