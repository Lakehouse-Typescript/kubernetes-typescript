import assert from "node:assert/strict";
import { request as httpRequest, type ServerResponse } from "node:http";
import test from "node:test";
import type { ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

function get(port: number, path: string, token: string): Promise<{ status: number; body: string }> {
  return new Promise((resolve, reject) => {
    const request = httpRequest({ host: "127.0.0.1", port, path, method: "GET",
      headers: { authorization: "Bearer " + token } }, (response) => {
      const chunks: Buffer[] = [];
      response.on("data", (chunk: Buffer | string) => chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)));
      response.once("end", () => resolve({ status: response.statusCode ?? 500, body: Buffer.concat(chunks).toString("utf8") }));
    });
    request.once("error", reject);
    request.end();
  });
}

test("API server delegates Pod metrics requests to the metrics handler", async () => {
  const pods: KubernetesObject[] = [{ apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default" } }];
  const expected = new Map<string, KubernetesObject>([["default/web", {
    apiVersion: "metrics.k8s.io/v1beta1", kind: "PodMetrics", metadata: { name: "web", namespace: "default" },
  }]]);
  let received: KubernetesObject[] | undefined;
  const apiServer = Object.assign(Object.create(KubeApiServer.prototype) as object, {
    resourceMetrics: { async podMetricsFor(selected: KubernetesObject[]) { received = selected; return expected; } },
  }) as unknown as Pick<KubeApiServer, "podMetricsFor">;

  assert.equal(await apiServer.podMetricsFor(pods), expected);
  assert.equal(received, pods);
});

test("metrics API routes delegate requests and return the handler response", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  let calls = 0;
  Object.assign(server, {
    resourceMetrics: {
      async handleMetricsResource(response: ServerResponse, _url: URL, _route: unknown,
        resource: ResourceDefinition, _method: string) {
        calls++;
        response.statusCode = 200;
        response.setHeader("content-type", "application/json");
        response.end(JSON.stringify({ apiVersion: resource.apiVersion, kind: resource.listKind, items: [] }));
      },
    },
  });
  await server.listen();
  const nativeServer = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = nativeServer.address();
  assert.ok(address !== null && typeof address !== "string");
  try {
    const response = await get(address.port, "/apis/metrics.k8s.io/v1beta1/namespaces/default/pods", "admin-token");
    assert.equal(response.status, 200, response.body);
    assert.deepEqual(JSON.parse(response.body), {
      apiVersion: "metrics.k8s.io/v1beta1",
      kind: "PodMetricsList",
      items: [],
    });
    assert.equal(calls, 1);
  } finally {
    await server.close();
  }
});
