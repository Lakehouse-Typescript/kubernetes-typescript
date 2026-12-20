import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../src/api/types.js";
import { KubeApiServer } from "../src/server/kube-api-server.js";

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
