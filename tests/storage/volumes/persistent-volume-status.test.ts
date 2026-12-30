import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

test("PersistentVolume phase transitions maintain their transition time", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test-token" });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } } }).server;
  const base = "http://127.0.0.1:" + native.address().port + "/api/v1/persistentvolumes";
  const request = async (path: string, method: string, body: unknown): Promise<KubernetesObject> => {
    const response = await fetch(base + path, { method, headers: {
      authorization: "Bearer test-token",
      "content-type": method === "PATCH" ? "application/merge-patch+json" : "application/json",
    }, body: JSON.stringify(body) });
    const result = await response.json() as KubernetesObject;
    assert.ok(response.ok, JSON.stringify(result));
    return result;
  };
  try {
    const created = await request("", "POST", { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "disk" },
      spec: { capacity: { storage: "1Gi" }, accessModes: ["ReadWriteOnce"], hostPath: { path: "/tmp/disk" } },
      status: { phase: "Bound", lastPhaseTransitionTime: "2000-01-01T00:00:00Z" } });
    assert.equal(created.status?.phase, "Pending");
    const initial = created.status?.lastPhaseTransitionTime;
    assert.equal(typeof initial, "string");
    await new Promise((resolve) => setTimeout(resolve, Math.max(0, Date.parse(String(initial)) + 1_010 - Date.now())));
    const bound = await request("/disk/status", "PATCH", { status: { phase: "Bound" } });
    assert.equal(bound.status?.phase, "Bound");
    assert.notEqual(bound.status?.lastPhaseTransitionTime, initial);
    const same = await request("/disk/status", "PATCH", { status: { lastPhaseTransitionTime: null, message: "ready" } });
    assert.equal(same.status?.lastPhaseTransitionTime, bound.status?.lastPhaseTransitionTime);
    const explicit = await request("/disk/status", "PATCH", { status: { phase: "Released", lastPhaseTransitionTime: "2000-01-01T00:00:00Z" } });
    assert.equal(explicit.status?.lastPhaseTransitionTime, "2000-01-01T00:00:00Z");
  } finally {
    await server.close();
  }
});
