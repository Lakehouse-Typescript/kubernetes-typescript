import assert from "node:assert/strict";
import test from "node:test";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

test("Pod hostname overrides follow the feature gate and validation", async () => {
  for (const enabled of [true, false]) {
    const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token", hostnameOverride: enabled });
    await server.listen();
    const native = (server as unknown as { server: { address(): { port: number } } }).server;
    const base = `http://127.0.0.1:${native.address().port}/api/v1/namespaces/default/pods`;
    const create = (name: string, spec: Record<string, unknown>) => fetch(base, {
      method: "POST", headers: { authorization: "Bearer admin-token", "content-type": "application/json" },
      body: JSON.stringify({ apiVersion: "v1", kind: "Pod", metadata: { name },
        spec: { containers: [{ name: "app", image: "app" }], ...spec } }),
    });
    try {
      const accepted = await create("valid", { hostnameOverride: "custom.example" });
      const body = await accepted.json() as { spec: { hostnameOverride?: string } };
      assert.equal(accepted.status, 201, JSON.stringify(body));
      assert.equal(body.spec.hostnameOverride, enabled ? "custom.example" : undefined);
      const invalid = await create("invalid", { hostnameOverride: "bad_name", hostNetwork: true });
      assert.equal(invalid.status, enabled ? 422 : 201, await invalid.text());
    } finally { await server.close(); }
  }
});
