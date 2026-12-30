import assert from "node:assert/strict";
import test from "node:test";
import { records } from "../../../src/api/json.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

test("large API lists stream JSON while ControllerRevision lists retain their response path", { timeout: 30_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test" });
  await server.listen();
  const address = server.address;
  assert.ok(address);
  const configMaps = server.registry.getByPlural("configmaps")!;
  const revisions = server.registry.getByPlural("controllerrevisions", "apps", "v1")!;
  const headers = { authorization: "Bearer test", accept: "application/json" };

  try {
    for (let index = 0; index < 128; index += 1) {
      const suffix = String(index).padStart(3, "0");
      await server.controllerStore.create(configMaps, {
        apiVersion: configMaps.apiVersion,
        kind: configMaps.kind,
        metadata: { name: `stream-${suffix}`, namespace: "default" },
        data: { value: suffix },
      });
      await server.controllerStore.create(revisions, {
        apiVersion: revisions.apiVersion,
        kind: revisions.kind,
        metadata: { name: `revision-${suffix}`, namespace: "default" },
        data: { value: suffix },
        revision: index,
      });
    }

    const base = `http://127.0.0.1:${address.port}`;
    const configMapResponse = await fetch(`${base}/api/v1/namespaces/default/configmaps`, { headers });
    assert.equal(configMapResponse.status, 200);
    assert.equal(records((await configMapResponse.json()).items).length, 128);
    const revisionResponse = await fetch(`${base}/apis/apps/v1/namespaces/default/controllerrevisions`, { headers });
    assert.equal(revisionResponse.status, 200);
    assert.equal(records((await revisionResponse.json()).items).length, 128);
  } finally {
    await server.close();
  }
});
