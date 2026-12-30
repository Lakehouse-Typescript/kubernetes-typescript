import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { KubeApiServer } from "../../src/server/kube-api-server.js";

test("deprecated built-in APIs warn and record metrics and audit annotations", { timeout: 20_000 }, async (t) => {
  const directory = await mkdtemp(join(tmpdir(), "api-deprecation-"));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const policy = join(directory, "policy.yaml"), log = join(directory, "audit.log");
  await writeFile(policy, "apiVersion: audit.k8s.io/v1\nkind: Policy\nrules:\n- level: Metadata\n  omitStages: [RequestReceived]\n");
  const server = new KubeApiServer({ runtimeConfig: "resource.k8s.io/v1beta1=true", host: "127.0.0.1", port: 0, bearerToken: "admin-token", auditPolicyFile: policy, auditLogPath: log });
  try {
    await server.listen();
    const native = (server as unknown as { server: { address(): { port: number } } }).server;
    const base = `http://127.0.0.1:${native.address().port}`;
    const request = (path: string) => fetch(base + path, { headers: { authorization: "Bearer admin-token" } });
    const old = await request("/apis/resource.k8s.io/v1beta1/namespaces/default/resourceclaims");
    assert.equal(old.status, 200);
    assert.equal(old.headers.get("warning"),
      '299 - "resource.k8s.io/v1beta1 ResourceClaim is deprecated in v1.35+, unavailable in v1.38+"');
    await old.text();
    const warned = await fetch(base + "/apis/resource.k8s.io/v1beta1/namespaces/default/resourceclaims?fieldValidation=Warn", {
      method: "POST",
      headers: { authorization: "Bearer admin-token", "content-type": "application/json" },
      body: JSON.stringify({ apiVersion: "resource.k8s.io/v1beta1", kind: "ResourceClaim",
        metadata: { name: "warned-claim" }, unknownField: "warning" }),
    });
    assert.equal(warned.status, 201, await warned.clone().text());
    assert.match(warned.headers.get("warning") ?? "", /deprecated in v1\.35\+/);
    assert.match(warned.headers.get("warning") ?? "", /unknown field/);
    await warned.text();
    const status = await request("/apis/resource.k8s.io/v1beta1/namespaces/default/resourceclaims/missing/status");
    assert.equal(status.status, 404);
    assert.match(status.headers.get("warning") ?? "", /deprecated in v1\.35/);
    await status.text();
    const stable = await request("/apis/resource.k8s.io/v1/namespaces/default/resourceclaims");
    assert.equal(stable.headers.get("warning"), null);
    await stable.text();
    const metrics = await (await request("/metrics")).text();
    assert.match(metrics, /apiserver_requested_deprecated_apis\{group="resource\.k8s\.io",version="v1beta1",resource="resourceclaims",subresource="",removed_release="1\.38"\} 1/);
    assert.match(metrics, /resource="resourceclaims",subresource="status",removed_release="1\.38"\} 1/);
  } finally {
    await server.close();
  }
  const events = (await readFile(log, "utf8")).trim().split("\n").map((line) => JSON.parse(line) as {
    annotations?: Record<string, string>; requestURI?: string;
  });
  assert.ok(events.some((event) => event.requestURI?.includes("v1beta1") &&
    event.annotations?.["k8s.io/deprecated"] === "true" && event.annotations["k8s.io/removed-release"] === "1.38"));
  assert.ok(events.filter((event) => event.requestURI?.includes("/v1/")).every((event) => !event.annotations?.["k8s.io/deprecated"]));
});
