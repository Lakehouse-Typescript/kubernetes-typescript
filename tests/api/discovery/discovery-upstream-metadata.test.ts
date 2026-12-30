import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { storageVersionHash } from "../../../src/api/storage-version-hash.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

interface Entry { name: string; singularName: string; kind: string; group?: string; version?: string; verbs: string[]; shortNames?: string[];
  categories?: string[]; storageVersionHash?: string }
type Get = (path: string, body?: unknown) => Promise<{ status: number; body: Record<string, unknown> }>;

async function withServer(run: (request: Get) => Promise<void>): Promise<void> {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test", store: new MemoryObjectStore() });
  await server.listen();
  try {
    await run(async (path, body) => {
      const response = await fetch(`http://127.0.0.1:${server.address!.port}${path}`, { headers: { authorization: "Bearer test", "content-type": "application/json" },
        ...(body === undefined ? {} : { method: "POST", body: JSON.stringify(body) }) });
      return { status: response.status, body: await response.json() as Record<string, unknown> };
    });
  } finally { await server.close(); }
}

function definition(group: string, plural: string, kind: string, versions = [{ name: "v1", served: true, storage: true }]): unknown {
  return { apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata: { name: plural + "." + group },
    spec: { group, scope: "Namespaced", names: { plural, kind },
      versions: versions.map((version) => ({ ...version, schema: { openAPIV3Schema: { type: "object" } } })) } };
}

test("discovery describes resources with upstream's names and storage hashes", { timeout: 60_000 }, async () => withServer(async (request) => {
  // Values from api/discovery in Kubernetes v1.37.
  const expected: Array<[string, string, string, string[], string[], string]> = [
    ["/api/v1", "pods", "pod", ["po"], ["all"], "xPOwRZ+Yhw8="],
    ["/apis/events.k8s.io/v1", "events", "event", ["ev"], [], "r2yiGXH7wu8="],
    ["/apis/autoscaling/v1", "horizontalpodautoscalers", "horizontalpodautoscaler", ["hpa"], ["all"], "qwQve8ut294="],
    ["/apis/autoscaling/v2", "horizontalpodautoscalers", "horizontalpodautoscaler", ["hpa"], ["all"], "qwQve8ut294="],
    ["/apis/apiextensions.k8s.io/v1", "customresourcedefinitions", "customresourcedefinition", ["crd", "crds"], ["api-extensions"], "jfWCUB31mvA="],
    ["/apis/networking.k8s.io/v1", "ingresses", "ingress", ["ing"], [], "39NQlfNR+bo="],
    ["/apis/networking.k8s.io/v1", "ipaddresses", "ipaddress", ["ip"], [], "3f/plJFChNE="],
    ["/apis/storage.k8s.io/v1", "storageclasses", "storageclass", ["sc"], [], "K+m6uJwbjGY="],
    ["/apis/storage.k8s.io/v1", "volumeattributesclasses", "volumeattributesclass", ["vac"], [], "tIjydgKBC5w="],
    ["/apis/admissionregistration.k8s.io/v1", "validatingwebhookconfigurations", "validatingwebhookconfiguration", [], ["api-extensions"], "B0wHjQmsGNk="],
  ];
  for (const [path, name, singularName, shortNames, categories, hash] of expected) {
    const entry = ((await request(path)).body.resources as Entry[]).find((candidate) => candidate.name === name)!;
    assert.deepEqual([entry.singularName, entry.shortNames, entry.categories], [singularName, shortNames, categories], name);
    assert.equal(entry.storageVersionHash, hash, path);
  }

  const core = (await request("/api/v1")).body.resources as Entry[];
  const type = (name: string) => { const { kind, group, version } = core.find((entry) => entry.name === name)!; return [group, version, kind]; };
  assert.deepEqual(type("pods/exec"), [undefined, undefined, "PodExecOptions"]);
  assert.deepEqual(type("pods/binding"), [undefined, undefined, "Binding"]);
  assert.deepEqual(type("pods/log"), [undefined, undefined, "Pod"]);
  assert.deepEqual(type("pods/eviction"), ["policy", "v1", "Eviction"]);
  assert.deepEqual(type("replicationcontrollers/scale"), ["autoscaling", "v1", "Scale"]);
  // Virtual resources have nothing in storage, and component statuses cannot be watched.
  const statuses = core.find((entry) => entry.name === "componentstatuses")!;
  assert.deepEqual([statuses.verbs, statuses.storageVersionHash], [["get", "list"], undefined]);
  assert.equal(core.find((entry) => entry.name === "bindings")?.storageVersionHash, undefined);
  assert.equal((await request("/api/v1/componentstatuses")).status, 200);
  assert.equal((await request("/api/v1/componentstatuses?watch=true")).status, 405);
  // Clients resolve short names. The API does not serve them.
  assert.equal((await request("/api/v1/namespaces/default/po")).status, 404);
}));

test("built-in groups come before custom resources with the same names", { timeout: 60_000 }, async () => withServer(async (request) => {
  const crds = "/apis/apiextensions.k8s.io/v1/customresourcedefinitions";
  assert.equal((await request(crds, definition("a.example.com", "ingresses", "Ingress"))).status, 201);
  const groups = ((await request("/apis")).body.groups as Array<{ name: string }>).map((group) => group.name);
  assert.deepEqual(groups.slice(0, 4), ["apiregistration.k8s.io", "apps", "events.k8s.io", "authentication.k8s.io"]);
  assert.ok(groups.indexOf("networking.k8s.io") < groups.indexOf("a.example.com"));
  assert.ok(groups.indexOf("storagemigration.k8s.io") < groups.indexOf("a.example.com"));
  assert.ok(groups.indexOf("a.example.com") < groups.indexOf("metrics.k8s.io"));
}));

test("a custom resource's hash follows its storage version", () => {
  const registry = new ResourceRegistry();
  const both = [{ name: "v1", served: true, storage: false }, { name: "v2", served: true, storage: true }];
  const [first, second] = registry.registerCustomResourceDefinition(definition("example.com", "widgets", "Widget", both) as KubernetesObject);
  const [only] = registry.registerCustomResourceDefinition(definition("other.example.com", "widgets", "Widget") as KubernetesObject);
  assert.equal(storageVersionHash(first!), storageVersionHash(second!));
  assert.notEqual(storageVersionHash(first!), storageVersionHash(only!));
});
