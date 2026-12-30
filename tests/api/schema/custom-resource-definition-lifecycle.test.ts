import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { definitionApprovalCauses, definitionNameCauses, definitionStatus } from "../../../src/server/custom-resource-definition-status.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

const crds = "/apis/apiextensions.k8s.io/v1/customresourcedefinitions";
const widgets = "/apis/example.com/v1/namespaces/default/widgets";
const cleanupFinalizer = "customresourcecleanup.apiextensions.k8s.io";

function definition(plural: string, names: Record<string, unknown>, group = "example.com"): KubernetesObject {
  return {
    apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata: { name: plural + "." + group },
    spec: { group, scope: "Namespaced", names: { plural, ...names }, versions: [{ name: "v1", served: true, storage: true,
      schema: { openAPIV3Schema: { type: "object", "x-kubernetes-preserve-unknown-fields": true } } }] },
  };
}

function widget(name: string, finalizers?: string[]): KubernetesObject {
  return { apiVersion: "example.com/v1", kind: "Widget", metadata: { name, ...(finalizers === undefined ? {} : { finalizers }) } };
}

type Reply = { status: number; body: KubernetesObject & { message?: string } };
type Send = (method: string, path: string, body?: unknown) => Promise<Reply>;

async function withServer(store: MemoryObjectStore, run: (send: Send, server: KubeApiServer) => Promise<void>): Promise<void> {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test", store });
  await server.listen();
  const address = (server as unknown as { address: { port: number } }).address;
  try {
    await run(async (method, path, body) => {
      const response = await fetch(`http://127.0.0.1:${address.port}${path}`, { method, headers: { authorization: "Bearer test",
        "content-type": method === "PATCH" ? "application/merge-patch+json" : "application/json" },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
      return { status: response.status, body: await response.json() as Reply["body"] };
    }, server);
  } finally { await server.close(); }
}

async function eventually(check: () => Promise<boolean>): Promise<void> {
  const deadline = Date.now() + 10_000;
  while (!await check()) {
    assert.ok(Date.now() < deadline, "timed out");
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

function condition(object: KubernetesObject, type: string): unknown[] {
  const conditions = (object.status?.conditions ?? []) as Array<Record<string, unknown>>;
  const found = conditions.find((entry) => entry.type === type);
  return [found?.status, found?.reason];
}

test("deleting a definition waits for the finalizers of its custom resources", { timeout: 60_000 }, async () => {
  await withServer(new MemoryObjectStore(), async (send) => {
    const crd = crds + "/widgets.example.com";
    assert.equal((await send("POST", crds, definition("widgets", { kind: "Widget" }))).status, 201);
    assert.equal((await send("POST", widgets, widget("plain"))).status, 201);
    assert.equal((await send("POST", widgets, widget("held", ["example.com/backup"]))).status, 201);

    const preview = await send("DELETE", crd + "?dryRun=All");
    assert.equal(preview.status, 200);
    assert.deepEqual((await send("GET", crd)).body.metadata.finalizers, undefined);
    assert.equal((await send("GET", widgets + "/plain")).status, 200);

    const deleted = await send("DELETE", crd);
    assert.equal(deleted.status, 200);
    assert.equal(deleted.body.kind, "CustomResourceDefinition");
    assert.deepEqual(deleted.body.metadata.finalizers, [cleanupFinalizer]);
    assert.equal(deleted.body.metadata.deletionGracePeriodSeconds, undefined);

    const terminating = (await send("GET", crd)).body;
    assert.deepEqual(condition(terminating, "Terminating"), ["True", "InstanceDeletionInProgress"]);
    assert.equal((await send("GET", widgets + "/plain")).status, 404);
    const held = await send("GET", widgets + "/held");
    assert.equal(held.status, 200);
    assert.match(held.body.metadata.deletionTimestamp ?? "", /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$/);
    const refused = await send("POST", widgets, widget("late"));
    assert.equal(refused.status, 403);
    assert.equal(refused.body.message,
      'widgets.example.com "late" is forbidden: create not allowed while custom resource definition is terminating');

    assert.equal((await send("PATCH", widgets + "/held", { metadata: { finalizers: null } })).status, 200);
    await eventually(async () => (await send("GET", crd)).status === 404);
    assert.equal((await send("GET", widgets)).status, 404);
    // The name can be used again, and nothing of the old resources is left.
    assert.equal((await send("POST", crds, definition("widgets", { kind: "Widget" }))).status, 201);
    assert.deepEqual(((await send("GET", widgets)).body as unknown as { items: unknown[] }).items, []);
    assert.equal((await send("POST", widgets, widget("late"))).status, 201);
  });
});

test("removing the last custom resource is noticed while the definition is being checked", { timeout: 60_000 }, async () => {
  let paused: Promise<void> | undefined, counted = (): void => undefined, resume = (): void => undefined;
  class OverlappingStore extends MemoryObjectStore {
    override async listPage(...parameters: Parameters<MemoryObjectStore["listPage"]>): ReturnType<MemoryObjectStore["listPage"]> {
      const result = await super.listPage(...parameters);
      if (parameters[0].kind === "Widget" && paused !== undefined) {
        counted();
        await paused;
      }
      return result;
    }

    override async transact(...parameters: Parameters<MemoryObjectStore["transact"]>): ReturnType<MemoryObjectStore["transact"]> {
      const result = await super.transact(...parameters);
      if (parameters[0].some((operation) => operation.type === "delete" && operation.resource.kind === "Widget")) {
        // The check goes on after the server has handled this removal, and before any timer runs.
        void (async () => {
          for (let step = 0; step < 100; step += 1) await undefined;
          paused = undefined;
          resume();
        })();
      }
      return result;
    }
  }
  await withServer(new OverlappingStore(), async (send) => {
    const crd = crds + "/widgets.example.com";
    assert.equal((await send("POST", crds, definition("widgets", { kind: "Widget" }))).status, 201);
    assert.equal((await send("POST", widgets, widget("held", ["example.com/backup"]))).status, 201);
    assert.equal((await send("DELETE", crd)).status, 200);
    const seen = new Promise<void>((resolve) => { counted = resolve; });
    paused = new Promise<void>((resolve) => { resume = resolve; });
    // The change makes the server count the custom resources, which still include the held one.
    const labelled = send("PATCH", crd, { metadata: { labels: { changed: "yes" } } });
    await seen;
    const started = performance.now();
    assert.equal((await send("PATCH", widgets + "/held", { metadata: { finalizers: null } })).status, 200);
    assert.equal((await labelled).status, 200);
    await eventually(async () => (await send("GET", crd)).status === 404);
    assert.ok(performance.now() - started < 4_500, "the definition waited for the periodic check");
  });
});

test("a definition with its own finalizer stays after its custom resources are gone", { timeout: 60_000 }, async () => {
  await withServer(new MemoryObjectStore(), async (send) => {
    const crd = crds + "/widgets.example.com";
    const value = definition("widgets", { kind: "Widget" });
    value.metadata.finalizers = ["example.com/keep"];
    assert.equal((await send("POST", crds, value)).status, 201);
    assert.equal((await send("POST", widgets, widget("plain"))).status, 201);
    assert.equal((await send("DELETE", crd)).status, 200);
    const current = (await send("GET", crd)).body;
    assert.deepEqual(current.metadata.finalizers, ["example.com/keep"]);
    assert.deepEqual(condition(current, "Terminating"), ["False", "InstanceDeletionCompleted"]);
    assert.equal((await send("PATCH", crd, { metadata: { finalizers: null } })).status, 200);
    assert.equal((await send("GET", crd)).status, 404);
  });
});

test("an interrupted definition deletion continues after a restart", { timeout: 60_000 }, async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry();
  const resource = registry.getByPlural("customresourcedefinitions", "apiextensions.k8s.io", "v1")!;
  const value = definition("widgets", { kind: "Widget" });
  const [customResource] = registry.registerCustomResourceDefinition(value);
  await store.create(customResource!, { ...widget("left"), metadata: { name: "left", namespace: "default" } });
  await store.create(resource, { ...value, metadata: { ...value.metadata, deletionTimestamp: "2026-01-01T00:00:00Z", finalizers: [cleanupFinalizer] },
    status: { acceptedNames: { plural: "widgets", singular: "widget", kind: "Widget", listKind: "WidgetList" }, storedVersions: ["v1"],
      conditions: [{ type: "Established", status: "True" }, { type: "NamesAccepted", status: "True" }] } });
  await withServer(store, async (send) => {
    await eventually(async () => (await send("GET", crds + "/widgets.example.com")).status === 404);
    assert.equal((await store.list(customResource!)).items.length, 0);
  });
});

test("definitions of one group cannot share names", { timeout: 60_000 }, async () => {
  await withServer(new MemoryObjectStore(), async (send) => {
    const first = await send("POST", crds, definition("widgets", { kind: "Widget", shortNames: ["wg"] }));
    const names = { plural: "widgets", singular: "widget", kind: "Widget", listKind: "WidgetList", shortNames: ["wg"] };
    assert.deepEqual(first.body.spec?.names, names);
    assert.deepEqual(first.body.spec?.conversion, { strategy: "None" });
    assert.deepEqual(first.body.status?.acceptedNames, names);

    const gizmos = "/apis/example.com/v1/namespaces/default/gizmos";
    const second = await send("POST", crds, definition("gizmos", { singular: "gizmo", kind: "Widget", listKind: "GizmoList", shortNames: ["gz"] }));
    assert.equal(second.status, 201);
    assert.deepEqual(condition(second.body, "NamesAccepted"), ["False", "KindConflict"]);
    assert.deepEqual(condition(second.body, "Established"), ["False", "NotAccepted"]);
    assert.equal((await send("GET", gizmos)).status, 404);
    // The same names are free in another group.
    const other = await send("POST", crds, definition("widgets", { kind: "Widget" }, "other.example.com"));
    assert.deepEqual(condition(other.body, "Established"), ["True", "InitialNamesAccepted"]);

    // An established definition stays available under its accepted names when it asks for a name that is taken.
    const changed = await send("PATCH", crds + "/widgets.example.com", { spec: { names: { shortNames: ["gz"] } } });
    assert.deepEqual(condition(changed.body, "NamesAccepted"), ["False", "ShortNamesConflict"]);
    assert.deepEqual(condition(changed.body, "Established"), ["True", "InitialNamesAccepted"]);
    assert.deepEqual(changed.body.status?.acceptedNames, names);
    const discovery = (await send("GET", "/apis/example.com/v1")).body as unknown as { resources: Array<{ name: string; shortNames?: string[] }> };
    assert.deepEqual(discovery.resources.map((entry) => [entry.name, entry.shortNames]), [["widgets", ["wg"]]]);
    assert.equal((await send("PATCH", crds + "/widgets.example.com", { spec: { names: { shortNames: ["wg"] } } })).status, 200);

    assert.equal((await send("DELETE", crds + "/widgets.example.com")).status, 200);
    await eventually(async () => (await send("GET", gizmos)).status === 200);
    const accepted = (await send("GET", crds + "/gizmos.example.com")).body;
    assert.deepEqual(condition(accepted, "NamesAccepted"), ["True", "NoConflicts"]);
    assert.deepEqual(condition(accepted, "Established"), ["True", "InitialNamesAccepted"]);
  });
});

test("definitions are checked when a client writes them", { timeout: 60_000 }, async () => {
  await withServer(new MemoryObjectStore(), async (send) => {
    const invalid = definition("widgets", { kind: "Widget", listKind: "Widget" });
    (invalid.spec!.versions as Array<Record<string, unknown>>)[0]!.schema = { openAPIV3Schema: { type: "object", properties: { spec: { type: "array" } } } };
    const rejected = await send("POST", crds, invalid);
    assert.equal(rejected.status, 422);
    assert.match(rejected.body.message ?? "", /spec\.names\.listKind: kind and listKind may not be the same/);
    assert.match(rejected.body.message ?? "", /properties\.spec\.items: must be specified/);

    const protectedGroup = definition("widgets", { kind: "Widget" }, "example.k8s.io");
    assert.match((await send("POST", crds, protectedGroup)).body.message ?? "", /protected groups must have approval annotation/);
    protectedGroup.metadata.annotations = { "api-approved.kubernetes.io": "unapproved, only for tests" };
    const created = await send("POST", crds, protectedGroup);
    assert.equal(created.status, 201);
    assert.deepEqual(condition(created.body, "KubernetesAPIApprovalPolicyConformant"), ["False", "UnapprovedAnnotation"]);

    const strict = definition("sets", { kind: "Set" });
    (strict.spec!.versions as Array<Record<string, unknown>>)[0]!.schema = { openAPIV3Schema: { type: "object", properties: {
      tags: { type: "array", items: { type: "string" }, "x-kubernetes-list-type": "set" } } } };
    assert.equal((await send("POST", crds, strict)).status, 201);
    const sets = "/apis/example.com/v1/namespaces/default/sets";
    const value = { apiVersion: "example.com/v1", kind: "Set", metadata: { name: "one" }, tags: ["a", "a"] };
    assert.match((await send("POST", sets, value)).body.message ?? "", /tags\[1\]: Duplicate value: "a"/);
    assert.equal((await send("POST", sets, { ...value, tags: ["a"] })).status, 201);
    assert.equal((await send("PATCH", sets + "/one", { tags: ["b", "b"] })).status, 422);
  });
});

test("definition names and approvals follow the upstream rules", () => {
  const fields = (value: KubernetesObject, previous?: KubernetesObject) => definitionNameCauses(value, previous).map((cause) => cause.field);
  const bad = definition("1widgets", { singular: "Widget", kind: "Wid get", listKind: "9List", shortNames: ["ok", "-x"], categories: ["All"] }, "local");
  const reported = ["spec.names.plural", "spec.names.singular", "spec.names.kind", "spec.names.listKind", "spec.names.shortNames[1]",
    "spec.names.categories[0]", "spec.group"];
  assert.deepEqual(fields(bad), reported);
  assert.deepEqual(fields(bad, bad), []);
  assert.deepEqual(fields(definition("widgets", { kind: "Widget" })), []);

  const approved = (annotation?: string): KubernetesObject => {
    const value = definition("widgets", { kind: "Widget" }, "x.kubernetes.io");
    if (annotation !== undefined) value.metadata.annotations = { "api-approved.kubernetes.io": annotation };
    return value;
  };
  assert.equal(definitionApprovalCauses(approved())[0]?.reason, "FieldValueRequired");
  assert.equal(definitionApprovalCauses(approved("yes"))[0]?.reason, "FieldValueInvalid");
  assert.deepEqual(definitionApprovalCauses(approved("https://github.com/kubernetes/kubernetes/pull/1")), []);
  assert.deepEqual(definitionApprovalCauses(approved(), approved()), []);
  assert.equal(definitionApprovalCauses(approved("yes"), approved()).length, 1);
  assert.deepEqual(definitionApprovalCauses(definition("widgets", { kind: "Widget" }, "notk8s.io")), []);

  const used = { ...definition("others", { kind: "Other" }), status: { acceptedNames: { plural: "a", singular: "b", kind: "Other", listKind: "OtherList" } } };
  const status = definitionStatus(definition("widgets", { kind: "Widget", shortNames: ["a", "b"] }), [used]) as KubernetesObject["status"];
  assert.equal((status?.conditions as Array<{ message: string }>)[0]?.message, '["a" is already in use, "b" is already in use]');
  assert.deepEqual(status?.acceptedNames, { plural: "widgets", singular: "widget", kind: "Widget", listKind: "WidgetList" });
});

test("definitions can have no served version", { timeout: 60_000 }, async () => {
  const store = new MemoryObjectStore();
  await withServer(store, async (send) => {
    const unserved = definition("widgets", { kind: "Widget" });
    (unserved.spec!.versions as Array<Record<string, unknown>>)[0]!.served = false;
    assert.equal((await send("POST", crds, unserved)).status, 201);
    assert.equal((await send("GET", widgets)).status, 404);
    assert.equal((await send("GET", "/apis/example.com/v1")).status, 404);
    const versions = unserved.spec!.versions as Array<Record<string, unknown>>;
    assert.equal((await send("PATCH", crds + "/widgets.example.com", { spec: { versions: [{ ...versions[0], served: true }] } })).status, 200);
    assert.equal((await send("POST", widgets, widget("one"))).status, 201);
    assert.equal((await send("PATCH", crds + "/widgets.example.com", { spec: { versions } })).status, 200);
    assert.equal((await send("GET", widgets + "/one")).status, 404);
    // Its objects still have to go before the definition does.
    assert.equal((await send("DELETE", crds + "/widgets.example.com")).status, 200);
    await eventually(async () => (await send("GET", crds + "/widgets.example.com")).status === 404);
  });
});

test("custom resources must have the string formats of their schema", { timeout: 60_000 }, async () => {
  await withServer(new MemoryObjectStore(), async (send) => {
    const typed = definition("widgets", { kind: "Widget" });
    const properties = Object.fromEntries(["email", "uuid", "cidr", "duration", "date-time", "unknown"].map((format) =>
      [format.replace("-", ""), { type: "string", format }]));
    Object.assign((typed.spec!.versions as Array<Record<string, unknown>>)[0]!, { schema: { openAPIV3Schema: { type: "object",
      properties: { spec: { type: "object", properties } } } } });
    assert.equal((await send("POST", crds, typed)).status, 201);
    const valid = { email: "a@example.com", uuid: "123e4567-e89b-12d3-a456-426614174000", cidr: "10.0.0.0/8", duration: "1h30m",
      datetime: "2024-01-02T03:04:05Z", unknown: "anything" };
    assert.equal((await send("POST", widgets, { ...widget("valid"), spec: valid })).status, 201);
    const rejected = await send("POST", widgets, { ...widget("invalid"), spec: { email: "a", uuid: "b", cidr: "10.0.0.0/33", duration: "soon",
      datetime: "2024-01-02 03:04:05", unknown: "" } });
    assert.equal(rejected.status, 422);
    const fields = (rejected.body as unknown as { details: { causes: Array<{ field: string }> } }).details.causes.map(({ field }) => field);
    assert.deepEqual(fields.sort(), ["spec.cidr", "spec.datetime", "spec.duration", "spec.email", "spec.uuid"]);
  });
});
