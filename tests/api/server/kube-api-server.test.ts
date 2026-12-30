import assert from "node:assert/strict";
import { request as httpRequest } from "node:http";
import type { IncomingMessage, ServerResponse } from "node:http";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { record } from "../../../src/api/json.js";
import { ApiError } from "../../../src/api/errors.js";
import { foregroundDeletionFinalizer, orphanDependentsFinalizer } from "../../../src/api/finalizers.js";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { ApiPriorityAndFairnessError } from "../../../src/server/api-priority-and-fairness.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import type { StoreTransactionOperation, StoreWatchEvent, WatchOptions, WatchSubscription } from "../../../src/storage/object-store.js";

class FailingConfigMapWatchStore extends MemoryObjectStore {
  constructor(private readonly failure: Error = new Error("synthetic watch stream failure")) { super(); }

  override async watch(options: WatchOptions): Promise<WatchSubscription> {
    const subscription = await super.watch(options);
    if (options.resource.plural !== "configmaps") return subscription;
    const failure = this.failure;
    return {
      initial: subscription.initial,
      resourceVersion: subscription.resourceVersion,
      events: {
        [Symbol.asyncIterator](): AsyncIterator<StoreWatchEvent> {
          return { next: async () => { throw failure; } };
        },
      },
      close: () => subscription.close(),
    };
  }
}

class BookmarkingConfigMapWatchStore extends MemoryObjectStore {
  override async watch(options: WatchOptions): Promise<WatchSubscription> {
    const subscription = await super.watch(options);
    if (options.resource.plural !== "configmaps") return subscription;
    const events = (async function* () {
      yield { type: "BOOKMARK", revision: subscription.resourceVersion } as const;
      yield* subscription.events;
    })();
    return { ...subscription, events, close: () => subscription.close() };
  }
}

class AlreadyExistsBootstrapStore extends MemoryObjectStore {
  readonly racedResources = new Set<string>();

  override async transact(operations: StoreTransactionOperation[]): Promise<KubernetesObject[]> {
    const results = await super.transact(operations);
    for (const operation of operations) {
      if (operation.type !== "create") continue;
      const { resource, object } = operation;
      const name = object.metadata.name ?? "";
      const key = resource.plural + "/" + name;
      const bootstrappedName = resource.plural === "namespaces" && ["default", "kube-node-lease", "kube-public", "kube-system"].includes(name) ||
        resource.plural === "priorityclasses" && ["system-cluster-critical", "system-node-critical"].includes(name) ||
        resource.plural === "services" && ["kubernetes", "kube-dns"].includes(name) ||
        resource.plural === "configmaps" && name === "extension-apiserver-authentication";
      if (bootstrappedName && !this.racedResources.has(key)) {
        this.racedResources.add(key);
        throw new ApiError("AlreadyExists", "a concurrent startup writer created " + name);
      }
    }
    return results;
  }
}

function request(port: number, path: string, method = "GET", token?: string): Promise<number> {
  return new Promise((resolve, reject) => {
    const outgoing = httpRequest({
      host: "127.0.0.1", port, path, method,
      ...(token === undefined ? {} : { headers: { authorization: "Bearer " + token } }),
    }, (response) => {
      response.resume();
      response.once("end", () => resolve(response.statusCode ?? 500));
    });
    outgoing.once("error", reject);
    outgoing.end();
  });
}

function post(port: number, path: string, token: string, body: unknown): Promise<number> {
  const payload = JSON.stringify(body);
  return new Promise((resolve, reject) => {
    const outgoing = httpRequest({
      host: "127.0.0.1",
      port,
      path,
      method: "POST",
      headers: {
        authorization: "Bearer " + token,
        "content-type": "application/json",
        "content-length": Buffer.byteLength(payload),
      },
    }, (response) => {
      response.resume();
      response.once("end", () => resolve(response.statusCode ?? 500));
    });
    outgoing.once("error", reject);
    outgoing.end(payload);
  });
}

function getJson(port: number, path: string, token: string): Promise<{ status: number; body: string }> {
  return new Promise((resolve, reject) => {
    const outgoing = httpRequest({
      host: "127.0.0.1",
      port,
      path,
      method: "GET",
      headers: { authorization: "Bearer " + token },
    }, (response) => {
      const chunks: Buffer[] = [];
      response.on("data", (chunk: Buffer | string) => chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)));
      response.once("end", () => resolve({ status: response.statusCode ?? 500, body: Buffer.concat(chunks).toString("utf8") }));
    });
    outgoing.once("error", reject);
    outgoing.end();
  });
}

function sendBody(
  port: number, method: string, path: string, token: string, contentType: string, body: unknown,
): Promise<{ status: number; body: string }> {
  const payload = JSON.stringify(body);
  return new Promise((resolve, reject) => {
    const outgoing = httpRequest({
      host: "127.0.0.1", port, path, method,
      headers: {
        authorization: "Bearer " + token,
        "content-type": contentType,
        "content-length": Buffer.byteLength(payload),
      },
    }, (response) => {
      const chunks: Buffer[] = [];
      response.on("data", (chunk: Buffer | string) => chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)));
      response.once("end", () => resolve({ status: response.statusCode ?? 500, body: Buffer.concat(chunks).toString("utf8") }));
    });
    outgoing.once("error", reject);
    outgoing.end(payload);
  });
}

test("controller-created pods accept metadata patches after defaulting", async () => {
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods", "", "v1")!;
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, bearerToken: "admin-token" });
  await server.listen();
  const nativeServer = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = nativeServer.address();
  assert.ok(address !== null && typeof address !== "string");
  try {
    await server.controllerStore.create(pods, {
      apiVersion: "v1", kind: "Pod", metadata: { name: "controller-pod", namespace: "default" },
      spec: { containers: [{ name: "main", image: "example/image" }] },
    });
    const patched = await sendBody(address.port, "PATCH", "/api/v1/namespaces/default/pods/controller-pod", "admin-token", "application/merge-patch+json", {
      metadata: { annotations: { example: "value" } },
    });
    assert.equal(patched.status, 200, patched.body);
  } finally {
    await server.close();
  }
});

test("namespaced creates require a path namespace and dry runs leave storage unchanged", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const nativeServer = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = nativeServer.address();
  assert.ok(address !== null && typeof address !== "string");
  try {
    const missingNamespace = await post(address.port, "/api/v1/configmaps", "admin-token", {
      apiVersion: "v1", kind: "ConfigMap", metadata: { name: "missing-namespace" }, data: {},
    });
    assert.equal(missingNamespace, 400);
    const preview = await post(address.port, "/api/v1/namespaces/default/configmaps?dryRun=All", "admin-token", {
      apiVersion: "v1", kind: "ConfigMap", metadata: { name: "preview", namespace: "default" }, data: { value: "preview" },
    });
    assert.equal(preview, 201);
    assert.equal((await getJson(address.port, "/api/v1/namespaces/default/configmaps/preview", "admin-token")).status, 404);
    const longCronJobName = "a".repeat(53);
    const cronJob = await post(address.port, "/apis/batch/v1/namespaces/default/cronjobs", "admin-token", {
      apiVersion: "batch/v1", kind: "CronJob", metadata: { name: longCronJobName, namespace: "default" },
      spec: { schedule: "* * * * *", jobTemplate: { spec: { template: { spec: {
        containers: [{ name: "job", image: "busybox" }], restartPolicy: "Never",
      } } } } },
    });
    assert.equal(cronJob, 422);
  } finally {
    await server.close();
  }
});

test("API rejects unsupported collection methods and POST requests to named resources", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  try {
    const unsupported = await sendBody(port, "TRACE", "/api/v1/namespaces/default/configmaps", "admin-token",
      "application/json", {});
    assert.equal(unsupported.status, 405);
    assert.match(unsupported.body, /method TRACE is not allowed/);

    const namedPost = await sendBody(port, "POST", "/api/v1/namespaces/default/configmaps/existing", "admin-token",
      "application/json", { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "existing" } });
    assert.equal(namedPost.status, 405);
    assert.match(namedPost.body, /POST is supported on resource collections/);

    assert.equal(await post(port, "/api/v1/namespaces/default/configmaps", "admin-token", {
      apiVersion: "v1", kind: "ConfigMap", metadata: { name: "patch-target" },
    }), 201);
    const unsupportedPatch = await sendBody(port, "PATCH", "/api/v1/namespaces/default/configmaps/patch-target", "admin-token",
      "text/plain", {});
    assert.equal(unsupportedPatch.status, 415);
    assert.match(unsupportedPatch.body, /accepted media types include: application\/json-patch\+json/);
  } finally {
    await server.close();
  }
});

test("updates and patches honor duplicate field validation", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const collection = `http://127.0.0.1:${port}/api/v1/namespaces/default/configmaps`;
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  try {
    const created = await fetch(collection, { method: "POST", headers,
      body: JSON.stringify({ apiVersion: "v1", kind: "ConfigMap", metadata: { name: "duplicate" } }) });
    assert.equal(created.status, 201, await created.clone().text());
    const object = await created.json() as KubernetesObject;
    const body = `{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"duplicate","resourceVersion":"${object.metadata.resourceVersion}"},"data":{"a":"first","a":"last"}}`;
    const replaced = await fetch(collection + "/duplicate?fieldValidation=Warn", { method: "PUT", headers, body });
    assert.equal(replaced.status, 200, await replaced.clone().text());
    assert.match(replaced.headers.get("warning") ?? "", /duplicate field.*data\.a/);
    const patch = await fetch(collection + "/duplicate?fieldValidation=Strict", { method: "PATCH",
      headers: { ...headers, "content-type": "application/merge-patch+json" }, body: '{"data":{"a":"one","a":"two"}}' });
    assert.equal(patch.status, 400, await patch.clone().text());
    assert.match(await patch.text(), /duplicate field.*data\.a/);

    const duplicateYaml = await fetch(collection + "/duplicate?fieldValidation=Strict&fieldManager=test", { method: "PATCH",
      headers: { ...headers, "content-type": "application/apply-patch+yaml" }, body: "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: duplicate\ndata:\n  a: last\n  a: last\n" });
    assert.equal(duplicateYaml.status, 400, await duplicateYaml.clone().text());
    assert.match(await duplicateYaml.text(), /already set in map/);

    const invalidYaml = await fetch(collection + "/duplicate?fieldManager=test", { method: "PATCH",
      headers: { ...headers, "content-type": "application/apply-patch+yaml" }, body: "data: [" });
    assert.equal(invalidYaml.status, 400, await invalidYaml.clone().text());
    assert.match(await invalidYaml.text(), /not valid JSON or YAML/);

    const invalidProtobuf = await sendBody(port, "POST", "/api/v1/namespaces/default/configmaps", "admin-token",
      "application/vnd.kubernetes.protobuf", {});
    assert.equal(invalidProtobuf.status, 400, invalidProtobuf.body);
    assert.match(invalidProtobuf.body, /not valid Kubernetes Protobuf/);
  } finally {
    await server.close();
  }
});

test("field validation warnings bound long labels and reject repeated modes", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const collection = `http://127.0.0.1:${port}/api/v1/namespaces/default/configmaps`;
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  try {
    const unknownFields = Object.fromEntries([
      ["a".repeat(300), "long field"],
      ...Array.from({ length: 48 }, (_, index) => [`unknown_${index}_` + "x".repeat(120), "extra"]),
    ]);
    const response = await fetch(collection + "?fieldValidation=Warn", {
      method: "POST",
      headers,
      body: JSON.stringify({ apiVersion: "v1", kind: "ConfigMap", metadata: { name: "warnings" }, ...unknownFields }),
    });
    assert.equal(response.status, 201, await response.clone().text());
    const warning = response.headers.get("warning") ?? "";
    assert.match(warning, /unknown field/);
    assert.ok(warning.includes("..."), "long field paths should be shortened in warning headers");
    assert.match(warning, /additional warnings omitted/);

    const repeatedMode = await fetch(collection + "?fieldValidation=Warn&fieldValidation=Strict", {
      method: "POST",
      headers,
      body: JSON.stringify({ apiVersion: "v1", kind: "ConfigMap", metadata: { name: "repeated-mode" } }),
    });
    assert.equal(repeatedMode.status, 400, await repeatedMode.clone().text());
    assert.match(await repeatedMode.text(), /fieldValidation must be Ignore, Warn, or Strict/);
  } finally {
    await server.close();
  }
});

test("API server terminates requests whose bodies exceed the configured limit", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  try {
    const outcome = await new Promise<{ status?: number; error?: string }>((resolve) => {
      const payload = Buffer.alloc(16 * 1024 * 1024 + 1, 0x20);
      const outgoing = httpRequest({
        host: "127.0.0.1",
        port,
        path: "/api/v1/namespaces/default/configmaps",
        method: "POST",
        headers: {
          authorization: "Bearer admin-token",
          "content-type": "application/json",
          "content-length": payload.length,
        },
      }, (response) => {
        response.resume();
        response.once("end", () => resolve({ status: response.statusCode }));
      });
      outgoing.once("error", (error: NodeJS.ErrnoException) => resolve({ error: error.code }));
      outgoing.end(payload);
    });
    assert.ok(outcome.error !== undefined || outcome.status === 413, JSON.stringify(outcome));
  } finally {
    await server.close();
  }
});

test("list continuation tokens are bound to the original API resource", async () => {
  const registry = new ResourceRegistry();
  const events = registry.getByPlural("events", "", "v1");
  const otherEvents = registry.getByPlural("events", "events.k8s.io", "v1");
  assert.ok(events && otherEvents);
  const store = new MemoryObjectStore();
  for (const name of ["first", "second"]) {
    await store.create(events, { apiVersion: events.apiVersion, kind: events.kind, metadata: { name, namespace: "default" } });
  }
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "admin-token" });
  await server.listen();
  const nativeServer = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = nativeServer.address();
  assert.ok(address !== null && typeof address !== "string");
  try {
    const page = await getJson(address.port, "/api/v1/namespaces/default/events?limit=1", "admin-token");
    assert.equal(page.status, 200);
    const token = record(record(JSON.parse(page.body) as unknown)?.metadata)?.continue;
    assert.equal(typeof token, "string");
    const wrongResource = await getJson(address.port, `/apis/events.k8s.io/v1/namespaces/default/events?continue=${String(token)}`, "admin-token");
    assert.equal(wrongResource.status, 400);
    const nextPage = await getJson(address.port, `/api/v1/namespaces/default/events?continue=${String(token)}`, "admin-token");
    assert.equal(nextPage.status, 200);
  } finally {
    await server.close();
  }
});

test("expired list continuations resume after the last key using the latest revision", async () => {
  const registry = new ResourceRegistry();
  const events = registry.getByPlural("events", "", "v1")!;
  const store = new MemoryObjectStore(1);
  const createEvent = (name: string): Promise<KubernetesObject> => store.create(events, {
    apiVersion: events.apiVersion, kind: events.kind, metadata: { name, namespace: "default" },
  });
  for (const name of ["a", "c", "e"]) await createEvent(name);
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "admin-token" });
  await server.listen();
  const nativeServer = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = nativeServer.address();
  assert.ok(address !== null && typeof address !== "string");
  const path = "/api/v1/namespaces/default/events?limit=1";
  try {
    const first = await getJson(address.port, path, "admin-token");
    const firstMetadata = record(record(JSON.parse(first.body) as unknown)?.metadata)!;
    const token = String(firstMetadata.continue);
    await createEvent("b");
    await createEvent("z");
    const expired = await getJson(address.port, path + "&continue=" + token, "admin-token");
    assert.equal(expired.status, 410);
    const replacement = record(record(JSON.parse(expired.body) as unknown)?.metadata)?.continue;
    assert.equal(typeof replacement, "string");
    const resumed = await getJson(address.port, path + "&continue=" + String(replacement), "admin-token");
    const list = record(JSON.parse(resumed.body) as unknown)!;
    assert.equal(resumed.status, 200);
    assert.notEqual(record(list.metadata)?.resourceVersion, firstMetadata.resourceVersion);
    assert.equal(record(record((list.items as unknown[])[0])?.metadata)?.name, "b");
    assert.equal((await getJson(address.port, path + "&continue=" + token + "x", "admin-token")).status, 400);
  } finally {
    await server.close();
  }
});

test("HTTP apply and strategic patches preserve ownership and merge data", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const nativeServer = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = nativeServer.address();
  assert.ok(address !== null && typeof address !== "string");
  const path = "/api/v1/namespaces/default/configmaps/settings";
  const manifest = (value: string) => ({
    apiVersion: "v1", kind: "ConfigMap", metadata: { name: "settings", namespace: "default" }, data: { value },
  });
  try {
    const created = await sendBody(address.port, "PATCH", path + "?fieldManager=first", "admin-token", "application/apply-patch+yaml", manifest("one"));
    assert.equal(created.status, 201, created.body);
    const conflict = await sendBody(address.port, "PATCH", path + "?fieldManager=second", "admin-token", "application/apply-patch+yaml", manifest("two"));
    assert.equal(conflict.status, 409, conflict.body);
    const forced = await sendBody(address.port, "PATCH", path + "?fieldManager=second&force=true", "admin-token", "application/apply-patch+yaml", manifest("two"));
    assert.equal(forced.status, 200, forced.body);
    const merged = await sendBody(address.port, "PATCH", path, "admin-token", "application/strategic-merge-patch+json", { data: { extra: "kept" } });
    assert.equal(merged.status, 200, merged.body);
    const result: unknown = JSON.parse(merged.body);
    assert.deepEqual(record(record(result)?.data), { value: "two", extra: "kept" });
  } finally {
    await server.close();
  }
});

test("server-side apply validates field managers and request object identity", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const address = (server as unknown as { server: { address(): { port: number } } }).server.address();
  const path = "/api/v1/namespaces/default/configmaps/app";
  const validBody = { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "app" }, data: { value: "one" } };
  try {
    const missingManager = await sendBody(address.port, "PATCH", path, "admin-token", "application/apply-patch+yaml", validBody);
    assert.equal(missingManager.status, 422);
    assert.match(missingManager.body, /fieldManager: Required value: is required for apply patch/);

    const invalidForce = await sendBody(address.port, "PATCH", path + "?fieldManager=test&force=maybe", "admin-token",
      "application/apply-patch+yaml", validBody);
    assert.equal(invalidForce.status, 400);
    assert.match(invalidForce.body, /force must be true or false/);

    const mismatchedName = await sendBody(address.port, "PATCH", path + "?fieldManager=test", "admin-token",
      "application/apply-patch+yaml", { ...validBody, metadata: { name: "other" } });
    assert.equal(mismatchedName.status, 400);
    assert.match(mismatchedName.body, /metadata.name must match/);

    const mismatchedNamespace = await sendBody(address.port, "PATCH", path + "?fieldManager=test", "admin-token",
      "application/apply-patch+yaml", { ...validBody, metadata: { name: "app", namespace: "other" } });
    assert.equal(mismatchedNamespace.status, 400);
    assert.match(mismatchedNamespace.body, /metadata.namespace must match/);
  } finally {
    await server.close();
  }
});

test("ordinary writes transfer field ownership for later apply requests", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const nativeServer = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = nativeServer.address();
  assert.ok(address !== null && typeof address !== "string");
  const collection = "/api/v1/namespaces/default/configmaps";
  const path = collection + "/settings";
  const manifest = (value: string) => ({
    apiVersion: "v1", kind: "ConfigMap", metadata: { name: "settings", namespace: "default" }, data: { value },
  });
  try {
    const created = await sendBody(address.port, "POST", collection + "?fieldManager=creator", "admin-token", "application/json", manifest("one"));
    assert.equal(created.status, 201, created.body);
    const conflict = await sendBody(address.port, "PATCH", path + "?fieldManager=declarer", "admin-token", "application/apply-patch+yaml", manifest("two"));
    assert.equal(conflict.status, 409, conflict.body);
    const patched = await sendBody(address.port, "PATCH", path + "?fieldManager=editor", "admin-token", "application/merge-patch+json", { data: { value: "two" } });
    assert.equal(patched.status, 200, patched.body);
    const object = record(JSON.parse(patched.body) as unknown);
    const entries = record(object?.metadata)?.managedFields;
    assert.ok(Array.isArray(entries));
    assert.ok(entries.some((entry: unknown) => record(entry)?.manager === "editor" && record(entry)?.operation === "Update"));
    const conflictAfterEdit = await sendBody(address.port, "PATCH", path + "?fieldManager=creator", "admin-token", "application/apply-patch+yaml", manifest("three"));
    assert.equal(conflictAfterEdit.status, 409, conflictAfterEdit.body);
    const forced = await sendBody(address.port, "PATCH", path + "?fieldManager=creator&force=true", "admin-token", "application/apply-patch+yaml", manifest("three"));
    assert.equal(forced.status, 200, forced.body);
    const replacement = JSON.parse(forced.body) as KubernetesObject;
    replacement.data = { value: "four" };
    const replaced = await sendBody(address.port, "PUT", path + "?fieldManager=replace", "admin-token", "application/json", replacement);
    assert.equal(replaced.status, 200, replaced.body);
    const conflictAfterReplace = await sendBody(address.port, "PATCH", path + "?fieldManager=creator", "admin-token", "application/apply-patch+yaml", manifest("five"));
    assert.equal(conflictAfterReplace.status, 409, conflictAfterReplace.body);
    const invalidManager = await sendBody(address.port, "PATCH", path + "?fieldManager=" + "x".repeat(129), "admin-token", "application/merge-patch+json", {});
    assert.equal(invalidManager.status, 422, invalidManager.body);
  } finally {
    await server.close();
  }
});

test("apply cannot create a resource using a name restricted create rule", async () => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-typescript-apply-test-"));
  const tokenAuthFile = join(directory, "tokens.csv");
  await writeFile(tokenAuthFile, "secret,limited-user,,\n");
  const registry = new ResourceRegistry();
  const roles = registry.getByPlural("roles", "rbac.authorization.k8s.io", "v1");
  const bindings = registry.getByPlural("rolebindings", "rbac.authorization.k8s.io", "v1");
  const configMaps = registry.getByPlural("configmaps");
  assert.ok(roles && bindings && configMaps);
  const store = new MemoryObjectStore();
  await store.create(roles, {
    apiVersion: roles.apiVersion, kind: roles.kind, metadata: { name: "limited", namespace: "default" },
    rules: [{ apiGroups: [""], resources: ["configmaps"], verbs: ["patch", "create"], resourceNames: ["allowed"] }],
  });
  await store.create(bindings, {
    apiVersion: bindings.apiVersion, kind: bindings.kind, metadata: { name: "limited", namespace: "default" },
    roleRef: { apiGroup: "rbac.authorization.k8s.io", kind: "Role", name: "limited" },
    subjects: [{ apiGroup: "rbac.authorization.k8s.io", kind: "User", name: "limited-user" }],
  });
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, tokenAuthFile });
  await server.listen();
  const nativeServer = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = nativeServer.address();
  assert.ok(address !== null && typeof address !== "string");
  try {
    const result = await sendBody(address.port, "PATCH", "/api/v1/namespaces/default/configmaps/allowed?fieldManager=limited", "secret", "application/apply-patch+yaml", {
      apiVersion: "v1", kind: "ConfigMap", metadata: { name: "allowed", namespace: "default" }, data: { key: "value" },
    });
    assert.equal(result.status, 403, result.body);
    assert.equal(await store.get(configMaps, "default", "allowed"), undefined);
  } finally {
    await server.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test("watch list marks the initial events bookmark", async () => {
  const registry = new ResourceRegistry();
  const configMaps = registry.getByPlural("configmaps");
  assert.ok(configMaps);
  const store = new MemoryObjectStore();
  await store.create(configMaps, {
    apiVersion: "v1", kind: "ConfigMap", metadata: { name: "settings", namespace: "default" },
  });
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "admin-token" });
  await server.listen();
  const nativeServer = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = nativeServer.address();
  assert.ok(address !== null && typeof address !== "string");
  try {
    const response = await getJson(address.port,
      "/api/v1/namespaces/default/configmaps?watch=1&sendInitialEvents=true&resourceVersionMatch=NotOlderThan&allowWatchBookmarks=true&timeoutSeconds=1",
      "admin-token");
    assert.equal(response.status, 200);
    const events = response.body.trim().split("\n").map((line) => record(JSON.parse(line)));
    assert.deepEqual(events.map((event) => event?.type), ["ADDED", "BOOKMARK"]);
    const metadata = record(record(events[1]?.object)?.metadata);
    assert.equal(record(metadata?.annotations)?.["k8s.io/initial-events-end"], "true");
    assert.equal(typeof metadata?.resourceVersion, "string");
  } finally {
    await server.close();
  }
});

test("watch stream errors return a Kubernetes InternalError event and close the watch", async () => {
  const registry = new ResourceRegistry();
  const store = new FailingConfigMapWatchStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "admin-token" });
  await server.listen();
  const nativeServer = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = nativeServer.address();
  assert.ok(address !== null && typeof address !== "string");
  try {
    const response = await getJson(address.port, "/api/v1/namespaces/default/configmaps?watch=1", "admin-token");
    assert.equal(response.status, 200);
    const events = response.body.trim().split("\n").map((line) => record(JSON.parse(line)));
    assert.equal(events.length, 1);
    assert.equal(events[0]?.type, "ERROR");
    assert.equal(record(events[0]?.object)?.reason, "InternalError");
  } finally {
    await server.close();
    await store.close();
  }
});

test("watch stream errors preserve Kubernetes API error status", async () => {
  const registry = new ResourceRegistry();
  const store = new FailingConfigMapWatchStore(new ApiError("Gone", "watch resource version expired"));
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "admin-token" });
  await server.listen();
  const nativeServer = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = nativeServer.address();
  assert.ok(address !== null && typeof address !== "string");
  try {
    const response = await getJson(address.port, "/api/v1/namespaces/default/configmaps?watch=1", "admin-token");
    assert.equal(response.status, 200);
    const event = record(JSON.parse(response.body));
    assert.equal(event?.type, "ERROR");
    assert.equal(record(event?.object)?.reason, "Gone");
    assert.equal(record(event?.object)?.code, 410);
  } finally {
    await server.close();
    await store.close();
  }
});

test("watch streams send initial and live bookmarks until their timeout", async () => {
  const registry = new ResourceRegistry();
  const store = new BookmarkingConfigMapWatchStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "admin-token" });
  await server.listen();
  const nativeServer = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = nativeServer.address();
  assert.ok(address !== null && typeof address !== "string");
  try {
    const response = await getJson(address.port,
      "/api/v1/namespaces/default/configmaps?watch=1&allowWatchBookmarks=true&timeoutSeconds=1", "admin-token");
    assert.equal(response.status, 200);
    const events = response.body.trim().split("\n").map((line) => record(JSON.parse(line)));
    assert.equal(events.length, 2);
    assert.equal(events[0]?.type, "BOOKMARK");
    assert.deepEqual(record(record(events[0]?.object)?.metadata)?.annotations, { "k8s.io/initial-events-end": "true" });
    assert.equal(events[1]?.type, "BOOKMARK");
    assert.equal(record(record(events[1]?.object)?.metadata)?.annotations, undefined);
  } finally {
    await server.close();
    await store.close();
  }
});

test("watch with initial events rejects a future resource version", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const configMaps = registry.getByPlural("configmaps");
  assert.ok(configMaps);
  await store.create(configMaps, { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "settings", namespace: "default" } });
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "admin-token" });
  await server.listen();
  const nativeServer = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = nativeServer.address();
  assert.ok(address !== null && typeof address !== "string");
  try {
    const response = await getJson(address.port,
      "/api/v1/namespaces/default/configmaps?watch=1&sendInitialEvents=true&resourceVersionMatch=NotOlderThan&resourceVersion=999999&allowWatchBookmarks=true",
      "admin-token");
    assert.equal(response.status, 504);
    assert.match(response.body, /Too large resource version/);
  } finally {
    await server.close();
    await store.close();
  }
});

test("malformed request paths return 400 and leave the API server available", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, store: new MemoryObjectStore() });
  await server.listen();
  const nativeServer = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = nativeServer.address();
  assert.ok(address !== null && typeof address !== "string");

  try {
    assert.equal(await request(address.port, "/bad%2"), 400);
    assert.equal(await request(address.port, "/healthz"), 200);
  } finally {
    await server.close();
  }
});

test("HEAD requests to unknown resource paths use the read authorization verb", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, store: new MemoryObjectStore(), bearerToken: "admin-token" });
  await server.listen();
  const nativeServer = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = nativeServer.address();
  assert.ok(address !== null && typeof address !== "string");

  try {
    assert.equal(await request(address.port, "/api/v1/not-a-resource", "HEAD", "admin-token"), 404);
  } finally {
    await server.close();
  }
});

test("unknown paths default missing request methods to GET for authorization", async () => {
  let admittedVerb: unknown;
  const server = Object.assign(Object.create(KubeApiServer.prototype) as object, {
    corsAllowedOrigins: new Set<string>(),
    auditLogger: { enabled: false },
    authenticator: { async authenticate() { return { username: "admin", groups: ["system:masters"] }; } },
    async impersonateRequestUser() { return { username: "admin", groups: ["system:masters"] }; },
    servedRegistry: new ResourceRegistry(),
    apiPriorityAndFairness: {
      async admit(_user: unknown, attributes: { verb: string }) {
        admittedVerb = attributes.verb;
        return { flowSchemaUid: "flow", priorityLevelUid: "priority", release() {} };
      },
    },
  }) as unknown as { handleRequest(request: IncomingMessage, response: ServerResponse): Promise<void> };
  const request = {
    url: "/api/v1/not-a-resource", headers: { accept: "application/json" }, aborted: false,
    once() { return this; }, removeListener() { return this; },
  } as unknown as IncomingMessage;
  let body = "";
  const headers = new Map<string, unknown>();
  const response = {
    req: request, statusCode: 0, writableEnded: false, destroyed: false,
    setHeader(name: string, value: unknown) { headers.set(name.toLowerCase(), value); return this; },
    getHeader(name: string) { return headers.get(name.toLowerCase()); },
    once() { return this; }, removeListener() { return this; },
    end(this: { writableEnded: boolean }, value?: string) { body = value ?? ""; this.writableEnded = true; return this; },
  } as unknown as ServerResponse;

  await server.handleRequest(request, response);

  assert.equal(admittedVerb, "get");
  assert.equal(response.statusCode, 404);
  assert.match(body, /could not find the requested resource/);
});

test("API server request boundary returns InternalError for an unexpected handler failure", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  const broken = server as unknown as { handle: () => Promise<void> };
  broken.handle = async () => { throw new Error("synthetic request failure"); };
  const originalError = console.error;
  console.error = () => {};
  await server.listen();
  const nativeServer = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = nativeServer.address();
  assert.ok(address !== null && typeof address !== "string");
  try {
    const response = await getJson(address.port, "/healthz", "admin-token");
    assert.equal(response.status, 500);
    assert.match(response.body, /InternalError/);
  } finally {
    console.error = originalError;
    await server.close();
  }
});

test("API request handling maps errors and preserves already-finished responses", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  const internal = server as unknown as {
    handleRequest: (request: IncomingMessage, response: ServerResponse) => Promise<void>;
  };
  internal.handleRequest = async () => { throw new Error("unexpected route failure"); };
  await server.listen();
  const nativeServer = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = nativeServer.address();
  assert.ok(address !== null && typeof address !== "string");
  try {
    const unexpected = await getJson(address.port, "/healthz", "admin-token");
    assert.equal(unexpected.status, 500);
    assert.match(unexpected.body, /InternalError/);

    internal.handleRequest = async () => { throw new ApiError("BadRequest", "typed request failure"); };
    const typed = await getJson(address.port, "/healthz", "admin-token");
    assert.equal(typed.status, 400);
    assert.match(typed.body, /typed request failure/);

    internal.handleRequest = async (_request, response) => {
      response.writeHead(200, { "content-type": "text/plain" });
      response.write("incomplete");
      throw new Error("failure after response headers");
    };
    await assert.rejects(async () => {
      const partial = await fetch(`http://127.0.0.1:${address.port}/healthz`, {
        headers: { authorization: "Bearer admin-token" },
        signal: AbortSignal.timeout(1_000),
      });
      await partial.text();
    }, Error);

    internal.handleRequest = async (_request, response) => {
      response.writeHead(200, { "content-type": "text/plain" });
      response.end("completed");
      throw new Error("failure after response completion");
    };
    const completed = await getJson(address.port, "/healthz", "admin-token");
    assert.equal(completed.status, 200);
    assert.equal(completed.body, "completed");
  } finally {
    await server.close();
  }
});

test("API server returns priority-fairness identity and retry headers on rejected admission", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  const internal = server as unknown as {
    apiPriorityAndFairness: { admit: (...args: unknown[]) => Promise<unknown> };
  };
  let requestCount = 0;
  internal.apiPriorityAndFairness.admit = async () => {
    const error = new ApiPriorityAndFairnessError("request was rejected", "flow-schema-uid", "priority-level-uid");
    if (requestCount++ === 0) error.details.retryAfterSeconds = 3;
    else delete error.details.retryAfterSeconds;
    throw error;
  };
  await server.listen();
  const nativeServer = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = nativeServer.address();
  assert.ok(address !== null && typeof address !== "string");
  try {
    const response = await fetch(`http://127.0.0.1:${address.port}/healthz`, {
      headers: { authorization: "Bearer admin-token" },
    });
    assert.equal(response.status, 429);
    assert.equal(response.headers.get("x-kubernetes-pf-flowschema-uid"), "flow-schema-uid");
    assert.equal(response.headers.get("x-kubernetes-pf-prioritylevel-uid"), "priority-level-uid");
    assert.equal(response.headers.get("retry-after"), "3");
    assert.match(await response.text(), /request was rejected/);

    const withoutRetryDetail = await fetch(`http://127.0.0.1:${address.port}/healthz`, {
      headers: { authorization: "Bearer admin-token" },
    });
    assert.equal(withoutRetryDetail.status, 429);
    assert.equal(withoutRetryDetail.headers.get("retry-after"), "1");
  } finally {
    await server.close();
  }
});

test("API server releases startup resources when the listener cannot bind", async () => {
  const first = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await first.listen();
  const nativeServer = (first as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = nativeServer.address();
  assert.ok(address !== null && typeof address !== "string");
  const second = new KubeApiServer({ host: "127.0.0.1", port: address.port, bearerToken: "admin-token" });
  try {
    await assert.rejects(second.listen(), /EADDRINUSE/);
  } finally {
    await second.close();
    await first.close();
  }
});

test("API startup continues after another replica wins bootstrap creates", async () => {
  const registry = new ResourceRegistry(), store = new AlreadyExistsBootstrapStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "admin-token" });
  try {
    await server.listen();
    for (const [plural, names] of [
      ["namespaces", ["default", "kube-node-lease", "kube-public", "kube-system"]],
      ["priorityclasses", ["system-cluster-critical", "system-node-critical"]],
      ["services", ["kubernetes", "kube-dns"]],
      ["configmaps", ["extension-apiserver-authentication"]],
    ] as const) {
      for (const name of names) assert.ok(store.racedResources.has(plural + "/" + name), `${plural}/${name} should race once`);
    }
    assert.ok(await store.get(registry.getByPlural("namespaces")!, undefined, "default"));
    assert.ok(await store.get(registry.getByPlural("services")!, "default", "kubernetes"));
    assert.ok(await store.get(registry.getByPlural("configmaps")!, "kube-system", "extension-apiserver-authentication"));
  } finally {
    await server.close();
    await store.close();
  }
});

test("API server keeps CORS disabled by default and honors configured origins", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const nativeServer = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = nativeServer.address();
  assert.ok(address !== null && typeof address !== "string");
  const send = (path: string, method: string, headers: Record<string, string> = {}) => new Promise<{
    status: number;
    headers: import("node:http").IncomingHttpHeaders;
  }>((resolve, reject) => {
    const outgoing = httpRequest({ host: "127.0.0.1", port: address.port, path, method, headers }, (response) => {
      response.resume();
      response.once("end", () => resolve({ status: response.statusCode ?? 500, headers: response.headers }));
    });
    outgoing.once("error", reject);
    outgoing.end();
  });
  try {
    const preflight = await send("/api/v1/pods", "OPTIONS", {
      origin: "https://ui.example.test",
      "access-control-request-method": "GET",
      "access-control-request-headers": "X-Sample, Impersonate-Extra-Team",
    });
    assert.equal(preflight.status, 204);
    assert.equal(preflight.headers["access-control-allow-origin"], undefined);

    assert.equal((await send("/healthz", "OPTIONS")).status, 204);
    assert.equal((await send("/api/v1/namespaces/default/pods/web/proxy", "OPTIONS")).status, 403);
    const auditedRequest = await send("/healthz", "GET", { "audit-id": "request-audit-id" });
    assert.equal(auditedRequest.status, 200);
    assert.equal(typeof auditedRequest.headers["x-kubernetes-request-id"], "string");

    const allowlistedServer = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token",
      corsAllowedOrigins: ["https://ui.example.test"] });
    await allowlistedServer.listen();
    try {
      const allowlistedAddress = allowlistedServer.address;
      assert.ok(allowlistedAddress);
      const allowed = await fetch(`http://127.0.0.1:${allowlistedAddress.port}/api/v1/pods`, { method: "OPTIONS", headers: {
        origin: "https://ui.example.test", "access-control-request-method": "GET",
        "access-control-request-headers": "X-Sample, Impersonate-Extra-Team",
      } });
      assert.equal(allowed.status, 204);
      assert.equal(allowed.headers.get("access-control-allow-origin"), "https://ui.example.test");
      assert.match(String(allowed.headers.get("access-control-allow-headers")), /impersonate-extra-team/);
      assert.match(String(allowed.headers.get("vary")), /Origin/);

      const denied = await fetch(`http://127.0.0.1:${allowlistedAddress.port}/api/v1/pods`, { method: "OPTIONS", headers: {
        origin: "https://other.example.test", "access-control-request-method": "GET",
      } });
      assert.equal(denied.status, 204);
      assert.equal(denied.headers.get("access-control-allow-origin"), null);
    } finally {
      await allowlistedServer.close();
    }
  } finally {
    await server.close();
  }
});

test("API preflight preserves Vary values and accepts array-valued headers", async () => {
  const server = Object.assign(Object.create(KubeApiServer.prototype) as object, {
    corsAllowedOrigins: new Set(["https://ui.example.test"]),
    auditLogger: { enabled: false },
  }) as unknown as {
    handleRequest(request: IncomingMessage, response: ServerResponse): Promise<void>;
  };
  const request = {
    method: "OPTIONS",
    headers: {
      origin: "https://ui.example.test",
      "access-control-request-method": "GET",
      "access-control-request-headers": ["X-Sample", "Impersonate-Extra-Team"],
    },
    once() { return this; },
    removeListener() { return this; },
  } as unknown as IncomingMessage;
  const responseHeaders = new Map<string, string | number | string[]>();
  let currentVary: string | string[] = ["Accept"];
  const response = {
    statusCode: 0,
    writableEnded: false,
    destroyed: false,
    setHeader(name: string, value: string | number | string[]) {
      responseHeaders.set(name.toLowerCase(), value);
      return this;
    },
    getHeader(name: string) {
      return name.toLowerCase() === "vary" ? currentVary : responseHeaders.get(name.toLowerCase());
    },
    once() { return this; },
    removeListener() { return this; },
    end(this: { writableEnded: boolean }) {
      this.writableEnded = true;
      return this;
    },
  } as unknown as ServerResponse;

  await server.handleRequest(request, response);

  assert.equal(response.statusCode, 204);
  assert.equal(responseHeaders.get("vary"), "Accept, Origin");
  assert.equal(responseHeaders.get("access-control-allow-origin"), "https://ui.example.test");
  assert.match(String(responseHeaders.get("access-control-allow-headers")), /impersonate-extra-team/);

  currentVary = "Accept";
  (response as { writableEnded: boolean }).writableEnded = false;
  await server.handleRequest(request, response);
  assert.equal(responseHeaders.get("vary"), "Accept, Origin");
});

test("API request handler reports malformed URL objects", async () => {
  const server = Object.create(KubeApiServer.prototype) as {
    handleRequest(request: IncomingMessage, response: ServerResponse): Promise<void>;
  };

  await assert.rejects(server.handleRequest({ url: "http://[", headers: {} } as IncomingMessage,
    {} as ServerResponse), /request URL is invalid/);
});

test("API audit context records namespaced and cluster-scoped resource requests", async () => {
  const server = Object.assign(Object.create(KubeApiServer.prototype) as object, {
    servedRegistry: new ResourceRegistry(),
  }) as unknown as {
    auditRequestContext(request: IncomingMessage, url: URL, auditID: string): Promise<Record<string, unknown>>;
  };
  const contextFor = (path: string, request: Partial<IncomingMessage> = {}) => server.auditRequestContext({
    method: "GET", url: path, headers: {}, socket: { remoteAddress: "127.0.0.1" }, ...request,
  } as IncomingMessage, new URL(path, "http://kubernetes.default"), "audit-test");

  const collection = await contextFor("/api/v1/pods");
  assert.deepEqual(collection.match, { username: "", groups: [], verb: "list", group: "", resource: "pods" });
  assert.equal(collection.objectRef, undefined);
  const namespaced = await contextFor("/api/v1/namespaces/default/pods/web");
  assert.deepEqual(namespaced.objectRef, {
    apiGroup: "", apiVersion: "v1", resource: "pods", namespace: "default", name: "web",
  });
  const clusterScoped = await contextFor("/api/v1/nodes/node-1");
  assert.deepEqual(clusterScoped.match, {
    username: "", groups: [], verb: "get", group: "", resource: "nodes", name: "node-1",
  });
  const subresource = await contextFor("/api/v1/namespaces/default/pods/web/status");
  assert.equal(record(subresource.match)?.subresource, "status");
  const grouped = await contextFor("/apis/apps/v1/namespaces/default/deployments/web");
  assert.equal(record(grouped.objectRef)?.apiVersion, "v1");
  const nonResource = await contextFor("/healthz", { method: undefined, url: undefined });
  assert.deepEqual(nonResource.match, { username: "", groups: [], verb: "get", nonResourceURL: "/healthz" });
  assert.equal(nonResource.requestURI, "/healthz");
  const malformedPath = await contextFor("/%E0%A4%A");
  assert.deepEqual(malformedPath.match, { username: "", groups: [], verb: "get", nonResourceURL: "/%E0%A4%A" });
});

test("API preflight completes its audit event before returning", async () => {
  const events: string[] = [];
  const session = {
    setUser() { events.push("user"); },
    record(stage: string) { events.push(stage); },
    responseComplete() { events.push("complete"); },
  };
  const server = Object.assign(Object.create(KubeApiServer.prototype) as object, {
    corsAllowedOrigins: new Set<string>(),
    auditLogger: { enabled: true, start() { return session; } },
    async auditRequestContext() { return {}; },
  }) as unknown as {
    handleRequest(request: IncomingMessage, response: ServerResponse): Promise<void>;
  };
  const request = {
    url: "/api/v1/pods", method: "OPTIONS",
    headers: { "access-control-request-method": "GET" },
  } as unknown as IncomingMessage;
  let finish: (() => void) | undefined;
  const response = {
    statusCode: 0, writableEnded: false, destroyed: false, req: request,
    setHeader() { return this; },
    getHeader() { return undefined; },
    once(event: string, listener: () => void) {
      if (event === "finish") finish = listener;
      return this;
    },
    removeListener() { return this; },
    end(this: { writableEnded: boolean }) {
      this.writableEnded = true;
      finish?.();
      return this;
    },
  } as unknown as ServerResponse;

  await server.handleRequest(request, response);

  assert.equal(response.statusCode, 204);
  assert.deepEqual(events, ["user", "RequestReceived", "complete"]);
});

test("API request handler audits and formats non-Error failures", async () => {
  const events: string[] = [];
  const session = {
    setUser() { events.push("user"); },
    record(stage: string) { events.push(stage); },
    responseComplete() { events.push("complete"); },
  };
  const server = Object.assign(Object.create(KubeApiServer.prototype) as object, {
    corsAllowedOrigins: new Set<string>(),
    auditLogger: { enabled: true, start() { return session; } },
    async auditRequestContext() { return {}; },
    authenticator: { authenticate() { return Promise.reject("synthetic non-Error failure"); } },
  }) as unknown as {
    handleRequest(request: IncomingMessage, response: ServerResponse): Promise<void>;
  };
  const request = {
    url: "/healthz", method: "GET", headers: { accept: "application/json" },
    once() { return this; },
    removeListener() { return this; },
  } as unknown as IncomingMessage;
  let finish: (() => void) | undefined;
  let body = "";
  const headers = new Map<string, unknown>();
  const response = {
    statusCode: 0, writableEnded: false, destroyed: false, req: request,
    setHeader(name: string, value: unknown) { headers.set(name.toLowerCase(), value); return this; },
    getHeader(name: string) { return headers.get(name.toLowerCase()); },
    once(event: string, listener: () => void) {
      if (event === "finish") finish = listener;
      return this;
    },
    removeListener() { return this; },
    end(this: { writableEnded: boolean }, value?: string) {
      body = value ?? "";
      this.writableEnded = true;
      finish?.();
      return this;
    },
  } as unknown as ServerResponse;
  const originalError = console.error;
  console.error = () => {};
  try {
    await server.handleRequest(request, response);
  } finally {
    console.error = originalError;
  }

  assert.equal(response.statusCode, 500);
  assert.match(body, /an internal error occurred/);
  assert.deepEqual(events, ["user", "RequestReceived", "complete"]);
});

test("aggregated API watches register and release their watch identity around proxying", async () => {
  const apiService: KubernetesObject = { apiVersion: "apiregistration.k8s.io/v1", kind: "APIService",
    metadata: { name: "v1.metrics.example.com" }, spec: { group: "metrics.example.com", version: "v1" } };
  const registrations: unknown[][] = [];
  const proxied: Array<{ url: string; apiService: KubernetesObject; releaseSeat?: () => void }> = [];
  let unregisterCount = 0;
  let unavailable = false;
  let failProxy = false;
  const instance = Object.assign(Object.create(KubeApiServer.prototype) as object, {
    apiPriorityAndFairness: {
      registerWatch(...args: unknown[]) {
        registrations.push(args);
        return () => { unregisterCount += 1; };
      },
    },
    apiServiceProxy: {
      async forGroupVersion() { return unavailable ? undefined : apiService; },
      async proxyRequest(_request: IncomingMessage, _response: ServerResponse, url: string, _user: unknown,
        service: KubernetesObject, _sendFailure: unknown, releaseSeat?: () => void) {
        proxied.push({ url, apiService: service, ...(releaseSeat === undefined ? {} : { releaseSeat }) });
        if (failProxy) throw new Error("remote API unavailable");
      },
    },
  }) as unknown as {
    handleAggregatedApiRequest(
      request: IncomingMessage,
      response: ServerResponse,
      url: URL,
      segments: string[],
      user: { username: string; groups: string[] },
      attributes: Record<string, unknown>,
      releaseRequestSeat: () => void,
    ): Promise<boolean>;
  };
  const request = {} as IncomingMessage;
  const response = {} as ServerResponse;
  const user = { username: "reader", groups: [] };
  const releaseSeat = () => {};

  assert.equal(await instance.handleAggregatedApiRequest(request, response, new URL("http://localhost/api/v1/pods"),
    ["api", "v1"], user, {}, releaseSeat), false);
  unavailable = true;
  assert.equal(await instance.handleAggregatedApiRequest(request, response, new URL("http://localhost/apis/metrics.example.com/v1"),
    ["apis", "metrics.example.com", "v1", "pods"], user, {}, releaseSeat), false);
  unavailable = false;

  const watchUrl = new URL("http://localhost/apis/metrics.example.com/v1/namespaces/default/pods?watch=true&fieldSelector=spec.nodeName%3Dworker");
  const watchAttributes = { verb: "watch", group: "metrics.example.com", resource: "pods" };
  assert.equal(await instance.handleAggregatedApiRequest(request, response, watchUrl,
    ["apis", "metrics.example.com", "v1", "namespaces", "default", "pods"], user, watchAttributes, releaseSeat), true);
  assert.deepEqual(registrations, [["metrics.example.com", "pods", "default", undefined, "worker"]]);
  assert.equal(proxied[0]?.url, watchUrl.pathname);
  assert.equal(proxied[0]?.apiService, apiService);
  assert.equal(proxied[0]?.releaseSeat, releaseSeat);
  assert.equal(unregisterCount, 1);

  failProxy = true;
  await assert.rejects(instance.handleAggregatedApiRequest(request, response, watchUrl,
    ["apis", "metrics.example.com", "v1", "namespaces", "default", "pods", "p"], user, watchAttributes, releaseSeat),
  /remote API unavailable/);
  assert.equal(registrations.length, 2);
  assert.equal(registrations[1]?.[3], "p");
  assert.equal(unregisterCount, 2);
});

test("API server echoes audit IDs and records audited requests with impersonated identity", async () => {
  const directory = await mkdtemp(join(tmpdir(), "kube-api-audit-"));
  const policyPath = join(directory, "policy.yaml");
  const logPath = join(directory, "audit.jsonl");
  await writeFile(policyPath, `apiVersion: audit.k8s.io/v1
kind: Policy
rules:
- level: RequestResponse
  omitManagedFields: true
  resources:
  - group: ""
    resources: ["configmaps"]
- level: Metadata
  nonResourceURLs: ["/healthz"]
`);
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token", auditPolicyFile: policyPath, auditLogPath: logPath });
  try {
    await server.listen();
    const nativeServer = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
    const address = nativeServer.address();
    assert.ok(address !== null && typeof address !== "string");
    const sendHealthRequest = (headers: Record<string, string>) => new Promise<{
      status: number; headers: import("node:http").IncomingHttpHeaders;
    }>((resolve, reject) => {
      const outgoing = httpRequest({ host: "127.0.0.1", port: address.port, path: "/healthz", method: "GET", headers }, (incoming) => {
        incoming.resume();
        incoming.once("end", () => resolve({ status: incoming.statusCode ?? 500, headers: incoming.headers }));
      });
      outgoing.once("error", reject);
      outgoing.end();
    });
    const response = await sendHealthRequest({
      "audit-id": "request-audit-id",
      "x-forwarded-for": " 198.51.100.1, invalid, ::1, 198.51.100.1 ",
      "x-real-ip": "203.0.113.4",
    });
    assert.equal(response.status, 200);
    assert.equal(response.headers["audit-id"], "request-audit-id");
    const invalidRealIpResponse = await sendHealthRequest({ "audit-id": "fallback-audit-id", "x-real-ip": "not-an-ip" });
    assert.equal(invalidRealIpResponse.status, 200);
    const baseUrl = `http://127.0.0.1:${address.port}`;
    const created = await fetch(`${baseUrl}/api/v1/namespaces/default/configmaps`, {
      method: "POST",
      headers: { authorization: "Bearer admin-token", "content-type": "application/json", "audit-id": "create-audit-id" },
      body: JSON.stringify({ apiVersion: "v1", kind: "ConfigMap", metadata: {
        name: "audited", managedFields: [{ manager: "private-manager", operation: "Update" }],
      }, data: { key: "value" } }),
    });
    assert.equal(created.status, 201, await created.clone().text());
    await created.text();
    const impersonated = await fetch(`${baseUrl}/api/v1/namespaces/default/configmaps/audited`, {
      headers: {
        authorization: "Bearer admin-token",
        "audit-id": "impersonated-audit-id",
        "impersonate-user": "audit-reader",
      },
    });
    assert.equal(impersonated.status, 403, await impersonated.clone().text());
    await impersonated.text();
    const watch = await fetch(`${baseUrl}/api/v1/namespaces/default/configmaps?watch=true&timeoutSeconds=1`, {
      headers: { authorization: "Bearer admin-token", "audit-id": "watch-audit-id" },
    });
    assert.equal(watch.status, 200);
    await watch.text();
    await server.close();
    const events = (await readFile(logPath, "utf8")).trim().split("\n").map((line) => JSON.parse(line) as {
      auditID: string; stage: string; sourceIPs?: string[];
      user?: { username?: string };
      impersonatedUser?: { username?: string };
      requestObject?: { metadata?: Record<string, unknown> };
      responseObject?: { metadata?: Record<string, unknown> };
    });
    const forwardedEvent = events.find((event) => event.auditID === "request-audit-id");
    const fallbackEvent = events.find((event) => event.auditID === "fallback-audit-id");
    const createEvent = events.find((event) => event.auditID === "create-audit-id" && event.stage === "ResponseComplete");
    const impersonatedEvent = events.find((event) => event.auditID === "impersonated-audit-id" && event.stage === "ResponseComplete");
    const watchEvent = events.find((event) => event.auditID === "watch-audit-id" && event.stage === "ResponseStarted");
    assert.deepEqual(forwardedEvent?.sourceIPs, ["198.51.100.1", "::1", "203.0.113.4", "127.0.0.1"]);
    assert.deepEqual(fallbackEvent?.sourceIPs, ["127.0.0.1"]);
    assert.equal(createEvent?.requestObject?.metadata?.managedFields, undefined);
    assert.equal(createEvent?.responseObject?.metadata?.managedFields, undefined);
    assert.equal(createEvent?.user?.username, "kubernetes-admin");
    assert.equal(createEvent?.impersonatedUser, undefined);
    assert.equal(impersonatedEvent?.user?.username, "kubernetes-admin");
    assert.equal(impersonatedEvent?.impersonatedUser?.username, "audit-reader");
    assert.ok(watchEvent);
  } finally {
    await server.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test("create authorization ignores metadata.name field selectors", async () => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-typescript-api-test-"));
  const tokenAuthFile = join(directory, "tokens.csv");
  await writeFile(tokenAuthFile, "secret,limited-user,,\n");
  const registry = new ResourceRegistry();
  const roles = registry.getByPlural("roles", "rbac.authorization.k8s.io", "v1");
  const roleBindings = registry.getByPlural("rolebindings", "rbac.authorization.k8s.io", "v1");
  const configMaps = registry.getByPlural("configmaps");
  assert.ok(roles);
  assert.ok(roleBindings);
  assert.ok(configMaps);

  const store = new MemoryObjectStore();
  await store.create(roles, {
    apiVersion: roles.apiVersion,
    kind: roles.kind,
    metadata: { name: "limited", namespace: "default" },
    rules: [{ apiGroups: [""], resources: ["configmaps"], verbs: ["create"], resourceNames: ["allowed"] }],
  });
  await store.create(roleBindings, {
    apiVersion: roleBindings.apiVersion,
    kind: roleBindings.kind,
    metadata: { name: "limited", namespace: "default" },
    roleRef: { apiGroup: "rbac.authorization.k8s.io", kind: "Role", name: "limited" },
    subjects: [{ apiGroup: "rbac.authorization.k8s.io", kind: "User", name: "limited-user" }],
  });
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, tokenAuthFile });
  await server.listen();
  const nativeServer = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = nativeServer.address();
  assert.ok(address !== null && typeof address !== "string");

  try {
    const status = await post(
      address.port,
      "/api/v1/namespaces/default/configmaps?fieldSelector=metadata.name%3Dallowed",
      "secret",
      { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "denied" } },
    );
    assert.equal(status, 403);
    assert.equal(await store.get(configMaps, "default", "denied"), undefined);
  } finally {
    await server.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test("Pod eviction consumes the matching disruption budget before deleting the Pod", async () => {
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods");
  const budgets = registry.getByPlural("poddisruptionbudgets", "policy", "v1");
  assert.ok(pods);
  assert.ok(budgets);
  const store = new MemoryObjectStore();
  const transitionTime = "2026-12-20T12:00:00.000Z";
  await store.create(pods, {
    apiVersion: pods.apiVersion,
    kind: pods.kind,
    metadata: { name: "web-0", namespace: "default", labels: { app: "web" } },
    spec: { nodeName: "node-0", terminationGracePeriodSeconds: 0 },
    status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }] },
  });
  await store.create(budgets, {
    apiVersion: budgets.apiVersion,
    kind: budgets.kind,
    metadata: { name: "web", namespace: "default", generation: 1 },
    spec: { minAvailable: 1, selector: { matchLabels: { app: "web" } } },
    status: { observedGeneration: 1, currentHealthy: 1, desiredHealthy: 1, disruptionsAllowed: 1, disruptedPods: {},
      conditions: [{ type: "DisruptionAllowed", status: "False", lastTransitionTime: transitionTime }] },
  });
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "admin-token" });
  await server.listen();
  const nativeServer = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = nativeServer.address();
  assert.ok(address !== null && typeof address !== "string");

  try {
    const status = await post(address.port, "/api/v1/namespaces/default/pods/web-0/eviction", "admin-token", {
      apiVersion: "policy/v1",
      kind: "Eviction",
      metadata: { name: "web-0", namespace: "default" },
    });
    assert.equal(status, 201);
    assert.equal(await store.get(pods, "default", "web-0"), undefined);
    const budget = await store.get(budgets, "default", "web");
    const statusRecord = record(budget?.status);
    assert.equal(statusRecord?.disruptionsAllowed, 0);
    assert.ok(record(statusRecord?.disruptedPods)?.["web-0"]);
    const conditions = statusRecord?.conditions;
    assert.ok(Array.isArray(conditions));
    assert.equal(record(conditions.find((condition) => record(condition)?.type === "DisruptionAllowed"))?.lastTransitionTime,
      transitionTime);
  } finally {
    await server.close();
  }
});

test("Pod eviction preserves the Pod when its disruption budget is exhausted", async () => {
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods");
  const budgets = registry.getByPlural("poddisruptionbudgets", "policy", "v1");
  assert.ok(pods);
  assert.ok(budgets);
  const store = new MemoryObjectStore();
  await store.create(pods, {
    apiVersion: pods.apiVersion,
    kind: pods.kind,
    metadata: { name: "web-0", namespace: "default", labels: { app: "web" } },
    spec: { nodeName: "node-0", terminationGracePeriodSeconds: 0 },
    status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }] },
  });
  await store.create(budgets, {
    apiVersion: budgets.apiVersion,
    kind: budgets.kind,
    metadata: { name: "web", namespace: "default", generation: 1 },
    spec: { minAvailable: 1, selector: { matchLabels: { app: "web" } } },
    status: { observedGeneration: 1, currentHealthy: 1, desiredHealthy: 1, disruptionsAllowed: 0, disruptedPods: {} },
  });
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "admin-token" });
  await server.listen();
  const nativeServer = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = nativeServer.address();
  assert.ok(address !== null && typeof address !== "string");

  try {
    const status = await post(address.port, "/api/v1/namespaces/default/pods/web-0/eviction", "admin-token", {
      apiVersion: "policy/v1",
      kind: "Eviction",
      metadata: { name: "web-0", namespace: "default" },
    });
    assert.equal(status, 429);
    assert.ok(await store.get(pods, "default", "web-0"));
  } finally {
    await server.close();
  }
});

test("Pod eviction handles concurrent status changes and honors client preconditions", async () => {
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods")!;
  class RacingStore extends MemoryObjectStore {
    raced = false;
    constructor(private readonly raceAt: "mark" | "delete") { super(); }
    private async race(resource: ResourceDefinition, namespace: string | undefined, name: string): Promise<void> {
      if (this.raced || resource.kind !== "Pod") return;
      this.raced = true;
      const current = (await super.get(resource, namespace, name))!;
      await super.update(resource, { ...current, status: { ...current.status, message: "concurrent update" } }, current.metadata.resourceVersion);
    }
    override async transact(operations: StoreTransactionOperation[]): Promise<KubernetesObject[]> {
      const operation = operations.find(({ resource, type, object }) => resource.kind === "Pod" && (
        this.raceAt === "delete" ? type === "delete" : type === "update" && Array.isArray(object.status?.conditions) &&
          object.status.conditions.some((condition) => record(condition)?.type === "DisruptionTarget")
      ));
      if (operation !== undefined) {
        await this.race(operation.resource, operation.object.metadata.namespace, operation.object.metadata.name!);
      }
      return super.transact(operations);
    }
  }
  for (const scenario of [
    { race: "mark", phase: "Running", clientVersion: false, expected: 201 },
    { race: "delete", phase: "Running", clientVersion: false, expected: 201 },
    { race: "mark", phase: "Running", clientVersion: true, expected: 409 },
    { race: "mark", phase: "Pending", clientVersion: false, expected: 201 },
  ] as const) {
    const store = new RacingStore(scenario.race);
    const pod = await store.create(pods, {
      apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", uid: "pod-uid" },
      spec: { nodeName: "node", terminationGracePeriodSeconds: 0 }, status: { phase: scenario.phase },
    });
    const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "admin-token" });
    await server.listen();
    const nativeServer = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
    const address = nativeServer.address();
    assert.ok(address !== null && typeof address !== "string");
    try {
      const status = await post(address.port, "/api/v1/namespaces/default/pods/web/eviction", "admin-token", {
        apiVersion: "policy/v1", kind: "Eviction", metadata: { name: "web" },
        ...(scenario.clientVersion ? { deleteOptions: { preconditions: { resourceVersion: pod.metadata.resourceVersion } } } : {}),
      });
      assert.equal(status, scenario.expected);
      assert.equal(store.raced, true, JSON.stringify(scenario));
      assert.equal((await store.get(pods, "default", "web")) === undefined, scenario.expected === 201);
    } finally {
      await server.close();
    }
  }
});

test("patches reapply to concurrent changes while honoring explicit resource versions", async () => {
  const registry = new ResourceRegistry();
  const configMaps = registry.getByPlural("configmaps")!;
  class RacingStore extends MemoryObjectStore {
    raced = false;
    override async transact(operations: StoreTransactionOperation[]): Promise<KubernetesObject[]> {
      const operation = operations.find((entry) => entry.type === "update" && entry.resource.plural === "configmaps");
      if (!this.raced && operation !== undefined) {
        this.raced = true;
        const current = (await super.get(operation.resource, "default", "web"))!;
        await super.update(operation.resource, { ...current, data: { value: "concurrent" } }, current.metadata.resourceVersion);
      }
      return super.transact(operations);
    }
  }
  for (const explicitVersion of [false, true]) {
    const store = new RacingStore();
    const initial = await store.create(configMaps, {
      apiVersion: "v1", kind: "ConfigMap", metadata: {
        name: "web", namespace: "default", uid: "configmap-uid", creationTimestamp: "2026-01-01T00:00:00Z",
      }, data: { value: "initial" },
    });
    const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "admin-token" });
    await server.listen();
    const nativeServer = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
    const address = nativeServer.address();
    assert.ok(address !== null && typeof address !== "string");
    try {
      const response = await sendBody(address.port, "PATCH", "/api/v1/namespaces/default/configmaps/web", "admin-token",
        "application/merge-patch+json", { metadata: { labels: { app: "web" },
          ...(explicitVersion ? { resourceVersion: initial.metadata.resourceVersion } : {}) } });
      assert.equal(response.status, explicitVersion ? 409 : 200, response.body);
      assert.equal(store.raced, true);
      const current = (await store.get(configMaps, "default", "web"))!;
      assert.equal(current.data?.value, "concurrent");
      assert.equal(current.metadata.labels?.app, explicitVersion ? undefined : "web");
    } finally {
      await server.close();
    }
  }
});

test("stale custom resources remain readable after their schema tightens", async () => {
  const registry = new ResourceRegistry();
  const crdResource = registry.getByPlural("customresourcedefinitions", "apiextensions.k8s.io", "v1");
  assert.ok(crdResource);
  const crd: KubernetesObject = {
    apiVersion: crdResource.apiVersion,
    kind: crdResource.kind,
    metadata: { name: "widgets.example.com" },
    spec: {
      group: "example.com",
      scope: "Namespaced",
      names: { plural: "widgets", singular: "widget", kind: "Widget" },
      versions: [{
        name: "v1",
        served: true,
        storage: true,
        schema: { openAPIV3Schema: {
          type: "object",
          properties: {
            spec: {
              type: "object",
              required: ["displayName"],
              properties: { displayName: { type: "string" } },
            },
          },
        } },
      }],
    },
  };
  const [widgetResource] = registry.registerCustomResourceDefinition(crd);
  assert.ok(widgetResource);
  const store = new MemoryObjectStore();
  await store.create(crdResource, crd);
  await store.create(widgetResource, {
    apiVersion: "example.com/v1",
    kind: "Widget",
    metadata: { name: "stale", namespace: "default" },
    spec: {},
  });

  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "admin-token" });
  await server.listen();
  const nativeServer = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = nativeServer.address();
  assert.ok(address !== null && typeof address !== "string");

  try {
    const response = await getJson(address.port, "/apis/example.com/v1/namespaces/default/widgets/stale", "admin-token");
    assert.equal(response.status, 200);
    assert.equal(JSON.parse(response.body).spec.displayName, undefined);
  } finally {
    await server.close();
  }
});

test("graceful Pod deletion reschedules future deadlines and transient delete failures", async (context) => {
  const registry = new ResourceRegistry();
  const resource = registry.getByPlural("pods", "", "v1");
  assert.ok(resource);
  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args); });

  async function run(options: {
    pod?: KubernetesObject;
    deadline?: number;
    error?: unknown;
    shutDownAfterError?: boolean;
  } = {}): Promise<{ scheduled: number[]; deletes: number }> {
    const scheduled: number[] = [];
    let deletes = 0;
    const state = { shuttingDown: false };
    const pod = options.pod ?? {
      apiVersion: "v1", kind: "Pod",
      metadata: { name: "web", namespace: "default", uid: "pod-uid", deletionTimestamp: "2026-12-20T00:00:00.000Z" },
    } satisfies KubernetesObject;
    const server = Object.assign(Object.create(KubeApiServer.prototype) as object, {
      ...state,
      registry: { getByPlural: () => resource },
      store: { async get() { return pod; } },
      podDeletionDeadline: () => options.deadline ?? Date.now(),
      schedulePodDeletion(_current: KubernetesObject, retryDelayMs = 0) { scheduled.push(retryDelayMs); },
      async deleteStoredObject(this: { shuttingDown: boolean }) {
        deletes++;
        if (options.shutDownAfterError) this.shuttingDown = true;
        if (options.error !== undefined) throw options.error;
      },
    }) as unknown as {
      finishPodDeletion(namespace: string, name: string, uid: string, deletionTimestamp: string): Promise<void>;
    };
    await server.finishPodDeletion("default", "web", "pod-uid", "2026-12-20T00:00:00.000Z");
    return { scheduled, deletes };
  }

  assert.deepEqual(await run({ deadline: Date.now() + 60_000 }), { scheduled: [0], deletes: 0 });
  assert.deepEqual(await run({ pod: {
    apiVersion: "v1", kind: "Pod",
    metadata: { name: "web", namespace: "default", uid: "pod-uid", deletionTimestamp: "2026-12-20T00:00:00.000Z", finalizers: ["example.com/cleanup"] },
  } }), { scheduled: [], deletes: 0 });

  assert.deepEqual(await run({ error: new ApiError("NotFound", "already gone") }), { scheduled: [], deletes: 1 });
  assert.deepEqual(await run({ error: new Error("temporary store failure") }), { scheduled: [1_000], deletes: 1 });
  assert.deepEqual(await run({ error: new Error("shutdown race"), shutDownAfterError: true }), { scheduled: [], deletes: 1 });
  assert.equal(errors.length, 1);
  assert.equal(errors[0]?.[0], "graceful Pod deletion could not be completed");
});

test("delete grace validation handles Namespaces, malformed values, and dry runs", async () => {
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods", "", "v1");
  const namespaces = registry.getByPlural("namespaces");
  assert.ok(pods && namespaces);
  const updates: KubernetesObject[] = [];
  let deletes = 0;
  const server = Object.assign(Object.create(KubeApiServer.prototype) as object, {
    store: {
      async update(_resource: ResourceDefinition, object: KubernetesObject) { updates.push(object); return object; },
    },
    async deleteStoredObject() { deletes++; },
    schedulePodDeletion() { throw new Error("dry runs must not schedule Pod deletion"); },
  }) as unknown as {
    requestStoredDeletion(resource: ResourceDefinition, namespace: string | undefined, name: string, current: KubernetesObject,
      options: unknown, policy: "Orphan" | "Foreground" | undefined, dryRun: boolean): Promise<unknown>;
  };

  const namespace = await server.requestStoredDeletion(namespaces, undefined, "demo", {
    apiVersion: "v1", kind: "Namespace", metadata: { name: "demo" }, spec: { finalizers: ["kubernetes"] }, status: "malformed",
  } as unknown as KubernetesObject, {}, undefined, true) as { pending: boolean; object: KubernetesObject };
  assert.equal(namespace.pending, true);
  assert.deepEqual(namespace.object.status, { phase: "Terminating" });
  assert.equal(updates.length, 0);

  await assert.rejects(server.requestStoredDeletion(pods, "default", "web", {
    apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default" },
  }, { gracePeriodSeconds: "soon" }, undefined, true), /gracePeriodSeconds must be an integer/);
  const negativeGrace = await server.requestStoredDeletion(pods, "default", "web", {
    apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default" }, spec: { nodeName: "worker" },
  }, { gracePeriodSeconds: -1 }, undefined, true) as { object: KubernetesObject };
  assert.equal(negativeGrace.object.metadata.deletionGracePeriodSeconds, 1);

  const malformedExistingGrace = await server.requestStoredDeletion(pods, "default", "web", {
    apiVersion: "v1", kind: "Pod",
    metadata: { name: "web", namespace: "default", deletionTimestamp: "2026-12-20T00:00:00.000Z", deletionGracePeriodSeconds: "bad" },
    spec: { nodeName: "worker" }, status: { phase: "Running" },
  } as unknown as KubernetesObject, {}, undefined, true) as { pending: boolean };
  assert.equal(malformedExistingGrace.pending, false);

  const configuredGrace = await server.requestStoredDeletion(pods, "default", "web", {
    apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default" },
    spec: { nodeName: "worker", terminationGracePeriodSeconds: 10 }, status: { phase: "Running" },
  }, {}, undefined, true) as { pending: boolean };
  assert.equal(configuredGrace.pending, false);
  const defaultGrace = await server.requestStoredDeletion(pods, "default", "web", {
    apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default" },
    spec: { nodeName: "worker", terminationGracePeriodSeconds: "malformed" }, status: { phase: "Running" },
  }, {}, undefined, true) as { pending: boolean };
  assert.equal(defaultGrace.pending, false);
  assert.equal(deletes, 0);
});

test("DELETE preserves finalizer policies and rejects invalid propagation options", async () => {
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods")!;
  const store = new MemoryObjectStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "admin-token" });
  await server.listen();
  const address = server.address;
  assert.ok(address);

  const createPod = async (name: string, finalizers: string[] = []) => store.create(pods, {
    apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", finalizers },
    spec: { nodeName: "worker", terminationGracePeriodSeconds: 0 }, status: { phase: "Running" },
  });
  const remove = (name: string, options: unknown = {}) => sendBody(
    address.port, "DELETE", `/api/v1/namespaces/default/pods/${name}`, "admin-token", "application/json", options,
  );

  try {
    await createPod("orphan", [orphanDependentsFinalizer]);
    const orphaned = await remove("orphan");
    assert.equal(orphaned.status, 200, orphaned.body);
    assert.deepEqual(JSON.parse(orphaned.body).metadata.finalizers, [orphanDependentsFinalizer]);

    await createPod("foreground", [foregroundDeletionFinalizer]);
    const foreground = await remove("foreground");
    assert.equal(foreground.status, 200, foreground.body);
    assert.deepEqual(JSON.parse(foreground.body).metadata.finalizers, [foregroundDeletionFinalizer]);

    await createPod("null-policy", [foregroundDeletionFinalizer]);
    const nullPolicy = await remove("null-policy", null);
    assert.equal(nullPolicy.status, 200, nullPolicy.body);
    assert.deepEqual(JSON.parse(nullPolicy.body).metadata.finalizers, [foregroundDeletionFinalizer]);

    await createPod("primitive-options");
    const primitiveOptions = await remove("primitive-options", 42);
    assert.equal(primitiveOptions.status, 400);
    assert.ok(await store.get(pods, "default", "primitive-options"));

    await createPod("explicit-policy", ["example.test/cleanup"]);
    const explicit = await remove("explicit-policy", { propagationPolicy: "Orphan" });
    assert.equal(explicit.status, 200, explicit.body);
    assert.deepEqual(JSON.parse(explicit.body).metadata.finalizers, ["example.test/cleanup", orphanDependentsFinalizer]);

    await createPod("invalid-legacy-option");
    const invalidLegacy = await remove("invalid-legacy-option", { orphanDependents: "true" });
    assert.equal(invalidLegacy.status, 400);
    assert.ok(await store.get(pods, "default", "invalid-legacy-option"));

    await createPod("conflicting-options");
    const conflict = await remove("conflicting-options", { orphanDependents: true, propagationPolicy: "Foreground" });
    assert.equal(conflict.status, 422);
    assert.ok(await store.get(pods, "default", "conflicting-options"));

    await createPod("invalid-policy");
    const invalidPolicy = await remove("invalid-policy", { propagationPolicy: "Unknown" });
    assert.equal(invalidPolicy.status, 422);
    assert.ok(await store.get(pods, "default", "invalid-policy"));

    await createPod("background");
    const background = await remove("background", { orphanDependents: false });
    assert.equal(background.status, 200, background.body);
    assert.equal(await store.get(pods, "default", "background"), undefined);
  } finally {
    await server.close();
    await store.close();
  }
});

test("collection deletion applies selectors and direct or wrapped DeleteOptions", async () => {
  const registry = new ResourceRegistry();
  const configMaps = registry.getByPlural("configmaps")!;
  const store = new MemoryObjectStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "admin-token" });
  await store.create(configMaps, { apiVersion: "v1", kind: "ConfigMap",
    metadata: { name: "selected", namespace: "default", labels: { app: "remove" } } });
  await store.create(configMaps, { apiVersion: "v1", kind: "ConfigMap",
    metadata: { name: "direct", namespace: "default", labels: { app: "remove" } } });
  await store.create(configMaps, { apiVersion: "v1", kind: "ConfigMap",
    metadata: { name: "wrapped", namespace: "default", labels: { app: "remove" } } });
  await server.listen();
  const address = server.address;
  assert.ok(address);
  const collection = `http://127.0.0.1:${address.port}/api/v1/namespaces/default/configmaps`;
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  const remove = async (path: string, body?: unknown) => {
    const response = await fetch(collection + path, body === undefined
      ? { method: "DELETE", headers }
      : { method: "DELETE", headers, body: JSON.stringify(body) });
    return { status: response.status, text: await response.text() };
  };

  try {
    const selected = await remove("?labelSelector=app%3Dremove&propagationPolicy=Background");
    assert.equal(selected.status, 200, selected.text);
    assert.equal(await store.get(configMaps, "default", "selected"), undefined);
    assert.equal(await store.get(configMaps, "default", "direct"), undefined);
    assert.equal(await store.get(configMaps, "default", "wrapped"), undefined);

    await store.create(configMaps, { apiVersion: "v1", kind: "ConfigMap",
      metadata: { name: "direct", namespace: "default" } });
    await store.create(configMaps, { apiVersion: "v1", kind: "ConfigMap",
      metadata: { name: "wrapped", namespace: "default" } });
    const direct = await remove("", { apiVersion: "v1", kind: "DeleteOptions", propagationPolicy: "Background" });
    assert.equal(direct.status, 200, direct.text);
    assert.equal(await store.get(configMaps, "default", "direct"), undefined);
    assert.equal(await store.get(configMaps, "default", "wrapped"), undefined);

    await store.create(configMaps, { apiVersion: "v1", kind: "ConfigMap",
      metadata: { name: "wrapped", namespace: "default" } });
    const wrapped = await remove("", { deleteOptions: { apiVersion: "v1", kind: "DeleteOptions", propagationPolicy: "Background" } });
    assert.equal(wrapped.status, 200, wrapped.text);
    assert.equal(await store.get(configMaps, "default", "wrapped"), undefined);

    await store.create(configMaps, { apiVersion: "v1", kind: "ConfigMap",
      metadata: { name: "primitive", namespace: "default" } });
    const primitive = await remove("", 42);
    assert.equal(primitive.status, 400, primitive.text);
    assert.ok(await store.get(configMaps, "default", "primitive"));
  } finally {
    await server.close();
    await store.close();
  }
});

test("authorization review endpoints reject malformed requests and validate resource attributes", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "admin-token" });
  await server.listen();
  const address = server.address;
  assert.ok(address);
  const create = (resource: string, body: unknown) => sendBody(
    address.port, "POST", `/apis/authorization.k8s.io/v1/${resource}`, "admin-token", "application/json", body,
  );
  try {
    const invalidSelfReview = await create("selfsubjectaccessreviews", {
      apiVersion: "authorization.k8s.io/v2", kind: "SelfSubjectAccessReview",
    });
    assert.equal(invalidSelfReview.status, 400);
    assert.match(invalidSelfReview.body, /SelfSubjectAccessReview/);

    const missingSelfSpec = await create("selfsubjectaccessreviews", {
      apiVersion: "authorization.k8s.io/v1", kind: "SelfSubjectAccessReview",
    });
    assert.equal(missingSelfSpec.status, 422, missingSelfSpec.body);

    const invalidSubjectReview = await create("subjectaccessreviews", {
      apiVersion: "authorization.k8s.io/v1", kind: "OtherReview", spec: { user: "alice" },
    });
    assert.ok(invalidSubjectReview.status >= 400, invalidSubjectReview.body);

    for (const body of [
      { apiVersion: "authorization.k8s.io/v1", kind: "SubjectAccessReview" },
      { apiVersion: "authorization.k8s.io/v1", kind: "SubjectAccessReview", spec: { user: "" } },
      { apiVersion: "authorization.k8s.io/v1", kind: "SubjectAccessReview", spec: { user: "alice", resourceAttributes: { verb: "get" } } },
      { apiVersion: "authorization.k8s.io/v1", kind: "SubjectAccessReview", spec: { user: "alice", resourceAttributes: { resource: "pods" } } },
    ]) {
      const response = await create("subjectaccessreviews", body);
      assert.ok(response.status >= 400, response.body);
    }

    const invalidRulesReview = await create("selfsubjectrulesreviews", {
      apiVersion: "authorization.k8s.io/v1", kind: "OtherReview", spec: { namespace: "default" },
    });
    assert.ok(invalidRulesReview.status >= 400, invalidRulesReview.body);
    const missingRulesNamespace = await create("selfsubjectrulesreviews", {
      apiVersion: "authorization.k8s.io/v1", kind: "SelfSubjectRulesReview", spec: {},
    });
    assert.equal(missingRulesNamespace.status, 400, missingRulesNamespace.body);

    const handlers = server as unknown as {
      createSelfSubjectAccessReview(value: unknown, user: { username: string; groups: string[] }): Promise<unknown>;
      createSubjectAccessReview(value: unknown): Promise<unknown>;
      createSelfSubjectRulesReview(value: unknown, user: { username: string; groups: string[] }): Promise<unknown>;
    };
    const user = { username: "alice", groups: [] };
    await assert.rejects(handlers.createSelfSubjectAccessReview({
      apiVersion: "authorization.k8s.io/v1", kind: "SelfSubjectAccessReview",
    }, user), /spec is required/);
    await assert.rejects(handlers.createSubjectAccessReview({
      apiVersion: "authorization.k8s.io/v1", kind: "OtherReview", spec: { user: "alice" },
    }), /request body must be/);
    await assert.rejects(handlers.createSubjectAccessReview({
      apiVersion: "authorization.k8s.io/v1", kind: "SubjectAccessReview",
    }), /spec is required/);
    await assert.rejects(handlers.createSubjectAccessReview({
      apiVersion: "authorization.k8s.io/v1", kind: "SubjectAccessReview", spec: { user: "" },
    }), /requires a user or group/);
    await assert.rejects(handlers.createSubjectAccessReview({
      apiVersion: "authorization.k8s.io/v1", kind: "SubjectAccessReview",
      spec: { user: "alice", resourceAttributes: { verb: "get" } },
    }), /resourceAttributes.resource is required/);
    await assert.rejects(handlers.createSubjectAccessReview({
      apiVersion: "authorization.k8s.io/v1", kind: "SubjectAccessReview",
      spec: { user: "alice", resourceAttributes: { resource: "pods" } },
    }), /resourceAttributes.verb is required/);
    await assert.rejects(handlers.createSelfSubjectRulesReview({
      apiVersion: "authorization.k8s.io/v1", kind: "OtherReview", spec: { namespace: "default" },
    }, user), /request body must be/);
    await assert.rejects(handlers.createSelfSubjectRulesReview({
      apiVersion: "authorization.k8s.io/v1", kind: "SelfSubjectRulesReview", spec: {},
    }, user), /spec.namespace is required/);

    const validSubresource = await create("subjectaccessreviews", {
      apiVersion: "authorization.k8s.io/v1", kind: "SubjectAccessReview",
      spec: { user: "alice", resourceAttributes: { resource: "pods", subresource: "log", verb: "get" } },
    });
    assert.equal(validSubresource.status, 201, validSubresource.body);
  } finally {
    await server.close();
    await store.close();
  }
});

test("binding and token subresources require namespaced object paths", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "admin-token" });
  Object.assign(server, {
    serviceAccountTokens: {
      async authenticate() { return undefined; },
      async createTokenRequest() { throw new Error("invalid paths must be rejected before token creation"); },
      async close() {},
    },
  });
  const handlers = server as unknown as {
    handlePodBinding(...args: unknown[]): Promise<void>;
    handleResourceSubresource(...args: unknown[]): Promise<boolean>;
  };
  await assert.rejects(handlers.handlePodBinding({}, {}, { subresource: "binding" }, registry.getByPlural("pods")!, false),
    /namespaced Pod path/);
  const serviceAccounts = registry.getByPlural("serviceaccounts");
  assert.ok(serviceAccounts);
  await assert.rejects(handlers.handleResourceSubresource({}, {}, new URL("http://localhost/api/v1/serviceaccounts/demo/token"),
    { name: "demo", subresource: "token" }, serviceAccounts, { username: "alice", groups: [] }, "POST", false, "Ignore", () => {}),
  /namespaced object path/);
  await store.close();
});

test("strategic merge patch is rejected for a stored custom resource", async () => {
  const registry = new ResourceRegistry();
  const crd = {
    apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition",
    metadata: { name: "widgets.example.com" },
    spec: {
      group: "example.com", scope: "Namespaced", names: { plural: "widgets", kind: "Widget" },
      versions: [{ name: "v1", served: true, storage: true,
        schema: { openAPIV3Schema: { type: "object", "x-kubernetes-preserve-unknown-fields": true } } }],
    },
  } satisfies KubernetesObject;
  const [widgetResource] = registry.registerCustomResourceDefinition(crd);
  assert.ok(widgetResource);
  const store = new MemoryObjectStore();
  await store.create(widgetResource, {
    apiVersion: "example.com/v1", kind: "Widget", metadata: { name: "demo", namespace: "default" }, spec: { value: 1 },
  });
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "admin-token" });
  await server.listen();
  const address = server.address;
  assert.ok(address);
  try {
    const response = await sendBody(address.port, "PATCH", "/apis/example.com/v1/namespaces/default/widgets/demo",
      "admin-token", "application/strategic-merge-patch+json", { spec: { value: 2 } });
    assert.equal(response.status, 415, response.body);
    assert.doesNotMatch(response.body, /strategic-merge-patch/);
  } finally {
    await server.close();
    await store.close();
  }
});

test("API server rejects unavailable custom versions, unsupported scales, and mandatory flow-control deletion", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const crd = {
    apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition",
    metadata: { name: "widgets.example.com" },
    spec: {
      group: "example.com", scope: "Namespaced", names: { plural: "widgets", kind: "Widget" },
      versions: [{ name: "v1", served: true, storage: true,
        schema: { openAPIV3Schema: { type: "object", "x-kubernetes-preserve-unknown-fields": true } } }],
    },
  } satisfies KubernetesObject;
  const [widgetResource] = registry.registerCustomResourceDefinition(crd);
  assert.ok(widgetResource);
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "admin-token" }) as unknown as {
    objectsForRequest(...args: unknown[]): Promise<unknown[]>;
    handleScaleSubresource(...args: unknown[]): Promise<void>;
    deleteAdmittedObject(...args: unknown[]): Promise<unknown>;
  };
  const user = { username: "alice", groups: [] };
  try {
    await assert.rejects(server.objectsForRequest([{
      apiVersion: "example.com/v9", kind: "Widget", metadata: { name: "demo", namespace: "default" },
    }], widgetResource, "default"), /unregistered API version/);

    await assert.rejects(server.handleScaleSubresource({}, {}, new URL("http://localhost/api/v1/namespaces/default/pods/demo/scale"),
      { name: "demo", namespace: "default", subresource: "scale" }, registry.getByPlural("pods")!, user, false, "Ignore"),
    /scale subresource not found/);

    const flowSchemas = registry.getByPlural("flowschemas", "flowcontrol.apiserver.k8s.io", "v1");
    assert.ok(flowSchemas);
    await assert.rejects(server.deleteAdmittedObject({}, { name: "exempt" }, flowSchemas, {
      apiVersion: "flowcontrol.apiserver.k8s.io/v1", kind: "FlowSchema", metadata: { name: "exempt" },
    }, {}, undefined, false, user, []), /mandatory FlowSchema exempt cannot be deleted/);
  } finally {
    await store.close();
  }
});

test("strict apply rejects unknown fields for custom resources", async () => {
  const registry = new ResourceRegistry();
  const crd = {
    apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition",
    metadata: { name: "widgets.example.com" },
    spec: {
      group: "example.com", scope: "Namespaced", names: { plural: "widgets", kind: "Widget" },
      versions: [{ name: "v1", served: true, storage: true, schema: { openAPIV3Schema: {
        type: "object", properties: { spec: { type: "object", properties: { displayName: { type: "string" } } } },
      } } }],
    },
  } satisfies KubernetesObject;
  const [widgetResource] = registry.registerCustomResourceDefinition(crd);
  assert.ok(widgetResource);
  const store = new MemoryObjectStore();
  await store.create(widgetResource, {
    apiVersion: "example.com/v1", kind: "Widget", metadata: { name: "demo", namespace: "default" },
    spec: { displayName: "before" },
  });
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "admin-token" });
  await server.listen();
  const address = server.address;
  assert.ok(address);
  try {
    const response = await sendBody(address.port, "PATCH",
      "/apis/example.com/v1/namespaces/default/widgets/demo?fieldManager=coverage&fieldValidation=Strict",
      "admin-token", "application/apply-patch+yaml", {
        apiVersion: "example.com/v1", kind: "Widget", metadata: { name: "demo", namespace: "default" },
        spec: { unexpectedField: "value" },
      });
    assert.equal(response.status, 400, response.body);
    assert.match(response.body, /field not declared in schema/);
  } finally {
    await server.close();
    await store.close();
  }
});
