import assert from "node:assert/strict";
import { request as httpRequest } from "node:http";
import type { IncomingMessage, ServerResponse } from "node:http";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { record } from "../src/api/json.js";
import { ApiError } from "../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { KubeApiServer } from "../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";
import type { StoreTransactionOperation, StoreWatchEvent, WatchOptions, WatchSubscription } from "../src/storage/object-store.js";

class FailingConfigMapWatchStore extends MemoryObjectStore {
  override async watch(options: WatchOptions): Promise<WatchSubscription> {
    const subscription = await super.watch(options);
    if (options.resource.plural !== "configmaps") return subscription;
    return {
      initial: subscription.initial,
      resourceVersion: subscription.resourceVersion,
      events: {
        [Symbol.asyncIterator](): AsyncIterator<StoreWatchEvent> {
          return { next: async () => { throw new Error("synthetic watch stream failure"); } };
        },
      },
      close: () => subscription.close(),
    };
  }
}

function request(port: number, path: string): Promise<number> {
  return new Promise((resolve, reject) => {
    const outgoing = httpRequest({ host: "127.0.0.1", port, path, method: "GET" }, (response) => {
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
    assert.match(unsupportedPatch.body, /this API endpoint accepts/);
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

    const duplicateYaml = await fetch(collection + "/duplicate?fieldValidation=Strict", { method: "PATCH",
      headers: { ...headers, "content-type": "application/apply-patch+yaml" }, body: "data:\n  a: first\n  a: second\n" });
    assert.equal(duplicateYaml.status, 400, await duplicateYaml.clone().text());
    assert.match(await duplicateYaml.text(), /already set in map/);

    const invalidYaml = await fetch(collection + "/duplicate", { method: "PATCH",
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
    assert.ok(outcome.error !== undefined || outcome.status === 400, JSON.stringify(outcome));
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
    assert.equal(missingManager.status, 400);
    assert.match(missingManager.body, /fieldManager/);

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
    assert.equal(invalidManager.status, 400, invalidManager.body);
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

test("API server preflight requests expose allowed headers and keep proxy routes authenticated", async () => {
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
      "access-control-request-method": "GET",
      "access-control-request-headers": "X-Sample, Impersonate-Extra-Team",
    });
    assert.equal(preflight.status, 204);
    assert.match(String(preflight.headers["access-control-allow-headers"]), /impersonate-extra-team/);

    assert.equal((await send("/healthz", "OPTIONS")).status, 204);
    assert.equal((await send("/api/v1/namespaces/default/pods/web/proxy", "OPTIONS")).status, 403);
    const auditedRequest = await send("/healthz", "GET", { "audit-id": "request-audit-id" });
    assert.equal(auditedRequest.status, 200);
    assert.equal(typeof auditedRequest.headers["x-kubernetes-request-id"], "string");
  } finally {
    await server.close();
  }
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

test("API server echoes audit IDs and records audited health requests", async () => {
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
    const watch = await fetch(`${baseUrl}/api/v1/namespaces/default/configmaps?watch=true&timeoutSeconds=1`, {
      headers: { authorization: "Bearer admin-token", "audit-id": "watch-audit-id" },
    });
    assert.equal(watch.status, 200);
    await watch.text();
    await server.close();
    const events = (await readFile(logPath, "utf8")).trim().split("\n").map((line) => JSON.parse(line) as {
      auditID: string; stage: string; sourceIPs?: string[];
      requestObject?: { metadata?: Record<string, unknown> };
      responseObject?: { metadata?: Record<string, unknown> };
    });
    const forwardedEvent = events.find((event) => event.auditID === "request-audit-id");
    const fallbackEvent = events.find((event) => event.auditID === "fallback-audit-id");
    const createEvent = events.find((event) => event.auditID === "create-audit-id" && event.stage === "ResponseComplete");
    const watchEvent = events.find((event) => event.auditID === "watch-audit-id" && event.stage === "ResponseStarted");
    assert.deepEqual(forwardedEvent?.sourceIPs, ["198.51.100.1", "::1", "203.0.113.4", "127.0.0.1"]);
    assert.deepEqual(fallbackEvent?.sourceIPs, ["127.0.0.1"]);
    assert.equal(createEvent?.requestObject?.metadata?.managedFields, undefined);
    assert.equal(createEvent?.responseObject?.metadata?.managedFields, undefined);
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
    status: { observedGeneration: 1, currentHealthy: 1, desiredHealthy: 1, disruptionsAllowed: 1, disruptedPods: {} },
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
    { race: "mark", phase: "Pending", clientVersion: false, expected: 429 },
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
  }, {}, undefined, true) as { pending: boolean; object: KubernetesObject };
  assert.equal(namespace.pending, true);
  assert.deepEqual(namespace.object.status, { phase: "Terminating" });
  assert.equal(updates.length, 0);

  await assert.rejects(server.requestStoredDeletion(pods, "default", "web", {
    apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default" },
  }, { gracePeriodSeconds: "soon" }, undefined, true), /gracePeriodSeconds must be a non-negative integer/);
  await assert.rejects(server.requestStoredDeletion(pods, "default", "web", {
    apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default" },
  }, { gracePeriodSeconds: -1 }, undefined, true), /gracePeriodSeconds must be a non-negative integer/);

  const malformedExistingGrace = await server.requestStoredDeletion(pods, "default", "web", {
    apiVersion: "v1", kind: "Pod",
    metadata: { name: "web", namespace: "default", deletionTimestamp: "2026-12-20T00:00:00.000Z", deletionGracePeriodSeconds: "bad" },
    spec: { nodeName: "worker" }, status: { phase: "Running" },
  }, {}, undefined, true) as { pending: boolean };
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
