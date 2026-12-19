import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../src/api/resources.js";
import { NamespaceController } from "../src/cluster/namespace-controller.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";
import { ApiError } from "../src/api/errors.js";
import { KubeApiServer } from "../src/server/kube-api-server.js";

async function waitUntil(predicate: () => boolean | Promise<boolean>): Promise<void> {
  const deadline = Date.now() + 1_500;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  assert.fail("condition was not met before timeout");
}

test("controllers cannot recreate content in a terminating namespace", { timeout: 15_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test" });
  await server.listen();
  const namespaces = server.registry.getByPlural("namespaces");
  const configMaps = server.registry.getByPlural("configmaps");
  const native = (server as unknown as { server: { address(): { port: number } } }).server;
  assert.ok(namespaces);
  assert.ok(configMaps);
  try {
    const namespace = await server.controllerStore.create(namespaces, {
      apiVersion: "v1", kind: "Namespace", metadata: { name: "retiring" },
    });
    const content = { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "config", namespace: "retiring" } };
    await server.controllerStore.create(configMaps, content);
    const terminating = structuredClone(namespace);
    terminating.metadata.deletionTimestamp = new Date().toISOString();
    terminating.status = { ...terminating.status, phase: "Terminating" };
    await server.controllerStore.update(namespaces, terminating, namespace.metadata.resourceVersion);
    const forbidden = (error: unknown) => error instanceof ApiError && error.reason === "Forbidden" &&
      error.details.causes?.some((cause) => cause.reason === "NamespaceTerminating" && cause.field === "metadata.namespace") === true;
    await assert.rejects(server.controllerStore.create(configMaps, content), forbidden);
    await assert.rejects(server.controllerStore.transact([{ type: "create", resource: configMaps, object: content }]), forbidden);
    const response = await fetch(`http://127.0.0.1:${native.address().port}/api/v1/namespaces/retiring/configmaps`, {
      method: "POST", headers: { authorization: "Bearer test", "content-type": "application/json" }, body: JSON.stringify(content),
    });
    assert.equal(response.status, 403);
    const status = await response.json() as { details?: { causes?: unknown[] } };
    assert.deepEqual(status.details?.causes, [{ reason: "NamespaceTerminating", message: "namespace retiring is being terminated", field: "metadata.namespace" }]);
  } finally {
    await server.close();
  }
});

test("namespace finalization resumes at its grace deadline without periodic full scans", async () => {
  const registry = new ResourceRegistry();
  const namespaces = registry.getByPlural("namespaces");
  const pods = registry.getByPlural("pods");
  assert.ok(namespaces);
  assert.ok(pods);

  const store = new class extends MemoryObjectStore {
    namespaceListCalls = 0;

    override list(resource: typeof namespaces, namespace?: string) {
      if (resource.plural === "namespaces") this.namespaceListCalls += 1;
      return super.list(resource, namespace);
    }
  }();
  const deletionTimestamp = new Date().toISOString();
  await store.create(namespaces, {
    apiVersion: namespaces.apiVersion,
    kind: namespaces.kind,
    metadata: { name: "retiring", uid: "namespace-uid", deletionTimestamp },
    spec: { finalizers: ["kubernetes"] },
  });
  await store.create(pods, {
    apiVersion: pods.apiVersion,
    kind: pods.kind,
    metadata: { name: "web", namespace: "retiring" },
    spec: { containers: [{ name: "app", image: "example/app" }] },
  });

  let wasFinalized = false;
  let resolveFinalized = (): void => undefined;
  const finalized = new Promise<void>((resolve) => { resolveFinalized = resolve; });
  const controller = new NamespaceController(
    store,
    registry,
    async (resource, object) => {
      const name = object.metadata.name;
      if (typeof name !== "string") return;
      await store.delete(resource, object.metadata.namespace, name);
    },
    async () => {
      wasFinalized = true;
      resolveFinalized();
    },
    { deletionGracePeriodMs: 150, resyncIntervalMs: 30_000 },
  );
  const abortController = new AbortController();
  const running = controller.run(abortController.signal);
  try {
    await waitUntil(() => store.namespaceListCalls > 0);
    assert.ok(await store.get(pods, "retiring", "web"));
    await waitUntil(() => wasFinalized);
    await finalized;
    assert.equal(await store.get(pods, "retiring", "web"), undefined);
  } finally {
    abortController.abort();
    await running;
  }
});
