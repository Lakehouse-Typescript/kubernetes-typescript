import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { ServiceAccountController } from "../../src/cluster/service-account-controller.js";
import type { ObjectStore } from "../../src/storage/object-store.js";
import type { StoreTransactionOperation } from "../../src/storage/object-store.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";
import { setTimeout as delay } from "node:timers/promises";

function controllerForCreateError(error: unknown): ServiceAccountController {
  const registry = new ResourceRegistry();
  const namespace: KubernetesObject = {
    apiVersion: "v1", kind: "Namespace", metadata: { name: "team" }, status: { phase: "Active" },
  };
  const store = {
    async get(resource: ResourceDefinition): Promise<KubernetesObject | undefined> {
      return resource.plural === "namespaces" ? namespace : undefined;
    },
    async create(resource: ResourceDefinition): Promise<KubernetesObject> {
      assert.equal(resource.plural, "serviceaccounts");
      throw error;
    },
  } as unknown as ObjectStore;
  return new ServiceAccountController(store, registry);
}

test("default service account creation tolerates a concurrent create and reports other failures", async () => {
  await assert.doesNotReject(controllerForCreateError(new ApiError("AlreadyExists", "created concurrently"))
    .ensureDefaultServiceAccount("team"));
  await assert.rejects(controllerForCreateError(new Error("storage unavailable")).ensureDefaultServiceAccount("team"),
    /storage unavailable/);
});

test("service account reconciliation returns when required APIs are unavailable", async () => {
  const store = new MemoryObjectStore();
  const controller = new ServiceAccountController(store, new ResourceRegistry([]));
  try {
    await controller.ensureDefaultServiceAccount("team");
    await controller.run(new AbortController().signal);
  } finally {
    await store.close();
  }
});

test("namespace creation returns while the default service account is being reconciled", { timeout: 15_000 }, async () => {
  let release = (): void => undefined;
  const gate = new Promise<void>((resolve) => { release = resolve; });
  let blocked = false;
  class DelayedAccountStore extends MemoryObjectStore {
    delayAccounts = false;

    override async transact(operations: StoreTransactionOperation[]): Promise<KubernetesObject[]> {
      if (this.delayAccounts && operations.some((operation) => operation.type === "create" &&
          operation.resource.plural === "serviceaccounts" && operation.object.metadata.namespace === "team")) {
        blocked = true;
        await gate;
      }
      return super.transact(operations);
    }
  }
  const store = new DelayedAccountStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, store, bearerToken: "test",
    shutdownGracePeriodMs: 0, shutdownWatchTerminationGracePeriodMs: 0 });
  await server.listen();
  const base = "http://127.0.0.1:" + server.address!.port;
  const post = (path: string, body: unknown) => fetch(base + path, { method: "POST",
    headers: { authorization: "Bearer test", "content-type": "application/json" }, body: JSON.stringify(body),
    signal: AbortSignal.timeout(5_000) });
  const accounts = server.registry.getByPlural("serviceaccounts")!;
  try {
    store.delayAccounts = true;
    const namespace = await post("/api/v1/namespaces", { apiVersion: "v1", kind: "Namespace", metadata: { name: "team" } });
    assert.equal(namespace.status, 201, await namespace.text());
    const startedDeadline = Date.now() + 3_000;
    while (!blocked) {
      assert.ok(Date.now() < startedDeadline, "default account reconciliation did not start");
      await delay(10);
    }
    assert.equal(await store.get(accounts, "team", "default"), undefined);

    const pod = post("/api/v1/namespaces/team/pods", { apiVersion: "v1", kind: "Pod", metadata: { name: "web" },
      spec: { containers: [{ name: "web", image: "example" }] } });
    await delay(120);
    release();
    const response = await pod;
    assert.equal(response.status, 201, await response.text());
    const account = (await store.get(accounts, "team", "default"))!;
    assert.ok(account);
    await store.delete(accounts, "team", "default", account.metadata.resourceVersion);
    const deadline = Date.now() + 3_000;
    while (await store.get(accounts, "team", "default") === undefined) {
      assert.ok(Date.now() < deadline, "default account was not restored");
      await delay(10);
    }
  } finally {
    release();
    await server.close();
    await store.close();
  }
});

test("an external service account controller reconciles existing namespaces", { timeout: 15_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test",
    embeddedServiceAccountController: false, shutdownGracePeriodMs: 0, shutdownWatchTerminationGracePeriodMs: 0 });
  const stop = new AbortController();
  await server.listen();
  const namespaces = server.registry.getByPlural("namespaces")!;
  const accounts = server.registry.getByPlural("serviceaccounts")!;
  let running: Promise<void> | undefined;
  try {
    await server.controllerStore.create(namespaces, { apiVersion: "v1", kind: "Namespace", metadata: { name: "external" } });
    assert.equal(await server.controllerStore.get(accounts, "external", "default"), undefined);
    running = new ServiceAccountController(server.controllerStore, server.registry).run(stop.signal);
    const deadline = Date.now() + 5_000;
    while (await server.controllerStore.get(accounts, "external", "default") === undefined) {
      assert.ok(Date.now() < deadline, "external controller did not create the account");
      await delay(10);
    }
    const namespace = (await server.controllerStore.get(namespaces, undefined, "external"))!;
    await server.controllerStore.delete(namespaces, undefined, "external", namespace.metadata.resourceVersion);
  } finally {
    stop.abort();
    await running;
    await server.close();
    await server.store.close();
  }
});
