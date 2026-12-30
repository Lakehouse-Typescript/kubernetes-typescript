import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { ResourceDefinition } from "../../../src/api/resources.js";
import { NamespaceController } from "../../../src/cluster/namespace-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import { ApiError } from "../../../src/api/errors.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import type { NamespaceRemoteResource, NamespaceResourceClient } from "../../../src/api/namespace-resources.js";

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

test("namespace finalization waits for remote discovery and retries individual deletions", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const namespaces = registry.getByPlural("namespaces")!;
  const remote: NamespaceRemoteResource = { group: "example.com", version: "v1", plural: "widgets", verbs: ["list", "delete"] };
  const widget: KubernetesObject = { apiVersion: "example.com/v1", kind: "Widget", metadata: { name: "one", namespace: "retiring" } };
  let phase: "discovery-failed" | "collection-failed" | "list-failed" | "delete-failed" | "ready" = "discovery-failed";
  let remaining = true, finalized = 0;
  const client: NamespaceResourceClient = {
    async discoverNamespacedResources() {
      if (phase === "discovery-failed") throw new Error("discovery unavailable");
      return { resources: [remote], discoveryErrors: [], parsingErrors: [] };
    },
    async listNamespacedResource() {
      if (phase === "list-failed") throw new Error("remote list unavailable");
      return remaining ? [widget] : [];
    },
    async deleteNamespacedCollection() {
      if (phase === "collection-failed") throw new Error("collection deletion unavailable");
      return false;
    },
    async deleteNamespacedResource() {
      if (phase === "delete-failed") throw new Error("deletion unavailable");
      remaining = false;
    },
  };
  try {
    await store.create(namespaces, { apiVersion: "v1", kind: "Namespace", metadata: { name: "retiring", uid: "namespace-uid",
      deletionTimestamp: new Date().toISOString() }, spec: { finalizers: ["kubernetes"] } });
    const controller = new NamespaceController(store, registry, async () => {}, async () => { finalized += 1; }, { resourceClient: client });
    const reconcile = () => (controller as unknown as {
      reconcile(resource: typeof namespaces, signal: AbortSignal): Promise<void>;
    }).reconcile(namespaces, new AbortController().signal);
    const condition = async (type: string) => {
      const conditions = (await store.get(namespaces, undefined, "retiring"))?.status?.conditions;
      return Array.isArray(conditions) ? conditions.find((entry: { type: string }) => entry.type === type) as { status: string; message: string } : undefined;
    };
    await reconcile();
    assert.equal((await condition("NamespaceDeletionDiscoveryFailure"))?.status, "True");
    assert.equal(finalized, 0);
    phase = "collection-failed";
    await reconcile();
    assert.equal((await condition("NamespaceDeletionContentFailure"))?.status, "True");
    assert.match((await condition("NamespaceDeletionContentFailure"))?.message ?? "", /collection deletion unavailable/);
    phase = "list-failed";
    await reconcile();
    assert.match((await condition("NamespaceDeletionContentFailure"))?.message ?? "", /remote list unavailable/);
    phase = "delete-failed";
    await reconcile();
    assert.equal((await condition("NamespaceDeletionContentFailure"))?.status, "True");
    assert.match((await condition("NamespaceDeletionContentFailure"))?.message ?? "", /deletion unavailable/);
    assert.equal(finalized, 0);
    phase = "ready";
    await reconcile();
    assert.equal(remaining, false);
    assert.equal(finalized, 1);
  } finally { await store.close(); }
});

test("namespace reconciliation handles missing registries, pod list failures, and deletion errors", async () => {
  const emptyRegistry = new ResourceRegistry([]);
  const emptyController = new NamespaceController(new MemoryObjectStore(), emptyRegistry, async () => {}, async () => {});
  await emptyController.run(new AbortController().signal);

  const registry = new ResourceRegistry();
  const namespaces = registry.getByPlural("namespaces")!;
  const pods = registry.getByPlural("pods")!;
  const configMaps = registry.getByPlural("configmaps")!;
  const store = new class extends MemoryObjectStore {
    failPodLists = false;

    override openListSnapshot(...args: Parameters<MemoryObjectStore["openListSnapshot"]>) {
      if (this.failPodLists && args[0].plural === "pods") throw new Error("pod list unavailable");
      return super.openListSnapshot(...args);
    }
  }();
  await store.create(namespaces, {
    apiVersion: "v1", kind: "Namespace", metadata: { name: "retiring", uid: "namespace-uid", deletionTimestamp: new Date().toISOString() },
    spec: { finalizers: ["kubernetes"] },
  });
  await store.create(pods, {
    apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "retiring" },
    spec: { containers: [{ name: "app", image: "example/app" }] },
  });

  const reconcile = (controller: NamespaceController) => (controller as unknown as {
    reconcile(resource: ResourceDefinition, signal: AbortSignal): Promise<void>;
  }).reconcile(namespaces, new AbortController().signal);
  const controller = new NamespaceController(store, registry, async () => {}, async () => {});
  store.failPodLists = true;
  await reconcile(controller);
  let current = await store.get(namespaces, undefined, "retiring");
  assert.match(JSON.stringify(current?.status?.conditions), /failed to list pods/);
  store.failPodLists = false;

  await store.delete(pods, "retiring", "web");
  await store.create(configMaps, {
    apiVersion: "v1", kind: "ConfigMap", metadata: { name: "settings", namespace: "retiring" },
  });
  const deletionController = new NamespaceController(store, registry, async () => { throw "delete unavailable"; }, async () => {});
  await reconcile(deletionController);
  current = await store.get(namespaces, undefined, "retiring");
  assert.match(JSON.stringify(current?.status?.conditions), /delete unavailable/);
  assert.match(JSON.stringify(current?.status?.conditions), /configmaps has 1 resource instances/);
  assert.match(JSON.stringify(current?.status?.conditions), /failed to delete configmaps retiring\/settings/);
  assert.doesNotMatch(JSON.stringify(current?.status?.conditions), /configmaps\./);
  await store.close();
});

test("namespace status updates retry conflicts and preserve transition timestamps", async () => {
  const registry = new ResourceRegistry();
  const namespaces = registry.getByPlural("namespaces")!;
  const store = new class extends MemoryObjectStore {
    conflictsRemaining = 1;

    override async update(resource: ResourceDefinition, object: KubernetesObject, expectedResourceVersion?: string) {
      if (resource.plural === "namespaces" && this.conflictsRemaining > 0) {
        this.conflictsRemaining -= 1;
        throw new ApiError("Conflict", "concurrent namespace update");
      }
      return super.update(resource, object, expectedResourceVersion);
    }
  }();
  await store.create(namespaces, {
    apiVersion: "v1", kind: "Namespace", metadata: { name: "retiring", uid: "namespace-uid", deletionTimestamp: new Date().toISOString() },
    spec: { finalizers: ["kubernetes"] },
  });
  const controller = new NamespaceController(store, registry, async () => {}, async () => {});
  const reconcile = () => (controller as unknown as {
    reconcile(resource: ResourceDefinition, signal: AbortSignal): Promise<void>;
  }).reconcile(namespaces, new AbortController().signal);
  await reconcile();
  const first = await store.get(namespaces, undefined, "retiring");
  const firstConditions = first?.status?.conditions as Array<{ type: string; status: string; lastTransitionTime: string }>;
  const transitionTime = firstConditions.find((condition) => condition.type === "NamespaceDeletionDiscoveryFailure")?.lastTransitionTime;
  assert.equal(store.conflictsRemaining, 0);
  assert.ok(transitionTime);

  await reconcile();
  const second = await store.get(namespaces, undefined, "retiring");
  const secondConditions = second?.status?.conditions as Array<{ type: string; status: string; lastTransitionTime: string }>;
  assert.equal(secondConditions.find((condition) => condition.type === "NamespaceDeletionDiscoveryFailure")?.lastTransitionTime, transitionTime);
  await store.close();
});

test("namespace deletion reports discovery parsing failures and finalizer counts", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const namespaces = registry.getByPlural("namespaces")!;
  let finalized = 0;
  const remote: NamespaceResourceClient = {
    async discoverNamespacedResources() {
      return { resources: [], discoveryErrors: [], parsingErrors: ["legacy API group could not be parsed"] };
    },
    async listNamespacedResource() { return []; },
    async deleteNamespacedCollection() { return false; },
    async deleteNamespacedResource() {},
  };
  await store.create(namespaces, {
    apiVersion: "v1", kind: "Namespace", metadata: {
      name: "retiring", uid: "namespace-uid", deletionTimestamp: new Date().toISOString(),
    }, spec: { finalizers: ["kubernetes"] },
  });
  const controller = new NamespaceController(store, registry, async () => {}, async () => { finalized += 1; }, { resourceClient: remote });
  const reconcile = (controller as unknown as {
    reconcile(resource: ResourceDefinition, signal: AbortSignal): Promise<void>;
  }).reconcile.bind(controller);
  await reconcile(namespaces, new AbortController().signal);
  const current = await store.get(namespaces, undefined, "retiring");
  const conditions = current?.status?.conditions as Array<Record<string, unknown>>;
  assert.equal(conditions.find((condition) => condition.type === "NamespaceDeletionGVParsingFailure")?.status, "True");
  assert.equal(conditions.find((condition) => condition.type === "NamespaceFinalizersRemaining")?.status, "False");
  assert.equal(finalized, 0);
  await store.close();
});

test("namespace finalization estimates Pod grace and keeps Pods with finalizers", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const namespaces = registry.getByPlural("namespaces")!;
  const pods = registry.getByPlural("pods")!;
  const recent = new Date().toISOString();
  const old = new Date(Date.now() - 120_000).toISOString();
  await store.create(namespaces, {
    apiVersion: "v1", kind: "Namespace", metadata: { name: "grace", uid: "grace-uid", deletionTimestamp: recent },
    spec: { finalizers: ["kubernetes"] },
  });
  await store.create(namespaces, {
    apiVersion: "v1", kind: "Namespace", metadata: { name: "expired", uid: "expired-uid", deletionTimestamp: old },
    spec: { finalizers: ["kubernetes"] },
  });
  await store.create(pods, {
    apiVersion: "v1", kind: "Pod", metadata: {
      name: "graceful", namespace: "grace", finalizers: ["example.com/cleanup"],
    }, spec: { terminationGracePeriodSeconds: 2 }, status: { phase: "Running" },
  });
  await store.create(pods, {
    apiVersion: "v1", kind: "Pod", metadata: { name: "finished", namespace: "expired" },
    spec: { terminationGracePeriodSeconds: 30 }, status: { phase: "Succeeded" },
  });
  const controller = new NamespaceController(store, registry, async () => {}, async () => {});
  const internals = controller as unknown as {
    reconcile(resource: ResourceDefinition, signal: AbortSignal): Promise<void>;
    graceTimers: Map<string, ReturnType<typeof setTimeout>>;
  };
  await internals.reconcile(namespaces, new AbortController().signal);
  assert.ok(internals.graceTimers.has("grace"));
  const expired = await store.get(namespaces, undefined, "expired");
  assert.match(JSON.stringify(expired?.status?.conditions), /unexpected pods remaining in namespace expired/);
  const grace = (await store.get(namespaces, undefined, "grace"))!;
  grace.metadata.deletionTimestamp = old;
  await store.update(namespaces, grace, grace.metadata.resourceVersion);
  await internals.reconcile(namespaces, new AbortController().signal);
  // Both still have content, so each waits for its next attempt.
  assert.deepEqual([...internals.graceTimers.keys()].sort(), ["expired", "grace"]);
  const finalizers = (await store.get(namespaces, undefined, "grace"))?.status?.conditions as Array<Record<string, unknown>>;
  assert.equal(finalizers.find((condition) => condition.type === "NamespaceFinalizersRemaining")?.status, "True");
  await store.close();
});

test("namespace reconcile retries failures and handles reporting and deletion races", async () => {
  const registry = new ResourceRegistry();
  const namespaces = registry.getByPlural("namespaces")!;
  const configMaps = registry.getByPlural("configmaps")!;
  const store = new class extends MemoryObjectStore {
    failNextNamespaceList = true;

    override async list(...args: Parameters<MemoryObjectStore["list"]>): ReturnType<MemoryObjectStore["list"]> {
      if (args[0].plural === "namespaces" && this.failNextNamespaceList) {
        this.failNextNamespaceList = false;
        throw new Error("namespace list retry");
      }
      return super.list(...args);
    }
  }();
  await store.create(namespaces, { apiVersion: "v1", kind: "Namespace", metadata: { name: "default", uid: "default" } });
  await store.create(configMaps, { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "settings", namespace: "default" } });
  const errors: unknown[] = [];
  const controller = new NamespaceController(store, registry, async () => {
    throw new ApiError("NotFound", "object already removed");
  }, async () => {}, { onError: (error) => errors.push(error) }) as unknown as {
    requestReconcile(signal: AbortSignal, namespaces: ResourceDefinition): Promise<void>;
    updateNamespaceStatus(resource: ResourceDefinition, candidate: KubernetesObject, conditions: unknown[]): Promise<void>;
    requestDeletion(resource: ResourceDefinition, namespace: string, errors: Set<string>): Promise<void>;
    requestRemoteDeletion(resource: NamespaceRemoteResource, namespace: string, errors: Set<string>): Promise<void>;
    reportError(error: unknown): void;
  };
  try {
    await controller.requestReconcile(new AbortController().signal, namespaces);
    assert.equal(errors.length, 1);
    assert.match(String(errors[0]), /namespace list retry/);

    await controller.updateNamespaceStatus(namespaces, { apiVersion: "v1", kind: "Namespace", metadata: { name: "default" } }, []);
    await controller.updateNamespaceStatus(namespaces, {
      apiVersion: "v1", kind: "Namespace", metadata: { name: "default", uid: "default" },
    }, []);
    const deletionErrors = new Set<string>();
    await controller.requestDeletion(configMaps, "default", deletionErrors);
    assert.equal(deletionErrors.size, 0);
    await controller.requestRemoteDeletion({ group: "example.com", version: "v1", plural: "widgets", verbs: ["list", "delete"] },
      "default", deletionErrors);
    assert.equal(deletionErrors.size, 0);

    const originalError = console.error;
    console.error = () => {};
    try {
      const throwing = new NamespaceController(store, registry, async () => {}, async () => {}, {
        onError: () => { throw new Error("reporting failed"); },
      }) as unknown as { reportError(error: unknown): void };
      throwing.reportError(new Error("reconcile failed"));
    } finally {
      console.error = originalError;
    }
  } finally {
    await store.close();
  }
});

test("namespace resource clients can delete remote collections directly", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const remote: NamespaceResourceClient = {
    async discoverNamespacedResources() { return { resources: [], discoveryErrors: [], parsingErrors: [] }; },
    async listNamespacedResource() { assert.fail("collection deletion should end the request"); },
    async deleteNamespacedCollection() { return true; },
    async deleteNamespacedResource() { assert.fail("collection deletion should skip individual deletion"); },
  };
  const controller = new NamespaceController(store, registry, async () => {}, async () => {}, { resourceClient: remote }) as unknown as {
    requestRemoteDeletion(resource: NamespaceRemoteResource, namespace: string, errors: Set<string>): Promise<void>;
  };
  await controller.requestRemoteDeletion({ group: "example.com", version: "v1", plural: "widgets", verbs: ["delete"] }, "default", new Set());
  await store.close();
});

test("namespace watches clear deleted state and resync cleans up grace timers", { timeout: 10_000 }, async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const namespaces = registry.getByPlural("namespaces")!;
  await store.create(namespaces, { apiVersion: "v1", kind: "Namespace", metadata: { name: "watched", uid: "watched" } });
  const controller = new NamespaceController(store, registry, async () => {}, async () => {}, { resyncIntervalMs: 2 }) as unknown as {
    watchResource(resource: ResourceDefinition, namespaces: ResourceDefinition, signal: AbortSignal, watchInitialState: boolean): Promise<void>;
    run(signal: AbortSignal): Promise<void>;
    graceTimers: Map<string, ReturnType<typeof setTimeout>>;
    deletionObservations: Map<string, { uid: string; deletionTimestamp: string; observedAt: number }>;
  };
  const watchStop = new AbortController();
  const watching = controller.watchResource(namespaces, namespaces, watchStop.signal, true);
  await new Promise<void>((resolve) => setTimeout(resolve, 10));
  controller.graceTimers.set("watched", setTimeout(() => {}, 10_000));
  controller.deletionObservations.set("watched", { uid: "watched", deletionTimestamp: "2026-01-01T00:00:00Z", observedAt: Date.now() });
  const current = (await store.get(namespaces, undefined, "watched"))!;
  await store.delete(namespaces, undefined, "watched", current.metadata.resourceVersion);
  await waitUntil(() => !controller.graceTimers.has("watched") && !controller.deletionObservations.has("watched"));
  watchStop.abort();
  await watching;

  const runStop = new AbortController();
  const running = controller.run(runStop.signal);
  await new Promise<void>((resolve) => setTimeout(resolve, 10));
  controller.graceTimers.set("manual", setTimeout(() => {}, 10_000));
  await new Promise<void>((resolve) => setTimeout(resolve, 5));
  runStop.abort();
  await running;
  assert.equal(controller.graceTimers.size, 0);
  await store.close();
});

test("namespace list failures and persistent status conflicts are reported", async () => {
  const registry = new ResourceRegistry();
  const namespaces = registry.getByPlural("namespaces")!;
  const configMaps = registry.getByPlural("configmaps")!;
  const store = new class extends MemoryObjectStore {
    configMapLists = 0;

    override async openListSnapshot(...args: Parameters<MemoryObjectStore["openListSnapshot"]>): ReturnType<MemoryObjectStore["openListSnapshot"]> {
      if (args[0].plural === "configmaps" && args[1] === "retiring" && ++this.configMapLists === 2) {
        throw new Error("verification list unavailable");
      }
      return super.openListSnapshot(...args);
    }
  }();
  await store.create(namespaces, { apiVersion: "v1", kind: "Namespace", metadata: {
    name: "retiring", uid: "namespace-uid", deletionTimestamp: new Date().toISOString(),
  }, spec: { finalizers: ["kubernetes"] } });
  await store.create(configMaps, { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "settings", namespace: "retiring" } });
  const listController = new NamespaceController(store, registry, async () => {}, async () => {});
  await (listController as unknown as { reconcile(resource: ResourceDefinition, signal: AbortSignal): Promise<void> })
    .reconcile(namespaces, new AbortController().signal);
  const current = await store.get(namespaces, undefined, "retiring");
  assert.match(JSON.stringify(current?.status?.conditions), /failed to list configmaps in namespace retiring/);
  await store.close();

  class ConflictStore extends MemoryObjectStore {
    override async update(...args: Parameters<MemoryObjectStore["update"]>): ReturnType<MemoryObjectStore["update"]> {
      if (args[0].plural === "namespaces") throw new ApiError("Conflict", "namespace changed repeatedly");
      return super.update(...args);
    }
  }
  const conflictStore = new ConflictStore();
  await conflictStore.create(namespaces, { apiVersion: "v1", kind: "Namespace", metadata: {
    name: "retiring", uid: "namespace-uid", deletionTimestamp: new Date().toISOString(),
  }, spec: { finalizers: ["kubernetes"] } });
  const errors: unknown[] = [];
  const conflictController = new NamespaceController(conflictStore, registry, async () => {}, async () => {}, {
    onError: (error) => errors.push(error),
  });
  await (conflictController as unknown as { reconcile(resource: ResourceDefinition, signal: AbortSignal): Promise<void> })
    .reconcile(namespaces, new AbortController().signal);
  assert.deepEqual(errors.map((error) => (error as Error).message), ["namespace changed repeatedly"]);
  await conflictStore.close();
});
