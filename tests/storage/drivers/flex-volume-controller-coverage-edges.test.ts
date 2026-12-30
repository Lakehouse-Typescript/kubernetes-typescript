import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { FlexVolumeController } from "../../../src/cluster/flex-volume-controller.js";
import type { FlexVolumeDrivers } from "../../../src/storage/flex-volume.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import type { StoreChange } from "../../../src/storage/object-store.js";

function storeChange(type: StoreChange["type"], object: object, previous?: object): StoreChange {
  return { type, revision: "1", object: object as KubernetesObject, ...(previous === undefined ? {} : { previous: previous as KubernetesObject }) };
}

function controllerWithDrivers(store: MemoryObjectStore, registry: ResourceRegistry, drivers: unknown = { async get() {
  throw new Error("plugin unavailable");
} }): FlexVolumeController {
  return new FlexVolumeController(store, registry, { drivers: drivers as FlexVolumeDrivers, onError() {} });
}

test("FlexVolume controller returns when required resources are absent", async () => {
  const store = new MemoryObjectStore();
  const registry = new ResourceRegistry();
  const incomplete = new Proxy(registry, {
    get(target, property, receiver) {
      if (property === "getByPlural") {
        return (plural: string, group?: string, version?: string) => plural === "nodes"
          ? undefined
          : target.getByPlural(plural, group, version);
      }
      return Reflect.get(target, property, receiver) as unknown;
    },
  });
  try {
    const controller = controllerWithDrivers(store, incomplete);
    await controller.run(new AbortController().signal);
    await controller.reconcile(new AbortController().signal);
  } finally {
    await store.close();
  }
});

test("FlexVolume change filtering covers no-op updates and deleted-node attachments", async () => {
  const store = new MemoryObjectStore();
  const controller = controllerWithDrivers(store, new ResourceRegistry());
  const internal = controller as unknown as {
    active: boolean;
    changed(resource: string, change: StoreChange, signal: AbortSignal): void;
    managedDrivers: Set<string>;
    pendingDetach: Map<string, unknown>;
  };
  const signal = AbortSignal.abort();
  try {
    internal.changed("pods", storeChange("MODIFIED", { metadata: {}, spec: {} }, { metadata: {}, spec: {} }), signal);

    internal.active = true;
    const readyNode = {
      metadata: { name: "node" },
      status: { conditions: [{ type: "Ready", status: "True" }], volumesAttached: [], volumesInUse: [] },
    };
    internal.changed("nodes", storeChange("MODIFIED", readyNode, structuredClone(readyNode)), signal);
    internal.changed("nodes", storeChange("MODIFIED", { metadata: { name: "new-node" }, status: {} }), signal);
    const pod = { metadata: { name: "pod", namespace: "ns" }, spec: { nodeName: "node", volumes: [] }, status: { phase: "Pending" } };
    internal.changed("pods", storeChange("MODIFIED", pod, structuredClone(pod)), signal);
    const claim = { metadata: { name: "claim", namespace: "ns" }, spec: { volumeName: "pv", resources: { requests: { storage: "1Gi" } } } };
    internal.changed("persistentvolumeclaims", storeChange("MODIFIED", claim, structuredClone(claim)), signal);

    internal.managedDrivers.add("example.com/storage");
    const deletedNode = {
      metadata: { name: "gone" },
      status: { volumesAttached: [
        { name: "example.com/storage/pv", devicePath: 4 },
        { name: "no-separator" },
        { name: "example.com/storage/BadName" },
        { name: "../invalid/pv" },
        { name: 7 },
      ] },
    };
    internal.changed("nodes", storeChange("DELETED", deletedNode), signal);
    assert.equal(internal.pendingDetach.size, 1);
    internal.changed("nodes", storeChange("DELETED", { metadata: {}, status: { volumesAttached: [{ name: "example.com/storage/other" }] } }), signal);
    assert.equal(internal.pendingDetach.size, 1);
    await controller.reconcile(signal);
  } finally {
    await store.close();
  }
});

test("FlexVolume reconciliation skips missing claims, volumes, and unusable plugins", async () => {
  const store = new MemoryObjectStore();
  const registry = new ResourceRegistry();
  const nodes = registry.getByPlural("nodes")!;
  const pods = registry.getByPlural("pods")!;
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  const volumes = registry.getByPlural("persistentvolumes")!;
  const unattachedDriver = { async initialize() { return { attach: false }; } };
  const controller = controllerWithDrivers(store, registry, { async get(driver: string) {
    if (driver === "example.com/noattach") return unattachedDriver;
    throw new Error("plugin unavailable");
  } });
  try {
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "node" } });
    const volumeCases = [
      { claim: "plain-claim", volume: "plain", spec: {} },
      { claim: "driver-claim", volume: "no-driver", spec: { flexVolume: {} } },
      { claim: "noattach-claim", volume: "noattach", spec: { flexVolume: { driver: "example.com/noattach" }, accessModes: "invalid" } },
      { claim: "plugin-error-claim", volume: "plugin-error", spec: { flexVolume: { driver: "example.com/missing" } } },
    ];
    for (const item of volumeCases) {
      await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: item.claim, namespace: "ns" },
        spec: { volumeName: item.volume } });
      await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: item.volume }, spec: item.spec });
    }
    await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "missing-volume", namespace: "ns" },
      spec: { volumeName: "absent-volume" } });
    await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim",
      metadata: { name: "app-ephemeral", namespace: "ns", ownerReferences: [] }, spec: { volumeName: "plain" } });
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "app", namespace: "ns", uid: "pod-uid" }, spec: {
      nodeName: "node", volumes: [
        { name: "missing-claim", persistentVolumeClaim: { claimName: "absent" } },
        { name: "missing-volume", persistentVolumeClaim: { claimName: "missing-volume" } },
        ...volumeCases.map((item) => ({ name: item.volume, persistentVolumeClaim: { claimName: item.claim } })),
        { name: "ephemeral", ephemeral: { volumeClaimTemplate: {} } },
      ],
    } });

    await controller.reconcile(new AbortController().signal);
    assert.deepEqual((await store.get(nodes, undefined, "node"))?.status?.volumesAttached ?? [], []);
  } finally {
    await store.close();
  }
});

test("FlexVolume reconciliation preserves single-attach behavior across nodes", async () => {
  const store = new MemoryObjectStore();
  const registry = new ResourceRegistry();
  const nodes = registry.getByPlural("nodes")!;
  const volumes = registry.getByPlural("persistentvolumes")!;
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  const pods = registry.getByPlural("pods")!;
  const driver = {
    async initialize() { return { attach: true }; },
    async volumeName() { return undefined; },
    async call(command: string) {
      assert.equal(command, "attach");
      return undefined;
    },
  };
  const controller = controllerWithDrivers(store, registry, { async get() { return driver; } });
  try {
    for (const name of ["node-a", "node-b"]) {
      await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name }, status: { conditions: [{ type: "Ready", status: "True" }] } });
    }
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv" }, spec: {
      flexVolume: { driver: "example.com/storage", options: {} }, accessModes: ["ReadWriteOnce"],
    } });
    await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "claim", namespace: "ns" }, spec: {
      volumeName: "pv", accessModes: ["ReadWriteOnce"],
    } });
    for (const nodeName of ["node-a", "node-b"]) {
      await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: nodeName, namespace: "ns" }, spec: {
        nodeName, volumes: [{ name: "data", persistentVolumeClaim: { claimName: "claim" } }],
      } });
    }

    await controller.reconcile(new AbortController().signal);
    assert.deepEqual((await store.get(nodes, undefined, "node-a"))?.status?.volumesAttached,
      [{ name: "example.com/storage/pv", devicePath: "" }]);
    assert.deepEqual((await store.get(nodes, undefined, "node-b"))?.status?.volumesAttached ?? [], []);
  } finally {
    await store.close();
  }
});

test("FlexVolume detach waits for unhealthy in-use volumes and honors out-of-service nodes", async () => {
  const store = new MemoryObjectStore();
  const registry = new ResourceRegistry();
  const nodes = registry.getByPlural("nodes")!;
  let now = 1_000;
  const detached: string[] = [];
  const driver = {
    async initialize() { return { attach: true }; },
    async call(command: string, args: string[]) {
      assert.equal(command, "detach");
      detached.push(args[0] ?? "");
      return undefined;
    },
  };
  const controller = new FlexVolumeController(store, registry, {
    drivers: { async get() { return driver; } } as unknown as FlexVolumeDrivers,
    onError() {},
    now: () => now,
  });
  const attachment = { name: "example.com/storage/pv", devicePath: "/dev/example" };
  try {
    await store.create(nodes, {
      apiVersion: "v1", kind: "Node", metadata: { name: "unhealthy" },
      status: { conditions: [{ type: "Ready", status: "False" }], volumesAttached: [attachment], volumesInUse: [attachment.name] },
    });
    await controller.reconcile(new AbortController().signal);
    assert.deepEqual(detached, []);
    now += 360_001;
    await controller.reconcile(new AbortController().signal);
    assert.deepEqual(detached, ["pv"]);

    await store.create(nodes, {
      apiVersion: "v1", kind: "Node", metadata: { name: "out-of-service" },
      spec: { taints: [{ key: "node.kubernetes.io/out-of-service", effect: "NoExecute" }] },
      status: { conditions: [{ type: "Ready", status: "False" }], volumesAttached: [attachment], volumesInUse: [attachment.name] },
    });
    await controller.reconcile(new AbortController().signal);
    assert.deepEqual(detached, ["pv", "pv"]);
  } finally {
    await store.close();
  }
});

test("FlexVolume reconciliation skips malformed attachment names and terminal Pods", async () => {
  const store = new MemoryObjectStore();
  const registry = new ResourceRegistry();
  const nodes = registry.getByPlural("nodes")!;
  const pods = registry.getByPlural("pods")!;
  const controller = controllerWithDrivers(store, registry, { async get(driver: string) {
    if (driver === "example.com/noattach") return { async initialize() { return { attach: false }; } };
    throw new Error("plugin unavailable");
  } });
  try {
    await store.create(nodes, {
      apiVersion: "v1", kind: "Node", metadata: { name: "node" },
      status: { volumesAttached: [
        { name: "not-a-driver" },
        { name: "example.com/storage/BadName" },
        { name: "../invalid/pv" },
        { name: "example.com/storage/pv" },
        { name: "example.com/noattach/pv" },
        { name: 7 },
      ] },
    });
    const pod = (name: string, metadata: Record<string, unknown>, status: Record<string, unknown>): KubernetesObject => ({
      apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "ns", ...metadata },
      spec: { nodeName: "node", volumes: [] }, status,
    });
    for (const item of [
      pod("pending", {}, { phase: "Pending" }),
      pod("succeeded", {}, { phase: "Succeeded" }),
      pod("failed", {}, { phase: "Failed" }),
      pod("deleting-complete", { deletionTimestamp: "now" }, {
        initContainerStatuses: [{ state: { waiting: {} } }],
        containerStatuses: [{ state: { terminated: {} } }],
        ephemeralContainerStatuses: [],
      }),
      pod("deleting-running", { deletionTimestamp: "now" }, { containerStatuses: [{ state: { running: {} } }] }),
    ]) await store.create(pods, item);

    await controller.reconcile(new AbortController().signal);
    assert.equal((await store.list(pods)).items.length, 5);
  } finally {
    await store.close();
  }
});
