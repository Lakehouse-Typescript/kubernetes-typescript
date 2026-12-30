import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { CsiControllerManager } from "../../../src/cluster/csi-controller-manager.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("CSI controller validates timeout, retry and endpoint configuration", async () => {
  const store = new MemoryObjectStore();
  const registry = new ResourceRegistry();
  const create = (options: ConstructorParameters<typeof CsiControllerManager>[2]) =>
    new CsiControllerManager(store, registry, options);

  try {
    for (const requestTimeoutMs of [0, -1, 1.5, Number.MAX_SAFE_INTEGER + 1]) {
      assert.throws(() => create({ requestTimeoutMs }), /request timeout must be a positive integer/);
    }
    for (const retryIntervalMs of [0, -1, 1.5, Number.MAX_SAFE_INTEGER + 1]) {
      assert.throws(() => create({ retryIntervalMs }), /retry interval must be a positive integer/);
    }

    assert.throws(() => create({ endpoints: { " ": "/tmp/csi.sock" } }), /driver names must not be empty/);
    assert.throws(() => create({ endpoints: { driver: "unix://relative.sock" } }), /absolute Unix socket path/);
    assert.throws(() => create({ endpoints: { driver: "127.0.0.1:10000" } }), /Unix socket path/);

    const managers = [
      { manager: create({ endpoints: new Map([["driver-map", "/tmp/csi-map.sock"]]) }), driver: "driver-map", groups: false },
      { manager: create({ endpoints: { "driver-record": "unix:///tmp/csi-record.sock" }, volumeGroupSnapshots: true }),
        driver: "driver-record", groups: true },
    ];
    for (const { manager, driver, groups } of managers) {
      const internal = manager as unknown as {
        clients: Map<string, { close(): void }>;
        groupClients: Map<string, { close(): void }>;
        identityClients: Map<string, { close(): void }>;
      };
      assert.deepEqual([...internal.clients.keys()], [driver]);
      assert.deepEqual([...internal.groupClients.keys()], groups ? [driver] : []);
      assert.deepEqual([...internal.identityClients.keys()], [driver]);
      for (const clients of [internal.clients, internal.groupClients, internal.identityClients]) {
        for (const client of clients.values()) client.close();
      }
    }
  } finally {
    await store.close();
  }
});

test("CSI controller skips incomplete resource registries and closes on an aborted signal", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  let lists = 0;
  const trackedStore = new Proxy(store, {
    get(target, property, receiver) {
      if (property === "list") {
        return (...args: Parameters<MemoryObjectStore["list"]>) => {
          lists++;
          return target.list(...args);
        };
      }
      return Reflect.get(target, property, receiver) as unknown;
    },
  });

  try {
    const incompleteRegistry = {
      getByPlural(plural: string, group?: string, version?: string) {
        if (plural === "nodes" && (group ?? "") === "") return undefined;
        return registry.getByPlural(plural, group, version);
      },
    };
    await new CsiControllerManager(trackedStore, incompleteRegistry).run(new AbortController().signal);
    assert.equal(lists, 0);

    const controller = new AbortController();
    const abortTimer = setTimeout(() => controller.abort(), 25);
    await new CsiControllerManager(trackedStore, registry, { retryIntervalMs: 1 }).run(controller.signal);
    clearTimeout(abortTimer);
    assert.ok(lists > 0);

    const alreadyAborted = new AbortController();
    alreadyAborted.abort();
    await new CsiControllerManager(trackedStore, registry, { retryIntervalMs: 1 }).run(alreadyAborted.signal);
  } finally {
    await store.close();
  }
});

test("CSI reconciliation skips optional APIs that are not installed", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const unavailable = new Set([
    "volumesnapshots.snapshot.storage.k8s.io.v1",
    "volumesnapshotcontents.snapshot.storage.k8s.io.v1",
    "volumeattributesclasses.storage.k8s.io.v1",
    "volumegroupsnapshotcontents.groupsnapshot.storage.k8s.io.v1beta2",
  ]);
  const partialRegistry = new Proxy(registry, {
    get(target, property, receiver) {
      if (property === "getByPlural") {
        return (plural: string, group?: string, version?: string) => {
          if (unavailable.has(`${plural}.${group ?? ""}.${version ?? ""}`)) return undefined;
          return target.getByPlural(plural, group, version);
        };
      }
      return Reflect.get(target, property, receiver) as unknown;
    },
  });
  const manager = new CsiControllerManager(store, partialRegistry, { volumeGroupSnapshots: true }) as unknown as {
    reconcile(signal: AbortSignal): Promise<void>;
  };

  try {
    await manager.reconcile(new AbortController().signal);
  } finally {
    await store.close();
  }
});

test("CSI controller reports reconciliation failures and exits after cancellation", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  let failNextList = true;
  const flakyStore = new Proxy(store, {
    get(target, property, receiver) {
      if (property === "list") {
        return (...args: Parameters<MemoryObjectStore["list"]>) => {
          if (failNextList) {
            failNextList = false;
            return Promise.reject(new Error("temporary store read failure"));
          }
          return target.list(...args);
        };
      }
      return Reflect.get(target, property, receiver) as unknown;
    },
  });
  const controller = new AbortController();
  const errors: unknown[] = [];

  try {
    await new CsiControllerManager(flakyStore, registry, {
      retryIntervalMs: 1,
      onError: (error) => {
        errors.push(error);
        controller.abort();
      },
    }).run(controller.signal);
    assert.equal(errors.length, 1);
    assert.match(String(errors[0]), /temporary store read failure/);
  } finally {
    await store.close();
  }
});
