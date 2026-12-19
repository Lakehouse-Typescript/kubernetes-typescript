import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm, unlink } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import test from "node:test";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import type { KubernetesObject } from "../src/api/types.js";
import { CsiNodePluginManager } from "../src/node/csi-node-plugins.js";
import { KubernetesApiError, type KubernetesApiClient } from "../src/node/kubernetes-api-client.js";

function definition(path: string, service: string): grpc.ServiceDefinition {
  return protoLoader.loadSync(fileURLToPath(new URL(path, import.meta.url)), { keepCase: true })[service] as grpc.ServiceDefinition;
}

async function waitFor(check: () => boolean): Promise<void> {
  const deadline = Date.now() + 15_000;
  while (!check()) {
    if (Date.now() >= deadline) throw new Error("CSI plugin update timed out");
    await delay(30);
  }
}

test("CSI registration updates the node and CSINode, retries conflicts and removes the driver", async () => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-csi-"));
  const registrationDirectory = join(directory, "registration");
  const registrationPath = join(registrationDirectory, "driver.sock");
  const endpoint = "unix://" + join(directory, "csi.sock");
  await mkdir(registrationDirectory);
  const server = new grpc.Server();
  const notifications: boolean[] = [];
  server.addService(definition("../upstream/v1.37/kubelet-pluginregistration/v1/api.proto", "pluginregistration.Registration"), {
    getInfo: (_call, callback) => callback(null, { type: "CSIPlugin", name: "storage.example.com", endpoint, supported_versions: ["1.0.0"] }),
    notifyRegistrationStatus: (call, callback) => { notifications.push(call.request.plugin_registered as boolean); callback(null, {}); },
  });
  server.addService(definition("../upstream/v1.37/csi/csi.proto", "csi.v1.Identity"), {
    getPluginInfo: (_call, callback) => callback(null, { name: "storage.example.com", vendor_version: "1.0" }),
  });
  server.addService(definition("../upstream/v1.37/csi/csi.proto", "csi.v1.Node"), {
    nodeGetInfo: (_call, callback) => callback(null, { node_id: "node-id", max_volumes_per_node: "12",
      accessible_topology: { segments: { "topology.example.com/zone": "zone-a" } } }),
    nodeGetCapabilities: (_call, callback) => callback(null, { capabilities: [{ rpc: { type: "STAGE_UNSTAGE_VOLUME" } }] }),
  });
  let csiNode: KubernetesObject | undefined;
  const node: KubernetesObject = { apiVersion: "v1", kind: "Node", metadata: { name: "node", resourceVersion: "1", labels: { existing: "yes" } } };
  let creates = 0, topologyPatches = 0;
  const api = {
    get: async (path: string) => {
      if (path === "/api/v1/nodes/node") return node;
      if (path === "/apis/storage.k8s.io/v1/csinodes/node") {
        if (csiNode === undefined) throw new KubernetesApiError(404, "NotFound", "missing");
        return csiNode;
      }
      throw new Error("Unexpected path " + path);
    },
    create: async (_path: string, value: KubernetesObject) => {
      if (++creates === 1) throw new KubernetesApiError(409, "Conflict", "changed");
      csiNode = value;
      return value;
    },
    patch: async (path: string, patch: { metadata?: { labels?: Record<string, string> }; spec?: Record<string, unknown> }) => {
      if (path === "/api/v1/nodes/node") {
        if (++topologyPatches === 1) throw new KubernetesApiError(409, "Conflict", "changed");
        Object.assign(node.metadata, patch.metadata);
        return node;
      }
      if (csiNode === undefined) throw new Error("CSINode is missing");
      csiNode = { ...csiNode, spec: patch.spec };
      return csiNode;
    },
  } as unknown as KubernetesApiClient;
  const manager = new CsiNodePluginManager(api, "node", registrationDirectory);
  try {
    for (const socket of [endpoint, "unix://" + registrationPath]) {
      await new Promise<void>((resolve, reject) => server.bindAsync(socket, grpc.ServerCredentials.createInsecure(),
        (error) => error ? reject(error) : resolve()));
    }
    await manager.start();
    const driver = manager.getDriver("storage.example.com");
    assert.ok(driver);
    assert.equal(driver.info.nodeId, "node-id");
    assert.equal(driver.info.maxVolumesPerNode, 12);
    assert.equal(driver.supports("STAGE_UNSTAGE_VOLUME"), true);
    assert.deepEqual(node.metadata.labels, { existing: "yes", "topology.example.com/zone": "zone-a" });
    assert.deepEqual(csiNode?.spec?.drivers, [{ name: "storage.example.com", nodeID: "node-id",
      topologyKeys: ["topology.example.com/zone"], allocatable: { count: 12 } }]);
    assert.equal(creates, 2);
    assert.equal(topologyPatches, 2);
    assert.deepEqual(notifications, [true]);
    assert.equal((await driver.call<{ node_id: string }>("NodeGetInfo", {})).node_id, "node-id");
    await unlink(registrationPath);
    await waitFor(() => manager.getDriver("storage.example.com") === undefined);
    await waitFor(() => JSON.stringify(csiNode?.spec?.drivers) === "[]");
    await assert.rejects(driver.call("NodeGetInfo", {}), /unavailable/);
  } finally {
    manager.close();
    server.forceShutdown();
    await rm(directory, { recursive: true, force: true });
  }
});
