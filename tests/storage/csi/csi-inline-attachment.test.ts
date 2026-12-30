import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { CsiControllerManager } from "../../../src/cluster/csi-controller-manager.js";
import { csiAttachmentName } from "../../../src/storage/csi-identifiers.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

type Message = Record<string, unknown>;

function unary(handler: (request: Message) => Message) {
  return (request: Message, _metadata: unknown, _options: unknown, callback: (error: Error | null, response: Message) => void) => {
    queueMicrotask(() => {
      try {
        callback(null, handler(request));
      } catch (error) {
        callback(error as Error, {});
      }
    });
    return { cancel() {} };
  };
}

test("CSI attaches inline migrated volumes and skips malformed unnamed Pod volumes", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const driver = "ebs.csi.aws.com";
  const csiNodes = registry.getByPlural("csinodes", "storage.k8s.io", "v1")!;
  const pods = registry.getByPlural("pods", "", "v1")!;
  const attachments = registry.getByPlural("volumeattachments", "storage.k8s.io", "v1")!;
  const publishRequests: Message[] = [];
  const manager = new CsiControllerManager(store, registry, { onError: (error) => assert.fail(String(error)) });
  const internal = manager as unknown as { clients: Map<string, object>; reconcile(signal: AbortSignal): Promise<void> };
  internal.clients.set(driver, {
    controllerGetCapabilities: unary(() => ({ capabilities: [{ rpc: { type: "PUBLISH_READONLY" } }] })),
    controllerPublishVolume: unary((request) => {
      publishRequests.push(request);
      return { publish_context: { device: "disk" } };
    }),
  });

  try {
    await store.create(csiNodes, { apiVersion: "storage.k8s.io/v1", kind: "CSINode", metadata: { name: "worker" },
      spec: { drivers: [{ name: driver, nodeID: "node-1" }] } });
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "legacy", namespace: "ns" },
      spec: { nodeName: "worker", volumes: [
        { name: "disk", awsElasticBlockStore: { volumeID: "aws://us-east-1a/vol-123", readOnly: true } },
        { awsElasticBlockStore: { volumeID: "aws://us-east-1a/vol-ignored" } },
      ] } });

    await internal.reconcile(new AbortController().signal);

    const attachment = await store.get(attachments, undefined, csiAttachmentName("vol-123", driver, "worker"));
    assert.ok(attachment);
    assert.deepEqual(attachment.spec?.source, { inlineVolumeSpec: {
      csi: { driver, readOnly: true, volumeAttributes: { partition: "0" }, volumeHandle: "vol-123" },
      accessModes: ["ReadWriteOnce"],
      volumeMode: "Filesystem",
    } });
    assert.equal(attachment.status?.attached, true);
    assert.equal(publishRequests.length, 1);
    assert.equal(publishRequests[0]?.volume_id, "vol-123");
    assert.equal(publishRequests[0]?.readonly, true);
    assert.equal(publishRequests[0]?.node_id, "node-1");
  } finally {
    await store.close();
  }
});
