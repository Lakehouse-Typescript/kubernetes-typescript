import assert from "node:assert/strict";
import test from "node:test";
import {
  persistentVolumeClaimProtectionFinalizer,
  persistentVolumeProtectionFinalizer,
} from "../../../src/api/finalizers.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { VolumeProtectionController, podUsesClaimForProtection } from "../../../src/cluster/volume-protection-controller.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

test("claim protection respects scheduling and ephemeral claim ownership", () => {
  const pod: KubernetesObject = {
    apiVersion: "v1", kind: "Pod", metadata: { name: "app", namespace: "ns", uid: "pod-uid" },
    spec: { nodeName: "worker", volumes: [
      { name: "data", persistentVolumeClaim: { claimName: "shared" } }, { name: "scratch", ephemeral: {} },
    ] },
  };
  const claim: KubernetesObject = {
    apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "app-scratch", namespace: "ns",
      ownerReferences: [{ apiVersion: "v1", kind: "Pod", name: "app", uid: "pod-uid", controller: true }] },
  };
  assert.equal(podUsesClaimForProtection(pod, claim), true);
  assert.equal(podUsesClaimForProtection(pod, { ...claim, metadata: { ...claim.metadata, ownerReferences: [] } }), false);
  assert.equal(podUsesClaimForProtection({ ...pod, metadata: { ...pod.metadata, deletionTimestamp: "now",
    deletionGracePeriodSeconds: 0 } }, claim), false);
  const shared = { ...claim, metadata: { ...claim.metadata, name: "shared" } };
  assert.equal(podUsesClaimForProtection(pod, shared), true);
  assert.equal(podUsesClaimForProtection({ ...pod, spec: { ...pod.spec, nodeName: "" } }, shared), false);
  assert.equal(podUsesClaimForProtection({ ...pod, metadata: { ...pod.metadata, namespace: "other" } }, shared), false);
});

test("volume protection holds deletions until claims and volumes are safe", { timeout: 20_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test-token" });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } } }).server;
  const base = "http://127.0.0.1:" + native.address().port;
  const stop = new AbortController();
  let controller: Promise<void> | undefined;
  const request = async (path: string, method = "GET", body?: unknown, expected: number[] = [200]) => {
    const response = await fetch(base + path, { method, headers: { authorization: "Bearer test-token",
      "content-type": method === "PATCH" ? "application/merge-patch+json" : "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
    const result = await response.json() as KubernetesObject;
    assert.ok(expected.includes(response.status), method + " " + path + " " + response.status + " " + JSON.stringify(result));
    return result;
  };
  const waitFor = async (check: () => Promise<boolean>) => {
    const deadline = Date.now() + 5_000;
    while (!(await check())) {
      if (Date.now() > deadline) assert.fail("volume protection did not reconcile");
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
  };
  try {
    const ns = "/api/v1/namespaces/ns";
    await request("/api/v1/namespaces", "POST", { apiVersion: "v1", kind: "Namespace", metadata: { name: "ns" } }, [201]);
    const claim = await request(ns + "/persistentvolumeclaims", "POST", { apiVersion: "v1", kind: "PersistentVolumeClaim",
      metadata: { name: "data", finalizers: ["example.com/hold"] },
      spec: { accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } } } }, [201]);
    assert.deepEqual(claim.metadata.finalizers, ["example.com/hold", persistentVolumeClaimProtectionFinalizer]);
    const volume = await request("/api/v1/persistentvolumes", "POST", { apiVersion: "v1", kind: "PersistentVolume",
      metadata: { name: "disk" }, spec: { capacity: { storage: "1Gi" }, accessModes: ["ReadWriteOnce"],
        hostPath: { path: "/tmp/disk" } } }, [201]);
    assert.deepEqual(volume.metadata.finalizers, [persistentVolumeProtectionFinalizer]);
    await request("/api/v1/persistentvolumes/disk/status", "PATCH", { status: { phase: "Bound" } });
    await request(ns + "/pods", "POST", { apiVersion: "v1", kind: "Pod", metadata: { name: "app" },
      spec: { nodeName: "worker", containers: [{ name: "app", image: "app" }],
        volumes: [{ name: "data", persistentVolumeClaim: { claimName: "data" } }] } }, [201]);
    controller = new VolumeProtectionController(server.controllerStore, server.registry,
      (resource, object) => server.updateObjectFromGarbageCollector(resource, object)).run(stop.signal);
    await request(ns + "/persistentvolumeclaims/data", "DELETE", {}, [200, 202]);
    await request("/api/v1/persistentvolumes/disk", "DELETE", {}, [200, 202]);
    const claimResource = server.registry.getByPlural("persistentvolumeclaims", "", "v1")!;
    const volumeResource = server.registry.getByPlural("persistentvolumes", "", "v1")!;
    const claimRead = () => server.controllerStore.get(claimResource, "ns", "data");
    const volumeRead = () => server.controllerStore.get(volumeResource, undefined, "disk");
    assert.ok((await claimRead())?.metadata.finalizers?.includes(persistentVolumeClaimProtectionFinalizer));
    assert.ok((await volumeRead())?.metadata.finalizers?.includes(persistentVolumeProtectionFinalizer));
    await request(ns + "/pods/app", "DELETE", { gracePeriodSeconds: 0 }, [200, 202]);
    await waitFor(async () => {
      const current = await claimRead();
      return current?.metadata.finalizers?.length === 1 && current.metadata.finalizers[0] === "example.com/hold";
    });
    await request(ns + "/persistentvolumeclaims/data", "PATCH", { metadata: { finalizers: [] } });
    await request("/api/v1/persistentvolumes/disk/status", "PATCH", { status: { phase: "Released" } });
    await waitFor(async () => (await volumeRead()) === undefined && (await claimRead()) === undefined);
  } finally {
    stop.abort();
    await controller;
    await server.close();
  }
});
