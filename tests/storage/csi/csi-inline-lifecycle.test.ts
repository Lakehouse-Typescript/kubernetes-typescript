import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm, rmdir } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import type { CsiNodePluginManager } from "../../../src/node/csi-node-plugins.js";
import { KubernetesApiError, type KubernetesApiClient } from "../../../src/node/kubernetes-api-client.js";
import { PodVolumeManager } from "../../../src/node/pod-volume-manager.js";

type Message = Record<string, unknown>;
const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "ns", uid: "pod" },
  spec: { serviceAccountName: "app", containers: [{ name: "app" }], volumes: [{ name: "data", csi: {
    driver: "example.csi", readOnly: true, fsType: "ext4", volumeAttributes: { tier: "fast" },
    nodePublishSecretRef: { name: "publish" },
  } }] } };

for (const inSecrets of [false, true]) {
  test(`inline CSI publishes Pod information and caches audience tokens ${inSecrets ? "in secrets" : "in context"}`, async () => {
    const directory = await mkdtemp(join(tmpdir(), "csi-inline-"));
    const requests: Message[] = [], calls: Array<[string, Message]> = [];
    const api = {
      async get(path: string) {
        if (path.includes("/csidrivers/")) return { spec: { volumeLifecycleModes: ["Ephemeral"], podInfoOnMount: true,
          serviceAccountTokenInSecrets: inSecrets, tokenRequests: [{ audience: "storage", expirationSeconds: 600 }, { audience: "other" }] } };
        if (path === "/api/v1/namespaces/ns/secrets/publish") return { data: { key: Buffer.from("sample").toString("base64") } };
        throw new Error("Unexpected request " + path);
      },
      async create(path: string, request: Message) {
        assert.equal(path, "/api/v1/namespaces/ns/serviceaccounts/app/token");
        requests.push(request);
        return { status: { token: "sample-" + requests.length, expirationTimestamp: new Date(Date.now() + 600_000).toISOString() } };
      },
    } as unknown as KubernetesApiClient;
    const driver = { supports: () => false, async call(method: string, request: Message) {
      calls.push([method, request]);
      if (method === "NodePublishVolume") await mkdir(String(request.target_path), { recursive: true });
      if (method === "NodeUnpublishVolume") await rmdir(String(request.target_path));
      return {};
    } };
    const plugins = { getDriver: () => driver } as unknown as CsiNodePluginManager;
    const manager = new PodVolumeManager(api, join(directory, "pods"), plugins, "node");
    try {
      assert.ok((await manager.prepare(pod)).volumes.has("data"));
      await manager.prepare(pod);
      assert.equal(requests.length, 2);
      assert.deepEqual((requests[0]?.spec as Message).boundObjectRef, { apiVersion: "v1", kind: "Pod", name: "web", uid: "pod" });
      assert.deepEqual((requests[0]?.spec as Message).audiences, ["storage"]);
      const publish = calls[0]?.[1], context = publish?.volume_context as Record<string, string>, secrets = publish?.secrets as Record<string, string>;
      assert.equal(publish?.volume_id, "ephemeral-pod-data");
      assert.equal(publish?.readonly, true);
      assert.equal(context["csi.storage.k8s.io/pod.name"], "web");
      assert.equal(context["csi.storage.k8s.io/serviceAccount.name"], "app");
      assert.equal(context["csi.storage.k8s.io/ephemeral"], "true");
      assert.equal(context.tier, "fast");
      assert.equal(secrets.key, "sample");
      const tokenKey = "csi.storage.k8s.io/serviceAccount.tokens";
      assert.equal((inSecrets ? context : secrets)[tokenKey], undefined);
      const tokens = JSON.parse((inSecrets ? secrets : context)[tokenKey]!) as Record<string, { token: string; expirationTimestamp: string }>;
      assert.equal(tokens.storage?.token, "sample-1");
      assert.equal(tokens.other?.token, "sample-2");
      assert.ok(Number.isFinite(Date.parse(tokens.storage!.expirationTimestamp)));
      await manager.cleanupPod("pod");
      assert.deepEqual(calls.map(([method]) => method), ["NodePublishVolume", "NodePublishVolume", "NodeUnpublishVolume"]);
    } finally { await rm(directory, { recursive: true, force: true }); }
  });
}

test("inline CSI reports missing drivers and unsupported lifecycle modes", async () => {
  const directory = await mkdtemp(join(tmpdir(), "csi-inline-errors-"));
  try {
    const api = { async get() { throw new KubernetesApiError(404, "NotFound", "missing"); } } as unknown as KubernetesApiClient;
    const driver = { supports: () => false, async call() { assert.fail("unexpected CSI call"); } };
    const plugins = { getDriver: () => driver } as unknown as CsiNodePluginManager;
    const manager = new PodVolumeManager(api, directory, plugins, "node");
    await assert.rejects(manager.prepare(pod), /does not support ephemeral volumes/);
    const missing = structuredClone(pod);
    missing.spec = { ...missing.spec, volumes: [{ name: "data", csi: {} }] };
    await assert.rejects(manager.prepare(missing), /requires a driver/);
    const unregistered = new PodVolumeManager(api, directory, { getDriver: () => undefined } as unknown as CsiNodePluginManager, "node");
    await assert.rejects(unregistered.prepare(pod), /not registered on node/);
  } finally { await rm(directory, { recursive: true, force: true }); }
});
