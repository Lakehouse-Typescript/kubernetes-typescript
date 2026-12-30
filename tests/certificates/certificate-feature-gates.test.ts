import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { dropDisabledCertificateProjections } from "../../src/api/certificate-projections.js";
import { normalizeObject, ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import type { CsiNodePluginManager } from "../../src/node/csi-node-plugins.js";
import type { KubernetesApiClient } from "../../src/node/kubernetes-api-client.js";
import { PodVolumeManager } from "../../src/node/pod-volume-manager.js";

function pod(): KubernetesObject {
  return {
    apiVersion: "v1", kind: "Pod", metadata: { name: "pod", namespace: "default" },
    spec: { containers: [{ name: "app", image: "example/image" }], volumes: [{ name: "projected", projected: {
      sources: [
        { clusterTrustBundle: { name: "bundle", path: "trust.pem" } },
        { podCertificate: { signerName: "example.com/signer", keyType: "ED25519", keyPath: "key.pem" } },
        { configMap: { name: "config" } },
      ],
    } }] },
  };
}

function sources(object: KubernetesObject): unknown {
  return ((object.spec!.volumes as { projected: { sources: unknown } }[])[0]!).projected.sources;
}

test("disabled certificate APIs are removed from every served version", () => {
  const registry = new ResourceRegistry(undefined, { clusterTrustBundle: false, podCertificateRequest: false });
  assert.equal(registry.list("certificates.k8s.io").some((resource) =>
    ["ClusterTrustBundle", "PodCertificateRequest"].includes(resource.kind)), false);
  assert.ok(registry.getByKind("CertificateSigningRequest", "certificates.k8s.io"));
  const trustOnly = new ResourceRegistry(undefined, { podCertificateRequest: false });
  assert.ok(trustOnly.getByKind("ClusterTrustBundle", "certificates.k8s.io"));
  assert.equal(trustOnly.getByKind("PodCertificateRequest", "certificates.k8s.io"), undefined);
});

test("disabled projections are dropped from new workloads and preserved when already in use", () => {
  const registry = new ResourceRegistry(undefined, { clusterTrustBundleProjection: false, podCertificateRequest: false });
  const resource = registry.getByKind("Pod")!;
  const normalized = normalizeObject(pod(), resource, "default");
  assert.deepEqual(sources(normalized), [{}, {}, { configMap: { name: "config" } }]);
  const previous = pod(), next = pod();
  dropDisabledCertificateProjections(next, previous, { clusterTrustBundle: false, podCertificate: false });
  assert.deepEqual(sources(next), sources(previous));
  const partial = pod(), previousPartial = pod();
  const oldSources = sources(previousPartial) as Record<string, unknown>[];
  delete oldSources[1]!.podCertificate;
  dropDisabledCertificateProjections(partial, previousPartial, { clusterTrustBundle: false, podCertificate: false });
  assert.deepEqual(sources(partial), [oldSources[0], {}, oldSources[2]]);
  const noVolumes: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "no-volumes" }, spec: { containers: [] } };
  dropDisabledCertificateProjections(noVolumes, undefined, { clusterTrustBundle: false, podCertificate: false });
  assert.deepEqual(noVolumes.spec?.volumes, undefined);
  const ordinaryVolume: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "ordinary-volume" },
    spec: { containers: [], volumes: [{ name: "config", configMap: { name: "settings" } }] } };
  dropDisabledCertificateProjections(ordinaryVolume, undefined, { clusterTrustBundle: false, podCertificate: false });
  assert.deepEqual(ordinaryVolume.spec?.volumes, [{ name: "config", configMap: { name: "settings" } }]);
});

test("nodes use the configured certificate projection gates", async () => {
  const directory = await mkdtemp(join(tmpdir(), "certificate-gates-"));
  const manager = new PodVolumeManager({} as KubernetesApiClient, directory, {} as CsiNodePluginManager, "node");
  manager.configureCertificateProjections({ clusterTrustBundle: false, podCertificate: false });
  try {
    for (const [source, message] of [
      [{ clusterTrustBundle: { name: "bundle", path: "trust.pem" } }, /ClusterTrustBundle projection/],
      [{ podCertificate: { signerName: "example.com/signer", keyType: "ED25519", keyPath: "key.pem" } }, /unimplemented/],
    ] as const) {
      const object = pod();
      object.metadata.uid = "uid";
      object.spec!.volumes = [{ name: "projected", projected: { sources: [source] } }];
      await assert.rejects(manager.prepare(object), message);
    }
  } finally { await rm(directory, { recursive: true, force: true }); }
});
