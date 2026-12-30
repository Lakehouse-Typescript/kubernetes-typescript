import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import type { ObjectStore } from "../../../src/storage/object-store.js";
import { allowsClaimReference } from "../../../src/storage/reference-grant.js";

const group = "gateway.networking.k8s.io";
const grantResource: ResourceDefinition = {
  apiVersion: `${group}/v1`, group, version: "v1", plural: "referencegrants", singularName: "referencegrant",
  kind: "ReferenceGrant", namespaced: true, verbs: ["list"], subresources: [], implementedSubresources: [],
};

function grant(from: unknown, to: unknown, metadata: KubernetesObject["metadata"] = { name: "allow" }): KubernetesObject {
  return { apiVersion: `${group}/v1`, kind: "ReferenceGrant", metadata, spec: { from, to } };
}

async function allows(
  grants: KubernetesObject[],
  options: { sourceNamespace?: string; targetNamespace?: string; targetName?: string; resourceVersion?: "v1" | "v1beta1" | undefined } = {},
): Promise<boolean> {
  const requested: string[] = [];
  const registry = {
    getByPlural: (_plural: string, _group: string, version: string) => {
      requested.push(version);
      return version === options.resourceVersion ? grantResource : undefined;
    },
  } as Pick<ResourceRegistry, "getByPlural">;
  const store = {
    list: async () => ({ revision: "1", items: grants }),
  } as unknown as ObjectStore;
  const result = await allowsClaimReference(store, registry, options.sourceNamespace ?? "source", options.targetNamespace ?? "target",
    options.targetName ?? "claim", "", "PersistentVolumeClaim");
  assert.ok(requested.length <= 2);
  return result;
}

test("claim references allow same-namespace PVCs and select available grant APIs", async () => {
  assert.equal(await allows([], { sourceNamespace: "same", targetNamespace: "same" }), true);
  assert.equal(await allows([], { resourceVersion: undefined }), false);
  assert.equal(await allows([grant([{ kind: "PersistentVolumeClaim", namespace: "source" }], [{ kind: "PersistentVolumeClaim" }])],
    { resourceVersion: "v1" }), true);
  assert.equal(await allows([grant([{ kind: "PersistentVolumeClaim", namespace: "source" }], [{ kind: "PersistentVolumeClaim" }])],
    { resourceVersion: "v1beta1" }), true);
});

test("claim reference grants validate source, target, deletion and optional names", async () => {
  const matchingFrom = [{ kind: "PersistentVolumeClaim", namespace: "source" }];
  const matchingTo = [{ kind: "PersistentVolumeClaim", name: "claim" }];
  const candidates = [
    grant(matchingFrom, matchingTo, { name: "deleted", deletionTimestamp: "2025-01-01T00:00:00Z" }),
    { apiVersion: `${group}/v1`, kind: "ReferenceGrant", metadata: { name: "missing-spec" } },
    grant(null, matchingTo),
    grant([{ group: "other.example", kind: "PersistentVolumeClaim", namespace: "source" }], matchingTo),
    grant([{ kind: "ConfigMap", namespace: "source" }], matchingTo),
    grant([{ kind: "PersistentVolumeClaim", namespace: "other" }], matchingTo),
    grant(matchingFrom, null),
    grant(matchingFrom, [{ group: "other.example", kind: "PersistentVolumeClaim" }]),
    grant(matchingFrom, [{ kind: "ConfigMap" }]),
    grant(matchingFrom, [{ kind: "PersistentVolumeClaim", name: "other" }]),
  ];
  assert.equal(await allows(candidates, { resourceVersion: "v1" }), false);
  assert.equal(await allows([grant(matchingFrom, [{ kind: "PersistentVolumeClaim" }])], { resourceVersion: "v1" }), true);
  assert.equal(await allows([grant(matchingFrom, [{ kind: "PersistentVolumeClaim", name: "" }])], { resourceVersion: "v1" }), true);
  assert.equal(await allows([grant(matchingFrom, matchingTo)], { resourceVersion: "v1" }), true);
});
