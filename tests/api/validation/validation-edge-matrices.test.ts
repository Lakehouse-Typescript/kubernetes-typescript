import assert from "node:assert/strict";
import test from "node:test";
import { validateProjectedVolumes } from "../../../src/api/projected-volume.js";
import { validateStorageVersionMigration } from "../../../src/api/storage-version-migration.js";
import type { KubernetesObject, StatusCause } from "../../../src/api/types.js";
import { ApiError } from "../../../src/api/errors.js";
import { listWatchOptions } from "../../../src/server/list-watch-options.js";

function hasFields(fields: string[]) {
  return (error: unknown): boolean => error instanceof ApiError &&
    fields.every((field) => error.details.causes?.some((cause) => cause.field === field) === true);
}

test("projected volume validation checks source kinds, paths, and nested values", () => {
  const skipped: StatusCause[] = [];
  validateProjectedVolumes({ volumes: "invalid" }, "spec", skipped);
  assert.deepEqual(skipped, []);

  const causes: StatusCause[] = [];
  validateProjectedVolumes({ volumes: [
    null,
    { projected: { defaultMode: 1_000, sources: "invalid" } },
    { projected: { sources: [
      null,
      { secret: "invalid" },
      { secret: { name: "", items: [
        null,
        { key: "", path: "../escape", mode: 1_000 },
        { key: "first", path: "shared" },
        { key: "second", path: "shared" },
      ] } },
      { secret: { name: "secret" }, configMap: { name: "config" } },
      { configMap: false },
      { configMap: { name: "settings", items: [{ key: "value", path: "shared" }] } },
      { downwardAPI: { items: [{ path: "metadata", fieldRef: { fieldPath: "metadata.name" } }] } },
      { serviceAccountToken: { path: "../../token", expirationSeconds: 599 } },
      { serviceAccountToken: { path: "shared", expirationSeconds: 600 } },
      { serviceAccountToken: { path: "token", expirationSeconds: 2 ** 32 + 1 } },
      { clusterTrustBundle: { path: "shared" } },
      { clusterTrustBundle: { path: "bundle", name: "bundle", signerName: "example.com/signer", labelSelector: {} } },
      { clusterTrustBundle: { path: "signed-bundle", signerName: "example.com/signer" } },
      { podCertificate: { credentialBundlePath: "cert", keyPath: "cert", certificateChainPath: "../chain" } },
      { podCertificate: { credentialBundlePath: "", keyPath: 7, certificateChainPath: "chain" } },
    ] } },
    { projected: { defaultMode: 0o644, sources: [] } },
  ] }, "spec", causes);

  for (const field of [
    "spec.volumes[1].projected.defaultMode",
    "spec.volumes[2].projected.sources[2].secret.name",
    "spec.volumes[2].projected.sources[2].secret.items[1].path",
    "spec.volumes[2].projected.sources[2].secret.items[1].key",
    "spec.volumes[2].projected.sources[2].secret.items[1].mode",
    "spec.volumes[2].projected.sources[2].secret.items[3].path",
    "spec.volumes[2].projected.sources[3]",
    "spec.volumes[2].projected.sources[7].serviceAccountToken.expirationSeconds",
    "spec.volumes[2].projected.sources[9].serviceAccountToken.expirationSeconds",
    "spec.volumes[2].projected.sources[10].clusterTrustBundle",
    "spec.volumes[2].projected.sources[11].clusterTrustBundle.labelSelector",
    "spec.volumes[2].projected.sources[13].podCertificate.keyPath",
    "spec.volumes[2].projected.sources[13].podCertificate.certificateChainPath",
  ]) assert.ok(causes.some((cause) => cause.field === field), field);
});

test("list and watch options accept defaulted and explicit resource versions", () => {
  assert.deepEqual(listWatchOptions(new URLSearchParams(), true), {
    resourceVersion: "", resourceVersionMatch: "NotOlderThan", sendInitialEvents: true, allowBookmarks: false,
  });
  assert.deepEqual(listWatchOptions(new URLSearchParams("resourceVersion=0"), true), {
    resourceVersion: "0", resourceVersionMatch: "NotOlderThan", sendInitialEvents: true, allowBookmarks: false,
  });
  assert.deepEqual(listWatchOptions(new URLSearchParams("sendInitialEvents=false&resourceVersionMatch=NotOlderThan&allowWatchBookmarks=TRUE"), true), {
    resourceVersion: "", resourceVersionMatch: "NotOlderThan", sendInitialEvents: false, allowBookmarks: true,
  });
  assert.deepEqual(listWatchOptions(new URLSearchParams("resourceVersion=12&resourceVersionMatch=Exact&allowWatchBookmarks=0"), false), {
    resourceVersion: "12", resourceVersionMatch: "Exact", sendInitialEvents: undefined, allowBookmarks: false,
  });
  assert.deepEqual(listWatchOptions(new URLSearchParams("resourceVersion=12&resourceVersionMatch=NotOlderThan"), false), {
    resourceVersion: "12", resourceVersionMatch: "NotOlderThan", sendInitialEvents: undefined, allowBookmarks: false,
  });
});

test("list and watch options reject incompatible combinations with field causes", () => {
  assert.throws(() => listWatchOptions(new URLSearchParams("sendInitialEvents=true"), true), hasFields(["resourceVersionMatch"]));
  assert.throws(() => listWatchOptions(new URLSearchParams("resourceVersionMatch=Exact&continue=next"), true),
    hasFields(["resourceVersionMatch"]));
  assert.throws(() => listWatchOptions(new URLSearchParams("sendInitialEvents=0"), false), hasFields(["sendInitialEvents"]));
  assert.throws(() => listWatchOptions(new URLSearchParams("resourceVersion=0&resourceVersionMatch=Exact"), false),
    hasFields(["resourceVersionMatch"]));
  assert.throws(() => listWatchOptions(new URLSearchParams("resourceVersionMatch=unsupported&continue=next"), false),
    hasFields(["resourceVersionMatch"]));
});

test("StorageVersionMigration status validation covers malformed and retained conditions", () => {
  const migration: KubernetesObject = {
    apiVersion: "storagemigration.k8s.io/v1",
    kind: "StorageVersionMigration",
    metadata: { name: "migration" },
    spec: { resource: { group: "example.com", resource: "widgets" } },
  };
  const previous: KubernetesObject = {
    ...migration,
    status: {
      resourceVersion: "12",
      conditions: [{ type: "Succeeded", status: "True" }, { type: "Failed", status: "True" }],
    },
  };
  assert.throws(() => validateStorageVersionMigration({
    ...migration,
    status: {
      resourceVersion: 13,
      conditions: [
        null,
        { type: "", status: "True" },
        { type: "Succeeded", status: "Maybe", reason: "", message: 1, lastTransitionTime: "invalid", observedGeneration: -1 },
        { type: "Succeeded", status: "False", reason: "Done", message: "complete", lastTransitionTime: "2026-01-01T00:00:00Z", observedGeneration: 0 },
        { type: "Failed", status: "False", reason: "Done", message: "complete", lastTransitionTime: "2026-01-01T00:00:00Z" },
      ],
    },
  }, previous, true), hasFields([
    "status.resourceVersion",
    "status.conditions[0].type",
    "status.conditions[1].type",
    "status.conditions[2].status",
    "status.conditions[2].reason",
    "status.conditions[2].message",
    "status.conditions[2].lastTransitionTime",
    "status.conditions[2].observedGeneration",
    "status.conditions[3].type",
    "status.conditions",
  ]));
});
