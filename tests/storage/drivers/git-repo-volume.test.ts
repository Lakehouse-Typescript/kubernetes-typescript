import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { gitRepoVolumeWarnings, validateGitRepoVolumeSource } from "../../../src/api/git-repo-volume.js";
import { normalizeObject, ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import type { CsiNodePluginManager } from "../../../src/node/csi-node-plugins.js";
import type { KubernetesApiClient } from "../../../src/node/kubernetes-api-client.js";
import { PodVolumeManager } from "../../../src/node/pod-volume-manager.js";

test("GitRepo volume validation and warnings follow the v1.37 contract", () => {
  const pods = new ResourceRegistry().getByPlural("pods")!;
  const pod = (gitRepo: object) => ({ metadata: { name: "app" }, spec: {
    containers: [{ name: "app", image: "app" }], volumes: [{ name: "data", gitRepo }],
  } });
  const invalid = (field: string) => (error: unknown) => error instanceof ApiError &&
    error.details.causes?.some((cause) => cause.field === field) === true;
  assert.throws(() => normalizeObject(pod({}), pods, "ns"), invalid("spec.volumes[0].gitRepo.repository"));
  for (const directory of ["/repo", "a/../repo", ".."] ) {
    assert.throws(() => normalizeObject(pod({ repository: "example", directory }), pods, "ns"), invalid("spec.volumes[0].gitRepo.directory"));
  }
  const warnings: string[] = [];
  assert.doesNotThrow(() => normalizeObject(pod({ repository: "example", directory: "." }), pods, "ns", { warnings }));
  assert.deepEqual(warnings, ["spec.volumes[0].gitRepo: deprecated in v1.11, and disabled by default in v1.33+"]);
  assert.deepEqual(gitRepoVolumeWarnings({ volumes: [{ name: "data", gitRepo: {} }] }, "spec.template.spec"),
    ["spec.template.spec.volumes[0].gitRepo: deprecated in v1.11, and disabled by default in v1.33+"]);
  const platform = Object.getOwnPropertyDescriptor(process, "platform");
  assert.ok(platform);
  try {
    Object.defineProperty(process, "platform", { ...platform, value: "win32" });
    const causes: Array<{ field?: string }> = [];
    validateGitRepoVolumeSource({ repository: "example", directory: "folder\\..\\repo" }, "spec.volume.gitRepo", causes);
    assert.deepEqual(causes.map((cause) => cause.field), ["spec.volume.gitRepo.directory"]);
  } finally {
    Object.defineProperty(process, "platform", platform);
  }
});

test("The node reports the disabled GitRepo volume driver", async () => {
  const root = await mkdtemp(join(tmpdir(), "git-repo-volume-"));
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "app", namespace: "ns", uid: "pod-uid" },
    spec: { volumes: [{ name: "data", gitRepo: { repository: "example" } }] } };
  const manager = new PodVolumeManager({} as KubernetesApiClient, root, {} as CsiNodePluginManager, "node");
  try { await assert.rejects(manager.prepare(pod), /GitRepoVolumeDriver feature gate/); }
  finally { await rm(root, { recursive: true, force: true }); }
});
