import assert from "node:assert/strict";
import test from "node:test";
import { buildVersionInfo } from "../../src/config/build-info.js";

test("version information supports build metadata and an unversioned source tree", () => {
  const defaultInfo = buildVersionInfo({});
  assert.equal(defaultInfo.gitCommit, "0".repeat(40));
  assert.equal(defaultInfo.gitTreeState, "unknown");
  const commit = "a1".repeat(20);
  const info = buildVersionInfo({ KUBERNETES_GIT_COMMIT: commit, KUBERNETES_GIT_TREE_STATE: "dirty",
    KUBERNETES_BUILD_DATE: "2026-12-15T00:00:00Z" });
  assert.equal(info.gitCommit, commit);
  assert.equal(info.gitTreeState, "dirty");
  assert.equal(info.buildDate, "2026-12-15T00:00:00Z");
  assert.throws(() => buildVersionInfo({ KUBERNETES_GIT_COMMIT: "invalid" }), /GIT_COMMIT/);
  assert.throws(() => buildVersionInfo({ KUBERNETES_GIT_TREE_STATE: "invalid" }), /TREE_STATE/);
  assert.throws(() => buildVersionInfo({ KUBERNETES_BUILD_DATE: "invalid" }), /BUILD_DATE/);
});

test("version information preserves an unrecognized host architecture", () => {
  const descriptor = Object.getOwnPropertyDescriptor(process, "arch");
  assert.ok(descriptor);
  try {
    Object.defineProperty(process, "arch", { ...descriptor, value: "mips64" });
    assert.equal(buildVersionInfo({}).platform, process.platform + "/mips64");
  } finally {
    Object.defineProperty(process, "arch", descriptor);
  }
});
