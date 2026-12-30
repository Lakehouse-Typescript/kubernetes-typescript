import assert from "node:assert/strict";
import test from "node:test";
import { parseFeatureGates, resolveFeatureGates, type FeatureDefinition } from "../../src/config/feature-gates.js";

test("feature gates follow their versioned stages and defaults", () => {
  assert.equal(resolveFeatureGates({ AllAlpha: true, GenericWorkload: true }, "1.36").TaintTolerationComparisonOperators, true);
  const older = resolveFeatureGates({ AllAlpha: true, AllBeta: false, GenericWorkload: true }, "1.36");
  assert.equal(older.TopologyAwareWorkloadScheduling, true);
  assert.equal(older.CompositePodGroup, false);
  const current = resolveFeatureGates({ AllAlpha: true, AllBeta: false, GenericWorkload: true });
  assert.equal(current.CompositePodGroup, true);
  assert.equal(current.GenericWorkload, true);
  assert.equal(resolveFeatureGates({ AllAlpha: false, AllBeta: true }).GenericWorkload, true);
  assert.equal(resolveFeatureGates({ AllAlpha: true, AllBeta: true, CompositePodGroup: false }).CompositePodGroup, false);
  assert.throws(() => resolveFeatureGates({ CompositePodGroup: false }, "1.36"), /unavailable/);
  assert.throws(() => resolveFeatureGates({}, "1.38"), /version/);
});

test("feature gate parsing and dependencies are validated", () => {
  assert.deepEqual({ ...parseFeatureGates("GenericWorkload=true, AllAlpha=0,CompositePodGroup=T") },
    { GenericWorkload: true, AllAlpha: false, CompositePodGroup: true });
  for (const input of ["foo", "foo=yes", "foo=true,", "=true"]) assert.throws(() => parseFeatureGates(input), /invalid/);
  assert.throws(() => resolveFeatureGates({ Unknown: true }), /unrecognized/);
  assert.throws(() => resolveFeatureGates({ TopologyAwareWorkloadScheduling: true }), /requires GenericWorkload/);
  assert.throws(() => resolveFeatureGates({ GenericWorkload: true, CompositePodGroup: true }), /requires TopologyAware/);
  const gates = resolveFeatureGates(parseFeatureGates(
    "GenericWorkload=true,TopologyAwareWorkloadScheduling=true,CompositePodGroup=true",
  ));
  assert.equal(gates.CompositePodGroup, true);
});

test("locked feature defaults and explicit overrides are enforced", () => {
  assert.equal(resolveFeatureGates({}, "1.35").HostnameOverride, true);
  assert.equal(resolveFeatureGates({ HostnameOverride: false }, "1.36").HostnameOverride, false);
  assert.throws(() => resolveFeatureGates({ HostnameOverride: false }, "1.37"), /locked/);
  const definitions: Record<string, FeatureDefinition> = {
    Example: { specs: [
      { version: 35, stage: "Beta", default: false },
      { version: 37, stage: "GA", default: true, locked: true },
    ] },
  };
  assert.equal(resolveFeatureGates({ Example: true }, "1.36", definitions).Example, true);
  assert.equal(resolveFeatureGates({ AllBeta: false }, "1.37", definitions).Example, true);
  assert.throws(() => resolveFeatureGates({ Example: false }, "1.37", definitions), /locked/);
});

test("certificate gates follow their Kubernetes lifecycle and dependencies", () => {
  for (const version of ["1.35", "1.36"]) {
    const gates = resolveFeatureGates({}, version);
    assert.equal(gates.ClusterTrustBundle, false);
    assert.equal(gates.ClusterTrustBundleProjection, false);
    assert.equal(gates.PodCertificateRequest, false);
    const beta = resolveFeatureGates({ AllBeta: true }, version);
    assert.equal(beta.ClusterTrustBundle, true);
    assert.equal(beta.ClusterTrustBundleProjection, true);
    assert.equal(beta.PodCertificateRequest, true);
  }
  const current = resolveFeatureGates();
  assert.equal(current.ClusterTrustBundle, true);
  assert.equal(current.ClusterTrustBundleProjection, true);
  assert.equal(current.PodCertificateRequest, true);
  assert.equal(resolveFeatureGates({ ClusterTrustBundle: false }).ClusterTrustBundleProjection, false);
  assert.throws(() => resolveFeatureGates({ ClusterTrustBundle: false, ClusterTrustBundleProjection: true }), /requires ClusterTrustBundle/);
  assert.equal(resolveFeatureGates({ PodCertificateRequest: false }).PodCertificateRequest, false);
});

test("empty overrides and malformed versions are handled explicitly", () => {
  for (const value of [undefined, "", "  "]) {
    assert.deepEqual({ ...parseFeatureGates(value) }, {});
  }
  assert.deepEqual({ ...parseFeatureGates("Example=true,Example=0") }, { Example: false });
  for (const version of ["", "v1.37", "1.x", "1.34", "1.38", "1.9007199254740992"]) {
    assert.throws(() => resolveFeatureGates({}, version), /feature gate version/);
  }
});

test("unavailable dependencies disable dependent gates through multiple levels", () => {
  const definitions: Record<string, FeatureDefinition> = {
    Parent: { specs: [{ version: 37, stage: "Beta", default: true }], requires: ["Child"] },
    Child: { specs: [{ version: 37, stage: "Beta", default: true }], requires: ["Future"] },
    Future: { specs: [{ version: 38, stage: "Beta", default: true }] },
  };
  const gates = resolveFeatureGates({}, "1.37", definitions);
  assert.deepEqual({ ...gates }, { Parent: false, Child: false, Future: false });
  assert.equal(Object.isFrozen(gates), true);
  assert.throws(() => resolveFeatureGates({ Parent: true }, "1.37", definitions), /Parent requires Child/);
});
