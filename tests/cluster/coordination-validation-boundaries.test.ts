import assert from "node:assert/strict";
import test from "node:test";
import { coordinationCauses, oldestEmulationVersion, validLeaseCandidateName } from "../../src/api/coordination.js";
import type { KubernetesObject } from "../../src/api/types.js";

function candidate(name: unknown, spec: Record<string, unknown> = {}): KubernetesObject {
  return {
    apiVersion: "coordination.k8s.io/v1alpha3",
    kind: "LeaseCandidate",
    metadata: { ...(name === undefined ? {} : { name: name as string }) },
    spec,
  };
}

function fields(object: KubernetesObject, previous?: KubernetesObject): string[] {
  return coordinationCauses(object, previous).map((cause) => cause.field ?? "");
}

test("LeaseCandidate names enforce ConfigMap-key constraints", () => {
  for (const [name, valid] of [
    ["candidate", true], ["candidate.v2_a-1", true], ["", false], [".", false], ["..parent", false],
    ["../parent", false], ["name/with/slashes", false], ["a".repeat(254), false], ["white space", false],
  ] as const) assert.equal(validLeaseCandidateName(name), valid, name);

  assert.deepEqual(fields(candidate("candidate", {
    leaseName: "component-leader", binaryVersion: "1.30.0", emulationVersion: "1.29.0",
    strategy: oldestEmulationVersion,
  })), []);
  assert.deepEqual(fields(candidate(undefined, {
    leaseName: "component-leader", binaryVersion: "1.30.0", emulationVersion: "1.29.0",
    strategy: "example.com/strategy",
  })), ["metadata.name"]);
  assert.ok(fields(candidate("", { leaseName: "component-leader" })).includes("metadata.name"));
  assert.deepEqual(fields(candidate(undefined, { generateName: "generated-" } as unknown as Record<string, unknown>)), [
    "metadata.name", "spec.leaseName", "spec.binaryVersion", "spec.strategy",
  ]);
  const generated = candidate(undefined, { leaseName: "component-leader", binaryVersion: "1.30.0",
    strategy: "example.com/strategy" });
  generated.metadata.generateName = "candidate-";
  assert.deepEqual(fields(generated), []);
  assert.ok(fields(candidate("bad/name", { leaseName: "component-leader" })).includes("metadata.name"));

  const malformedSpec = candidate("candidate") as unknown as { spec: unknown };
  malformedSpec.spec = null;
  assert.ok(fields(malformedSpec as KubernetesObject).includes("spec.leaseName"));
});

test("LeaseCandidate validates required fields, semantic versions, and immutable lease names", () => {
  const invalid = candidate("candidate", {
    leaseName: "",
    binaryVersion: "not-a-version",
    emulationVersion: "also-invalid",
    strategy: "unsupported",
  });
  const previous = candidate("candidate", { leaseName: "original", binaryVersion: "1.0.0" });
  const invalidFields = fields(invalid, previous);
  for (const field of ["spec.leaseName", "spec.binaryVersion", "spec.emulationVersion", "spec.strategy"])
    assert.ok(invalidFields.includes(field), field);

  const missingVersion = fields(candidate("candidate", { leaseName: "component-leader", strategy: "example.com/strategy" }));
  assert.ok(missingVersion.includes("spec.binaryVersion"));

  const olderBinary = candidate("candidate", {
    leaseName: "component-leader", binaryVersion: "1.29.0", emulationVersion: "1.30.0",
    strategy: "example.com/strategy",
  });
  assert.ok(fields(olderBinary).includes("spec.binaryVersion"));
  assert.deepEqual(fields(candidate("candidate", {
    leaseName: "component-leader", binaryVersion: "1.30.0", emulationVersion: "1.29.0",
    strategy: "example.com/strategy",
  })), []);

  const unchangedLease = candidate("candidate", {
    leaseName: "original", binaryVersion: "1.30.0", emulationVersion: "1.29.0", strategy: "example.com/strategy",
  });
  assert.deepEqual(fields(unchangedLease, previous), []);
  const previousWithoutSpec: KubernetesObject = {
    apiVersion: "coordination.k8s.io/v1alpha3", kind: "LeaseCandidate", metadata: { name: "candidate" },
  };
  assert.ok(fields(candidate("candidate", { binaryVersion: "1.30.0", strategy: "example.com/strategy" }), previousWithoutSpec)
    .includes("spec.leaseName"));
  const malformedStrategy = candidate("candidate", {
    leaseName: "component-leader", binaryVersion: "1.30.0", strategy: 1,
  });
  assert.ok(fields(malformedStrategy).includes("spec.strategy"));
});

test("OldestEmulationVersion requires a nonzero supported emulation version", () => {
  for (const emulationVersion of [undefined, "0.0.0"]) {
    const object = candidate("candidate", {
      leaseName: "component-leader", binaryVersion: "1.30.0", strategy: oldestEmulationVersion,
      ...(emulationVersion === undefined ? {} : { emulationVersion }),
    });
    assert.ok(fields(object).includes("spec.emulationVersion"));
  }
  assert.deepEqual(fields(candidate("candidate", {
    leaseName: "component-leader", binaryVersion: "1.30.0", emulationVersion: "0.0.0-alpha.1",
    strategy: oldestEmulationVersion,
  })), []);
});

test("Lease validation checks duration, transition count, preferred holder, and strategy", () => {
  const lease = (spec: Record<string, unknown>): KubernetesObject => ({
    apiVersion: "coordination.k8s.io/v1", kind: "Lease", metadata: { name: "leader" }, spec,
  });
  const invalidFields = fields(lease({
    leaseDurationSeconds: 0, leaseTransitions: -1, preferredHolder: "next-holder",
  }));
  for (const field of ["spec.leaseDurationSeconds", "spec.leaseTransitions", "spec.preferredHolder"])
    assert.ok(invalidFields.includes(field), field);
  assert.ok(fields(lease({ strategy: "bad" })).includes("spec.strategy"));

  assert.deepEqual(fields(lease({
    leaseDurationSeconds: 30, leaseTransitions: 0, preferredHolder: "next-holder", strategy: oldestEmulationVersion,
  })), []);
  assert.deepEqual(fields(lease({ leaseDurationSeconds: "30", leaseTransitions: "0", preferredHolder: "" })), []);
  assert.ok(fields(lease({ strategy: "example.com/strategy" })).length === 0);
});
