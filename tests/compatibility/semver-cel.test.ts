import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { parseAdmissionCondition } from "../../src/server/admission-cel.js";
import { KubernetesSemver } from "../../src/api/kubernetes-semver.js";

test("semantic version parsing matches the Kubernetes normalization rules", () => {
  const fixture = JSON.parse(readFileSync(new URL("../fixtures/semver-v1.37.json", import.meta.url), "utf8")) as {
    cases: Array<[string, boolean, boolean]>;
  };
  for (const [input, strict, normalized] of fixture.cases) {
    assert.equal(KubernetesSemver.parse(input) !== undefined, strict, input);
    assert.equal(KubernetesSemver.parse(input, true) !== undefined, normalized, input);
  }
});

test("Kubernetes semver compares mixed and uneven prerelease identifiers", () => {
  assert.equal(KubernetesSemver.parse("1.2-alpha", true), undefined);
  assert.ok(KubernetesSemver.parse("1.2", true));
  const numeric = KubernetesSemver.parse("1.2.3-1");
  const text = KubernetesSemver.parse("1.2.3-alpha");
  const laterText = KubernetesSemver.parse("1.2.3-beta");
  const shorter = KubernetesSemver.parse("1.2.3-alpha");
  const longer = KubernetesSemver.parse("1.2.3-alpha.1");
  const stable = KubernetesSemver.parse("1.2.3");
  assert.ok(numeric && text && shorter && longer);
  assert.ok(laterText);
  assert.ok(stable);
  assert.equal(numeric.compare(text), -1n);
  assert.equal(text.compare(numeric), 1n);
  assert.equal(laterText.compare(text), 1n);
  assert.equal(numeric.compare(numeric), 0n);
  assert.equal(stable.compare(text), 1n);
  assert.equal(text.compare(stable), -1n);
  assert.equal(shorter.compare(longer), -1n);
  assert.equal(longer.compare(shorter), 1n);
  assert.equal(shorter.compare(shorter), 0n);
});

test("semantic version CEL handles prereleases, build metadata and normalization", async () => {
  const expressions = [
    'semver("1.2.3").major() == 1 && semver("1.2.3").minor() == 2 && semver("1.2.3").patch() == 3',
    'semver("v01.01", true) == semver("1.1.0")',
    'semver("1.2.3-alpha.2").isLessThan(semver("1.2.3-alpha.10"))',
    'semver("1.2.3+one").compareTo(semver("1.2.3+two")) == 0',
    'semver("1.2.3").isGreaterThan(semver("1.2.3-rc.1"))',
    'isSemver("v1.0", true) && !isSemver("v1.0")',
    'quantity("1M").isLessThan(quantity("2M")) && semver("1.0.0").isLessThan(semver("2.0.0"))',
  ];
  for (const expression of expressions) assert.equal(await parseAdmissionCondition(expression)({}), true, expression);
  await assert.rejects(async () => parseAdmissionCondition('semver("v1.0")')({}));
});
