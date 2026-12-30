import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { canonicalJson } from "../../../src/api/json.js";
import { controllerPodTemplateHash, controllerRevisionHash, podTemplateHash, podTemplateJson, workloadRevisionData } from "../../../src/cluster/workload-hash.js";

const vectors = JSON.parse(readFileSync(new URL("../../fixtures/workload-hashes.json", import.meta.url), "utf8")) as Array<{
  template: unknown;
  hashes: Record<string, string>;
  encoded: unknown;
  revision: unknown;
  revisionHashes: Record<string, string>;
  watchHashes: Record<string, string>;
}>;

test("Pod template hashes match Kubernetes Go reference vectors", () => {
  for (const { template, hashes, encoded, revision, revisionHashes, watchHashes } of vectors) {
    assert.equal(podTemplateHash(template), hashes.nil, JSON.stringify(template));
    assert.equal(podTemplateHash(template, 0), hashes["0"], JSON.stringify(template));
    assert.equal(podTemplateHash(template, 1), hashes["1"], JSON.stringify(template));
    assert.equal(controllerPodTemplateHash(template), watchHashes.nil);
    assert.equal(controllerPodTemplateHash(template, 0), watchHashes["0"]);
    assert.equal(controllerPodTemplateHash(template, 1), watchHashes["1"]);
    assert.deepEqual(podTemplateJson(template), encoded, JSON.stringify(template));
    const data = workloadRevisionData(template);
    assert.deepEqual(data, revision, JSON.stringify(template));
    assert.equal(canonicalJson(data), JSON.stringify(revision), JSON.stringify(template));
    assert.equal(controllerRevisionHash(data), revisionHashes.nil);
    assert.equal(controllerRevisionHash(data, 0), revisionHashes["0"]);
    assert.equal(controllerRevisionHash(data, 1), revisionHashes["1"]);
  }
});

test("controller hashes retain Go's JSON escaping in managed fields", () => {
  const template = { metadata: { managedFields: [{ fieldsV1: { "f:metadata": { "f:annotations": { "f:<>&": {} } } } }] } };
  assert.equal(controllerPodTemplateHash(template), "5655b9b89d");
  assert.equal(canonicalJson(undefined), "null");
});
