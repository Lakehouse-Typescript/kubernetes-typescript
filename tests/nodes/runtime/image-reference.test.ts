import assert from "node:assert/strict";
import test from "node:test";
import { parseImageReference } from "../../../src/api/image-reference.js";

test("image references follow normalized registry names and default tags", () => {
  const digest = "sha256:" + "a".repeat(64);
  for (const [input, repository, canonical, image] of [
    ["nginx", "nginx", "docker.io/library/nginx", "nginx:latest"],
    ["team/app:v1", "team/app", "docker.io/team/app", "team/app:v1"],
    ["index.docker.io/nginx", "index.docker.io/nginx", "docker.io/library/nginx", "index.docker.io/nginx:latest"],
    ["localhost:5000/a__b/c--d:Tag_1", "localhost:5000/a__b/c--d", "localhost:5000/a__b/c--d", "localhost:5000/a__b/c--d:Tag_1"],
    ["[::1]:5000/app@" + digest, "[::1]:5000/app", "[::1]:5000/app", "[::1]:5000/app@" + digest],
    ["nginx:stable@" + digest, "nginx", "docker.io/library/nginx", "nginx:stable@" + digest],
    ["REGISTRY/app", "REGISTRY/app", "REGISTRY/app", "REGISTRY/app:latest"],
  ]) {
    const parsed = parseImageReference(input!);
    assert.equal(parsed.repository, repository);
    assert.equal(parsed.canonicalRepository, canonical);
    assert.equal(parsed.image, image);
  }
});

test("invalid image references are rejected", () => {
  for (const image of ["", " nginx", "nginx ", "https://registry/app", "Uppercase", "team/App",
    "app:", "app::tag", "app:" + "a".repeat(129), "app@sha256:abc", "app@sha256:" + "A".repeat(64),
    "app@" + "sha256:" + "a".repeat(64) + "@extra", "a//b", "a/../b", "a___b", "a".repeat(64), "a".repeat(256)]) {
    assert.throws(() => parseImageReference(image), /Invalid image reference/, image);
  }
});
