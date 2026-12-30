import assert from "node:assert/strict";
import test from "node:test";
import { imagesForNodeStatus } from "../../../src/node/node-image-status.js";

interface Image {
  id: string;
  repo_tags: string[];
  repo_digests: string[];
  size: string;
}

function reference(images: Image[], limit: number): Array<{ names: string[]; sizeBytes: number }> {
  const result = images.flatMap((image) => {
    const sizeBytes = Number(image.size);
    if (!Number.isSafeInteger(sizeBytes) || sizeBytes < 0) return [];
    const names = [...new Set([...image.repo_tags].sort().concat([...image.repo_digests].sort()).filter((name) => name !== ""))];
    if (names.length === 0 && image.id !== "") names.push(image.id);
    return names.length === 0 ? [] : [{ names, sizeBytes }];
  }).sort((left, right) => right.sizeBytes - left.sizeBytes || left.names.join("\0").localeCompare(right.names.join("\0")));
  return limit < 0 ? result : result.slice(0, limit);
}

test("bounded image reports match full sorting across sizes, names and ties", () => {
  let seed = 37;
  const random = (): number => ((seed = (seed * 1664525 + 1013904223) >>> 0) / 4294967296);
  const names = ["", "a", "A", "é", "e\u0301", "a\0b", "b", "z:latest"];
  const name = (): string => names[Math.floor(random() * names.length)]!;
  for (let iteration = 0; iteration < 400; iteration++) {
    const images = Array.from({ length: Math.floor(random() * 70) }, (): Image => ({
      id: name(), repo_tags: random() < 0.3 ? [] : [name(), name()],
      repo_digests: random() < 0.5 ? [] : [name()],
      size: random() < 0.1 ? "invalid" : String(Math.floor(random() * 12) - 1),
    }));
    const original = structuredClone(images);
    for (const limit of [-1, 0, 1, 2, 5, 20, 100]) {
      assert.deepEqual(imagesForNodeStatus(images, limit), reference(images, limit));
    }
    assert.deepEqual(images, original);
  }
});

test("smaller images need no name processing once the report is full", () => {
  const images: Image[] = [
    { id: "large", repo_tags: [], repo_digests: [], size: "100" },
    { id: "small", get repo_tags(): string[] { throw new Error("Unexpected name processing"); }, repo_digests: [], size: "1" },
  ];
  assert.deepEqual(imagesForNodeStatus(images, 1), [{ names: ["large"], sizeBytes: 100 }]);
});

test("names are processed only for selected images or size ties", () => {
  const images: Image[] = [
    { id: "first", get repo_tags(): string[] { throw new Error("Unexpected name processing"); }, repo_digests: [], size: "1" },
    { id: "second", repo_tags: ["second:latest"], repo_digests: [], size: "2" },
  ];
  assert.deepEqual(imagesForNodeStatus(images, 1), [{ names: ["second:latest"], sizeBytes: 2 }]);
});
