import assert from "node:assert/strict";
import test from "node:test";
import { IndexIntervals } from "../../src/cluster/index-intervals.js";

test("indexed Job intervals merge, split and intersect across sparse ranges", () => {
  const left = IndexIntervals.parse("0-3,6,8-12,18-25", 22);
  const right = IndexIntervals.parse("2-8,10,19-20", 22);
  assert.equal(left.toString(), "0-3,6,8-12,18-21");
  assert.equal(left.intersectionSize(right), 7);
  const copy = left.clone();
  copy.removeAll(right);
  assert.equal(copy.toString(), "0,1,9,11,12,18,21");
  copy.addAll(right);
  assert.equal(copy.toString(), "0-12,18-21");
  assert.equal(left.toString(), "0-3,6,8-12,18-21");
  assert.equal(left.nextMissing(2, 22), 4);
  assert.equal(left.nextMissing(13, 22), 13);
  assert.equal(left.nextMissing(19, 22), undefined);
  assert.equal(IndexIntervals.parse("bad,5-3,-1,2-999999999999999999999,8,9,10", 10).toString(), "8,9");
  assert.equal(IndexIntervals.parse(undefined, 10).size, 0);
  assert.equal(IndexIntervals.parse("1", 0).size, 0);
});

test("interval operations agree with individual indexes across deterministic sequences", () => {
  const limit = 96;
  let seed = 17;
  const random = (maximum: number) => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return Math.floor(seed / 0x100000000 * maximum);
  };
  for (let iteration = 0; iteration < 80; iteration++) {
    const intervals = IndexIntervals.fromIndexes([]);
    const expected = new Set<number>();
    for (let step = 0; step < 30; step++) {
      const otherIndexes = Array.from({ length: random(20) }, () => random(limit));
      const other = IndexIntervals.fromIndexes(otherIndexes);
      const otherSet = new Set(otherIndexes);
      assert.equal(intervals.intersectionSize(other), [...otherSet].filter((index) => expected.has(index)).length);
      if (random(2) === 0) {
        intervals.addAll(other);
        for (const index of otherSet) expected.add(index);
      } else {
        intervals.removeAll(other);
        for (const index of otherSet) expected.delete(index);
      }
      const index = random(limit);
      intervals.add(index);
      expected.add(index);
      assert.equal(intervals.size, expected.size);
      const roundTrip = IndexIntervals.parse(intervals.toString(), limit);
      const indexes = Array.from({ length: limit }, (_, candidate) => candidate);
      const membership = indexes.map((candidate) => expected.has(candidate));
      assert.deepEqual(indexes.map((candidate) => intervals.has(candidate)), membership);
      assert.deepEqual(indexes.map((candidate) => roundTrip.has(candidate)), membership);
      let missing = index;
      while (expected.has(missing)) missing++;
      assert.equal(intervals.nextMissing(index, limit), missing < limit ? missing : undefined);
    }
  }
});
