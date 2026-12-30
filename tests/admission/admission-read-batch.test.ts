import assert from "node:assert/strict";
import test from "node:test";
import { AdmissionReadBatch } from "../../src/cluster/admission-read-batch.js";

test("admission shares queued policy reads and starts a fresh read after dispatch", async () => {
  const batch = new AdmissionReadBatch<number>();
  let calls = 0;
  const load = async () => ++calls;
  const first = batch.read("a", load);
  assert.equal(batch.read("a", load), first);
  const other = batch.read("b", load);
  await new Promise<void>((resolve) => setImmediate(resolve));
  const later = batch.read("a", load);
  assert.deepEqual(await Promise.all([first, other, later]), [1, 2, 3]);
  await assert.rejects(batch.read("a", async () => { throw new Error("offline"); }), /offline/);
  assert.equal(await batch.read("a", load), 4);
});
