import assert from "node:assert/strict";
import test from "node:test";
import { VolumeBindingTimeouts } from "../../../src/scheduler/volume-binding-timeouts.js";

test("volume binding deadlines survive repeated attempts and release cancelled reservations", (context) => {
  context.mock.timers.enable({ apis: ["setTimeout", "Date"], now: 1_000 });
  const expired: Array<[string, string]> = [];
  const timeouts = new VolumeBindingTimeouts((pod, node) => expired.push([pod, node]));
  try {
    timeouts.begin("first", "node-a", 1);
    timeouts.begin("second", "node-b", 2);
    timeouts.begin("cancelled", "node-c", 1);
    context.mock.timers.tick(500);
    timeouts.begin("first", "node-a", 10);
    timeouts.finish("cancelled");
    assert.equal(timeouts.nodeFor("cancelled"), undefined);
    context.mock.timers.tick(500);
    assert.deepEqual(expired, [["first", "node-a"]]);
    timeouts.begin("second", "node-d", 3);
    timeouts.begin("removed", "node-e", 1);
    timeouts.retain(new Set(["second"]));
    context.mock.timers.tick(1_000);
    assert.equal(timeouts.nodeFor("second"), "node-d");
    assert.deepEqual(expired, [["first", "node-a"]]);
    context.mock.timers.tick(2_000);
    assert.deepEqual(expired, [["first", "node-a"], ["second", "node-d"]]);
    timeouts.begin("closed", "node", 1);
    timeouts.close();
    context.mock.timers.tick(1_000);
    assert.equal(timeouts.nodeFor("closed"), undefined);
    assert.equal(expired.length, 2);
  } finally { timeouts.close(); }
});
