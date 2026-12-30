import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import type { ServerResponse } from "node:http";
import test from "node:test";
import { writeWatchChunk } from "../../../src/server/watch-response.js";

class BufferedResponse extends EventEmitter {
  writableEnded = false;
  destroyed = false;
  destroyOnWrite = false;
  write(): boolean {
    if (this.destroyOnWrite) this.destroyed = true;
    return false;
  }
}

test("watch writes wait for the response to drain", async () => {
  const response = new BufferedResponse();
  const controller = new AbortController();
  let completed = false;
  const pending = writeWatchChunk(response as unknown as ServerResponse, "event", controller.signal).then((result) => {
    completed = true;
    return result;
  });
  await Promise.resolve();
  assert.equal(completed, false);
  response.emit("drain");
  assert.equal(await pending, true);
  assert.equal(response.listenerCount("close"), 0);
});

test("closing or aborting a watch releases a blocked write", async () => {
  for (const action of ["close", "abort"]) {
    const response = new BufferedResponse();
    const controller = new AbortController();
    const pending = writeWatchChunk(response as unknown as ServerResponse, "event", controller.signal);
    if (action === "close") response.emit("close");
    else controller.abort();
    assert.equal(await pending, false);
    assert.equal(response.listenerCount("drain"), 0);
  }
});

test("watch writes stop when the response is already or newly destroyed", async () => {
  const controller = new AbortController();
  const alreadyDestroyed = new BufferedResponse();
  alreadyDestroyed.destroyed = true;
  assert.equal(await writeWatchChunk(alreadyDestroyed as unknown as ServerResponse, "event", controller.signal), false);
  const destroyedDuringWrite = new BufferedResponse();
  destroyedDuringWrite.destroyOnWrite = true;
  assert.equal(await writeWatchChunk(destroyedDuringWrite as unknown as ServerResponse, "event", controller.signal), false);
  assert.equal(destroyedDuringWrite.listenerCount("drain"), 0);
});
