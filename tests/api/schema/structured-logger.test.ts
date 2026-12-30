import assert from "node:assert/strict";
import test from "node:test";
import { installStructuredLogging } from "../../../src/observability/structured-logger.js";

test("structured logging serializes functions and errors without stack traces", () => {
  const originalWrite = process.stdout.write;
  const originals = { debug: console.debug, info: console.info, log: console.log, warn: console.warn, error: console.error };
  let output = "";
  process.stdout.write = ((chunk: string | Uint8Array) => {
    output += typeof chunk === "string" ? chunk : Buffer.from(chunk).toString();
    return true;
  }) as typeof process.stdout.write;
  try {
    installStructuredLogging();
    const error = new Error("stackless");
    Object.defineProperty(error, "stack", { value: undefined });
    function handler(): void {}
    const unnamed = Object.defineProperty(() => undefined, "name", { value: "" });
    console.info("request", handler, unnamed, error);
  } finally {
    process.stdout.write = originalWrite;
    console.debug = originals.debug;
    console.info = originals.info;
    console.log = originals.log;
    console.warn = originals.warn;
    console.error = originals.error;
  }
  const entry = JSON.parse(output) as { context: unknown[]; error: { message: string; stack?: string } };
  assert.deepEqual(entry.context, ["[Function handler]", "[Function anonymous]"]);
  assert.equal(entry.error.message, "stackless");
  assert.equal(entry.error.stack, undefined);
});
