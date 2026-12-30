import assert from "node:assert/strict";
import test from "node:test";
import { installStructuredLogging } from "../../../src/observability/structured-logger.js";

test("structured logging preserves levels and safely serializes circular context", (context) => {
  const originals = { debug: console.debug, info: console.info, log: console.log, warn: console.warn, error: console.error };
  const stdout: string[] = [], stderr: string[] = [];
  context.mock.method(process.stdout, "write", (chunk: string | Uint8Array) => { stdout.push(String(chunk)); return true; });
  context.mock.method(process.stderr, "write", (chunk: string | Uint8Array) => { stderr.push(String(chunk)); return true; });
  try {
    installStructuredLogging();
    const installed = console.log;
    installStructuredLogging();
    assert.equal(console.log, installed);
    const details: Record<string, unknown> = { count: 42n, callback: function handler() {} };
    details.self = details;
    const error = new Error("failed");
    error.cause = error;
    console.debug("debug");
    console.info("info");
    console.log("count %d", 3);
    console.warn("warning", details);
    console.error("failure", error, details);
    const records = stdout.map((line) => JSON.parse(line) as Record<string, unknown>);
    assert.deepEqual(records.map((entry) => entry.level), ["debug", "info", "info", "warn"]);
    assert.equal(records[2]?.message, "count 3");
    assert.deepEqual(records[3]?.context, [{ count: "42", callback: "[Function handler]", self: "[Circular]" }]);
    const failure = JSON.parse(stderr[0]!) as { level: string; error: { name: string; cause: string } };
    assert.equal(failure.level, "error");
    assert.equal(failure.error.name, "Error");
    assert.equal(failure.error.cause, "[Circular]");
  } finally {
    Object.assign(console, originals);
  }
});
