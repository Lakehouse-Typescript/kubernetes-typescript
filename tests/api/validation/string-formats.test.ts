import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { matchesStringFormat, parseFormatDate, parseFormatDateTime, parseFormatDuration } from "../../../src/api/string-formats.js";

const fixture = JSON.parse(readFileSync(new URL("../../fixtures/string-formats-v1.37.json", import.meta.url), "utf8")) as
  Record<string, { valid: string[]; invalid: string[]; nanoseconds?: string[] }>;

test("string formats accept and reject the same values as upstream", () => {
  for (const [format, { valid, invalid }] of Object.entries(fixture)) {
    for (const value of valid) assert.equal(matchesStringFormat(format, value), true, `${format} ${JSON.stringify(value)}`);
    for (const value of invalid) assert.equal(matchesStringFormat(format, value), false, `${format} ${JSON.stringify(value)}`);
  }
  assert.equal(matchesStringFormat("datetime", "2014-12-15T19:30:20Z"), true, "dashes in a format name do not matter");
  assert.equal(matchesStringFormat("custom", "anything"), true, "unknown formats accept every value");
});

test("durations and dates have the same values as upstream", () => {
  const { valid, nanoseconds } = fixture.duration!;
  assert.deepEqual(valid.map((value) => String(parseFormatDuration(value))), nanoseconds);
  assert.equal(parseFormatDate("2004-02-29")?.toISOString(), "2004-02-29T00:00:00.000Z");
  assert.equal(parseFormatDate("2005-02-29"), undefined);
  assert.equal(parseFormatDateTime("2014-12-15T19:30:20.1259+01:30")?.toISOString(), "2014-12-15T18:00:20.125Z");
  assert.equal(parseFormatDateTime("2014-12-15T19:30:20-01:30")?.toISOString(), "2014-12-15T21:00:20.000Z");
  assert.equal(parseFormatDateTime("2014-12-15T19:30:20")?.toISOString(), "2014-12-15T19:30:20.000Z");
  assert.equal(parseFormatDateTime("2014-12-15 19:30:20Z"), undefined);
});

test("checking long values takes linear time", () => {
  const started = performance.now();
  assert.equal(parseFormatDuration("1".repeat(500_000)), undefined);
  assert.equal(parseFormatDuration("1 ".repeat(250_000)), undefined);
  for (const format of ["email", "hostname", "creditcard", "duration", "rgbcolor", "uri"]) {
    for (const part of ["a", "1", "\"", " ", "(", ".a"]) matchesStringFormat(format, part.repeat(200_000));
  }
  assert.ok(performance.now() - started < 20_000);
});
