import assert from "node:assert/strict";
import test from "node:test";
import { quantityString } from "../../../src/api/quantity-string.js";

// Expected values come from resource.ParseQuantity(text).String() in k8s.io/apimachinery v0.37.
const canonical: Array<[string, string]> = [
  ["0", "0"], ["1024Mi", "1Gi"], ["1Gi", "1Gi"], ["1000E", "1"], ["+1Ki", "+1Ki"], ["01Ki", "01Ki"], ["0.5", "500m"], ["12e-1", "1200e-3"],
  ["1.5Gi", "1536Mi"], ["100m", "100m"], ["1n", "1n"], ["0.1n", "1n"], ["1e3", "1e3"], ["1E3", "1E3"], ["1e-3", "1e-3"], ["1.0", "1"],
  ["-1.5", "-1500m"], ["-0", "0"], ["+0", "0"], ["00", "0"], ["9223372036854775807", "9223372036854775807"],
  ["9223372036854775808", "9223372036854775808"], ["9223372036854775807Ki", "9223372036854775807"],
  ["0.5Ki", "512"], ["0.0001Ki", "102400u"], ["-1024Mi", "-1Gi"], ["1536Mi", "1536Mi"],
  ["123456789012345678901234567890", "123456789012345678901234567890"], ["1e18", "1e18"], ["1e19", "10e18"],
  ["1000000000000000000000", "1"], ["1k", "1k"], ["1Ei", "1Ei"], ["8Ei", "9223372036854775807"], ["16Ei", "9223372036854775807"],
  ["1.5e3", "1500"], ["0.000000001", "1n"], ["0.0000000001", "1n"], ["-0.0000000001", "-1n"], ["8Ki", "8Ki"], ["2048", "2048"],
  ["3000", "3k"], ["1.000", "1"], [".5", "500m"], ["5.", "5."], ["1e-10", "1e-9"], ["123.456e-12", "1e-9"], ["1Pi", "1Pi"],
  ["1024Ei", "9223372036854775807"], ["0.5Mi", "512Ki"], ["1u", "1u"], ["1500u", "1500u"], ["1200000n", "1200u"], ["-5m", "-5m"],
  ["1E", "1E"], ["1M", "1M"], ["5e+3", "5e+3"], ["5e-3", "5e-3"], ["1000000000Ki", "1000000000Ki"], ["0.1", "100m"],
  ["100000000000000000000m", "100P"], ["1.5Ki", "1536"], ["1023", "1023"], ["1025Ki", "1025Ki"], ["0Ki", "0"], ["0.0", "0"], ["-0.0", "0"],
  ["1e0", "1e0"], ["1e1", "10"],
];

test("table quantities print the way Go's Quantity.String does", () => {
  for (const [text, expected] of canonical) assert.equal(quantityString(text), expected, text);
});

test("table quantities trim JSON text, accept numbers, and keep unparsable text", () => {
  assert.equal(quantityString(" 2048Mi\n"), "2Gi");
  assert.equal(quantityString(5), "5");
  assert.equal(quantityString(0.25), "250m");
  assert.equal(quantityString(undefined), "0");
  assert.equal(quantityString(null), "0");
  assert.equal(quantityString({ value: 1 }), "0");
  assert.equal(quantityString(""), "");
  for (const text of ["-", "+", ".", "-.", "e3", "Ki"]) assert.equal(quantityString(text), "0", text);
  for (const text of ["1Zi", "1.5.5", "1K", "3e2Ki", "1e", "1ee3", ".e-10", "-.e-10"]) assert.equal(quantityString(text), text, text);
  for (const [text, expected] of [[".Ki", "0"], ["+.n", "0"], [".5Ki", "512"], ["5.Ki", "5.Ki"], ["1.0001Ki", "1024102400u"],
    ["1000.0001Ki", "1024000102400u"], ["0.000000000001Ki", "2n"], ["1.5Mi", "1536Ki"], ["-.0e-10", "0"]]) {
    assert.equal(quantityString(text), expected, text);
  }
  // Go would print "100e9999" and "1e-9"; exponents beyond 10000 are left as written instead of expanded.
  assert.equal(quantityString("1e10001"), "1e10001");
  assert.equal(quantityString("1e-10001"), "1e-10001");
});
