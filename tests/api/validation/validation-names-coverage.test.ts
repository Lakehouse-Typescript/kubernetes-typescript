import assert from "node:assert/strict";
import test from "node:test";
import { validPortName, validQualifiedName, validateDnsSubdomain } from "../../../src/api/validation-names.js";

test("Kubernetes name validators cover qualified-name and port boundaries", () => {
  assert.equal(validateDnsSubdomain("service.example"), true);
  assert.equal(validateDnsSubdomain("bad..example"), false);
  assert.equal(validateDnsSubdomain("a".repeat(254)), false);

  assert.equal(validQualifiedName("example.com/resource_name"), true);
  assert.equal(validQualifiedName("example.com/resource/name"), false);
  assert.equal(validQualifiedName("resource/"), false);
  assert.equal(validQualifiedName("resource_name"), true);
  assert.equal(validQualifiedName(10), false);

  assert.equal(validPortName("web-https"), true);
  assert.equal(validPortName("bad--port"), false);
  assert.equal(validPortName("-web"), false);
  assert.equal(validPortName("web-"), false);
});
