import assert from "node:assert/strict";
import test from "node:test";
import { invalid, resourceExpired } from "../../src/api/errors.js";
import { ExpiredListContinuation } from "../../src/server/list-continuation.js";
import { LeadershipLostError } from "../../src/error-catalog.js";

test("leader lease loss is available through the public error catalog", () => {
  const error = new LeadershipLostError("api-server");
  assert.equal(error.name, "LeadershipLostError");
  assert.equal(error.reason, "ServiceUnavailable");
  assert.equal(error.code, 503);
  assert.match(error.message, /api-server/);
});

test("expired resource versions use the Kubernetes Expired status reason", () => {
  for (const error of [resourceExpired("history expired"), new ExpiredListContinuation("replacement")]) {
    assert.equal(error.code, 410);
    assert.equal(error.reason, "Gone");
    assert.equal(error.toStatus().reason, "Expired");
  }
  assert.equal(new ExpiredListContinuation("replacement").toStatus().metadata.continue, "replacement");
});

test("invalid object responses include the name and field errors", () => {
  const causes = [{ reason: "FieldValueRequired", field: "spec.name", message: "is required" }];
  const status = invalid("Widget", "example", causes).toStatus();
  assert.equal(status.message, 'Widget "example" is invalid: spec.name: is required');
  assert.deepEqual(status.details?.causes, causes);
  assert.equal(invalid("Widget", undefined, []).message, 'Widget "" is invalid');
  assert.equal(invalid("Widget", "example", causes, "custom message").message, "custom message");
});
