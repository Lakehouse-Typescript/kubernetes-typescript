import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../../../src/api/resources.js";

test("registered resource normalizers handle malformed spec shapes with API errors", () => {
  const registry = new ResourceRegistry();
  const specShapes: unknown[] = [undefined, null, false, 1, "invalid", [], {}, { selector: "invalid", template: "invalid" }];
  for (const resource of registry.list()) {
    for (const spec of specShapes) {
      const value = {
        apiVersion: resource.apiVersion,
        kind: resource.kind,
        metadata: { name: "shape-case" },
        ...(spec === undefined ? {} : { spec }),
      };
      try {
        normalizeObject(value, resource, resource.namespaced ? "coverage" : undefined, { validateSchema: false });
      } catch (error) {
        assert.ok(error instanceof ApiError, `${resource.apiVersion}/${resource.kind} escaped API validation with ${String(error)}`);
      }
    }
  }
});
