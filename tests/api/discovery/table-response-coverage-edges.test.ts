import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { tableResponse } from "../../../src/api/table-response.js";

const representation = { format: "json", version: "v1", kind: "Table" } as const;

test("custom table JSONPath handles quoted keys and dot wildcards", () => {
  const registry = new ResourceRegistry();
  const configMap = registry.getByPlural("configmaps");
  assert.ok(configMap);
  const resource = {
    ...configMap,
    customResourceDefinition: "widgets.example.com",
    additionalPrinterColumns: [
      { name: "First", type: "string", jsonPath: ".spec.*" },
      { name: "Quoted", type: "string", jsonPath: '.spec["display.name"]' },
      { name: "Array first", type: "string", jsonPath: ".spec.values.*" },
    ],
  };
  const table = tableResponse({
    apiVersion: "example.com/v1",
    kind: "Widget",
    metadata: { name: "widget" },
    spec: { first: "first value", second: "second value", "display.name": "quoted value", values: ["array value"] },
  }, resource, representation, "None") as { rows: Array<{ cells: unknown[] }> };

  assert.deepEqual(table.rows[0]?.cells, ["widget", "first value", "quoted value", "array value"]);
});
