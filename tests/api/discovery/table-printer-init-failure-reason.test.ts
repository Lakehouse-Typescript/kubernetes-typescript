import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { tableResponse } from "../../../src/api/table-response.js";
import type { KubernetesObject } from "../../../src/api/types.js";

test("Pod tables display a terminated init container reason", () => {
  const resource = new ResourceRegistry().getByPlural("pods");
  assert.ok(resource);
  const pod: KubernetesObject = {
    apiVersion: "v1",
    kind: "Pod",
    metadata: { name: "worker" },
    spec: { initContainers: [{ name: "setup" }], containers: [{ name: "app" }] },
    status: { phase: "Pending", initContainerStatuses: [{ name: "setup", state: {
      terminated: { reason: "SetupFailed", exitCode: 1 },
    } }] },
  };
  const table = tableResponse(pod, resource, { format: "json", version: "v1", kind: "Table" }, "None") as {
    rows: Array<{ cells: unknown[] }>;
  };

  assert.equal(table.rows[0]?.cells[2], "Init:SetupFailed");
});
