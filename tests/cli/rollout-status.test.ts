import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { createServer } from "node:http";
import test from "node:test";
import { promisify } from "node:util";

test("rollout waits for old replicas to leave and reports a missed deadline", async (t) => {
  let reads = 0;
  let failed = false;
  const server = createServer((request, response) => {
    response.setHeader("Content-Type", "application/json");
    if (request.url === "/apis") {
      response.end(JSON.stringify({ groups: [{ name: "apps", preferredVersion: { groupVersion: "apps/v1" } }] }));
    } else if (request.url === "/apis/apps/v1") {
      response.end(JSON.stringify({ resources: [{ name: "deployments", kind: "Deployment", namespaced: true }] }));
    } else {
      reads++;
      response.end(JSON.stringify({ metadata: { generation: 2 }, spec: { replicas: 1 },
        status: { observedGeneration: 2, replicas: reads === 1 ? 2 : 1, updatedReplicas: 1, availableReplicas: 1,
          conditions: failed ? [{ type: "Progressing", reason: "ProgressDeadlineExceeded", status: "False" }] : [] } }));
    }
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => { server.close(); });
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  const run = () => promisify(execFile)(process.execPath, ["--import", "tsx", "src/kubectl-main.ts",
    "--server", "http://127.0.0.1:" + address.port, "--token", "fixture", "rollout", "status", "deployments.apps", "web"],
  { timeout: 30_000 });
  assert.match((await run()).stdout, /Rollout completed/);
  assert.equal(reads, 2);
  failed = true;
  await assert.rejects(run(), /exceeded its progress deadline/);
});
