import assert from "node:assert/strict";
import test from "node:test";
import { KubernetesApiClient } from "../src/client/index.js";

test("apply and patchStatus preserve write options on the requested resource", async (context) => {
  const requests: URL[] = [];
  context.mock.method(globalThis, "fetch", async (url: URL) => {
    requests.push(url);
    return Response.json({});
  });
  const client = new KubernetesApiClient("http://localhost", "test-token");
  const path = "/api/v1/namespaces/default/pods/web";
  await client.apply(path + "?dryRun=All&force=true&fieldManager=old", {}, "new/manager +");
  await client.patchStatus(path + "?dryRun=All", "12", { phase: "Running" });
  assert.equal(requests[0]?.pathname, path);
  assert.deepEqual(requests[0]?.searchParams.getAll("fieldManager"), ["new/manager +"]);
  assert.equal(requests[0]?.searchParams.get("force"), "true");
  assert.equal(requests[1]?.pathname, path + "/status");
  for (const url of requests) assert.equal(url.searchParams.get("dryRun"), "All");
});
