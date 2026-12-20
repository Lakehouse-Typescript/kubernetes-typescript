import assert from "node:assert/strict";
import { isIP } from "node:net";
import test from "node:test";
import { NodeAgent } from "../src/node/node-agent.js";

test("NodeAgent discovers one valid host address per family when addresses are not configured", {
  skip: process.platform !== "linux",
}, () => {
  const agent = new NodeAgent({
    nodeName: "worker",
    apiEndpoint: "http://127.0.0.1:6443",
    apiToken: "local-test-token",
    runtimeEndpoint: "unix:///tmp/kubernetes-typescript-test-cri.sock",
  }) as unknown as { hostIp: string; hostIps: string[] };

  assert.ok(agent.hostIps.length > 0);
  assert.equal(agent.hostIp, agent.hostIps[0]);
  assert.ok(agent.hostIps.every((address) => isIP(address) !== 0));
  assert.ok(agent.hostIps.filter((address) => isIP(address) === 4).length <= 1);
  assert.ok(agent.hostIps.filter((address) => isIP(address) === 6).length <= 1);
  if (agent.hostIps.length === 2) assert.deepEqual(agent.hostIps.map(isIP), [4, 6]);
});
