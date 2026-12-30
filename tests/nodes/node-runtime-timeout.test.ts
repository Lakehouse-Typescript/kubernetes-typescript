import assert from "node:assert/strict";
import test from "node:test";
import { parseNodeKubeletConfiguration } from "../../src/node/node-allocatable.js";
import { CriV1Client } from "../../src/runtime/cri-client.js";

test("node runtime request timeout follows Kubernetes configuration", () => {
  const config = "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\n";
  assert.equal(parseNodeKubeletConfiguration(config + "runtimeRequestTimeout: 2m30s\n").runtimeRequestTimeoutMs, 150_000);
  assert.equal(parseNodeKubeletConfiguration(config + "runtimeRequestTimeout: 0s\n").runtimeRequestTimeoutMs, undefined);
  for (const duration of ["-1s", "bad", "999999999h", "10"]) {
    assert.throws(() => parseNodeKubeletConfiguration(config + `runtimeRequestTimeout: '${duration}'\n`), /runtimeRequestTimeout/);
  }
  const client = new CriV1Client();
  try {
    assert.equal((client as unknown as { requestTimeoutMs: number }).requestTimeoutMs, 120_000);
  } finally { client.close(); }
});
