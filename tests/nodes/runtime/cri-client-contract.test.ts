import assert from "node:assert/strict";
import test from "node:test";
import { CriV1Client } from "../../../src/runtime/cri-client.js";

test("CRI client retries version negotiation and forwards requests to the appropriate service", async () => {
  const calls: Array<[string, string, object]> = [], closed: string[] = [];
  let version = "v1alpha2";
  const service = (name: string) => new Proxy({}, { get(_target, method: string) {
    if (method === "close") return () => closed.push(name);
    return (request: object, _metadata: unknown, _options: unknown, callback: (error: null, response: object) => void) => {
      calls.push([name, method, request]);
      queueMicrotask(() => callback(null, method === "Version" ? { runtime_name: "example", runtime_api_version: version } : {}));
      return { cancel() {} };
    };
  } });
  const client = Object.assign(Object.create(CriV1Client.prototype) as object, {
    runtime: service("runtime"), image: service("image"), requestTimeoutMs: 1_000, clientVersion: "v1.37.0", closed: false,
  }) as unknown as CriV1Client;
  await assert.rejects(client.ensureCompatible(), /exposes API v1alpha2/);
  version = "v1";
  const [first, second] = await Promise.all([client.ensureCompatible(), client.ensureCompatible()]);
  assert.equal(first, second);
  await client.runtimeConfig();
  await client.exec({ container_id: "container", cmd: [], stdout: true });
  await client.attach({ container_id: "container", stdout: true });
  await client.portForward({ pod_sandbox_id: "sandbox", port: [8080] });
  await client.listContainerStats();
  await client.listPodSandboxStats();
  await client.removeImage({ image: { image: "example" } });
  assert.deepEqual(calls.map(([serviceName, method]) => [serviceName, method]), [
    ["runtime", "Version"], ["runtime", "Version"], ["runtime", "RuntimeConfig"], ["runtime", "Exec"],
    ["runtime", "Attach"], ["runtime", "PortForward"], ["runtime", "ListContainerStats"],
    ["runtime", "ListPodSandboxStats"], ["image", "RemoveImage"],
  ]);
  client.close();
  client.close();
  assert.deepEqual(closed, ["runtime", "image"]);
  await assert.rejects(client.ensureCompatible(), /closed/);
});

test("CRI client validates endpoint and timeout configuration", () => {
  assert.throws(() => new CriV1Client({ requestTimeoutMs: 0 }), /positive integer/);
  assert.throws(() => new CriV1Client({ clientVersion: " " }), /version must not be empty/);
  assert.throws(() => new CriV1Client({ runtimeEndpoint: "unix://" }), /socket path/);
  assert.throws(() => new CriV1Client({ runtimeEndpoint: "http://localhost" }), /Unsupported CRI endpoint/);
  const client = new CriV1Client({ runtimeEndpoint: "unix:/tmp/runtime.sock", imageEndpoint: "/tmp/image.sock" });
  assert.equal(client.runtimeEndpoint, "unix:///tmp/runtime.sock");
  assert.equal(client.imageEndpoint, "unix:///tmp/image.sock");
  client.close();
});
