import assert from "node:assert/strict";
import test from "node:test";
import { fileURLToPath } from "node:url";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import { CriV1Client } from "../../../src/runtime/cri-client.js";

test("CRI deadlines respect runtime grace periods and image pull cancellation", async () => {
  const definition = protoLoader.loadSync(fileURLToPath(new URL("../../../upstream/v1.37/cri-api/runtime/v1/api.proto", import.meta.url)), {
    keepCase: true, longs: String, enums: String, defaults: true, arrays: true, objects: true,
  });
  const services = grpc.loadPackageDefinition(definition) as unknown as {
    runtime: { v1: { RuntimeService: grpc.ServiceClientConstructor; ImageService: grpc.ServiceClientConstructor } };
  };
  const server = new grpc.Server();
  const delayed = (response: object): grpc.handleUnaryCall<object, object> => (call, callback) => {
    const timer = setTimeout(() => callback(null, response), 1_500);
    call.on("cancelled", () => clearTimeout(timer));
  };
  server.addService(services.runtime.v1.RuntimeService.service, {
    Version: (_call: grpc.ServerUnaryCall<object, object>, callback: grpc.sendUnaryData<object>) =>
      callback(null, { runtime_api_version: "v1" }),
    StopContainer: delayed({}), ExecSync: delayed({ exit_code: 0 }),
  });
  server.addService(services.runtime.v1.ImageService.service, { PullImage: delayed({ image_ref: "example" }) });
  const port = await new Promise<number>((resolve, reject) => server.bindAsync("127.0.0.1:0", grpc.ServerCredentials.createInsecure(),
    (error, bound) => error ? reject(error) : resolve(bound)));
  const client = new CriV1Client({ runtimeEndpoint: `tcp://127.0.0.1:${port}`, requestTimeoutMs: 1_000 });
  try {
    await client.stopContainer({ container_id: "container", timeout: 3 });
    assert.equal((await client.execSync({ container_id: "container", cmd: ["true"], timeout: "3" })).exit_code, 0);
    assert.equal((await client.execSync({ container_id: "container", cmd: ["true"], timeout: 0 })).exit_code, 0);
    assert.equal((await client.pullImage({ image: { image: "example" } })).image_ref, "example");
    await assert.rejects(client.pullImage({ image: { image: "example" } }, { timeoutMs: 20 }), { code: grpc.status.DEADLINE_EXCEEDED });
    await assert.rejects(client.stopContainer({ container_id: "container", timeout: 0 }), { code: grpc.status.DEADLINE_EXCEEDED });
    await assert.rejects(client.execSync({ container_id: "container", timeout: 1 }, { timeoutMs: 20 }), { code: grpc.status.DEADLINE_EXCEEDED });
    await assert.rejects(client.stopContainer({ container_id: "container", timeout: -1 }), /grace period/);
    const abort = new AbortController();
    const pending = client.execSync({ container_id: "container", timeout: 0 }, { signal: abort.signal });
    setTimeout(() => abort.abort(), 30);
    await assert.rejects(pending, { code: grpc.status.CANCELLED });
  } finally {
    client.close();
    await new Promise<void>((resolve) => server.tryShutdown(() => resolve()));
  }
});
