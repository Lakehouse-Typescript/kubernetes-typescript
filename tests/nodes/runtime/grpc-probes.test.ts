import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createSecureServer, createServer, type Http2Server } from "node:http2";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { promisify } from "node:util";
import { ProbeRunner } from "../../../src/node/probe-runner.js";
import type { CriV1Client } from "../../../src/runtime/cri-client.js";

test("gRPC probe TLS follows the node feature gate", async () => {
  const directory = await mkdtemp(join(tmpdir(), "grpc-probe-"));
  const key = join(directory, "key.pem"), cert = join(directory, "cert.pem");
  let plain: Http2Server | undefined, secure: Http2Server | undefined;
  try {
    await promisify(execFile)("openssl", ["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256",
      "-nodes", "-keyout", key, "-out", cert, "-days", "1", "-subj", "/CN=localhost"]);
    plain = createServer();
    secure = createSecureServer({ key: await readFile(key), cert: await readFile(cert) });
    const listen = async (server: Http2Server): Promise<number> => {
      server.on("stream", (stream) => {
        stream.respond({ ":status": 200, "content-type": "application/grpc", "grpc-status": "0" });
        stream.end(Buffer.from([0, 0, 0, 0, 2, 8, 1]));
      });
      server.listen(0, "127.0.0.1");
      await once(server, "listening");
      const address = server.address();
      if (address === null || typeof address === "string") throw new Error("server has no TCP address");
      return address.port;
    };
    const plainPort = await listen(plain), securePort = await listen(secure);
    const run = (port: number, enabled: boolean, service = "") => new ProbeRunner({} as CriV1Client, { grpcTLS: enabled }).run({
      container: {}, containerId: "container", podIp: "127.0.0.1", timeoutSeconds: 2,
      action: { grpc: { port, mode: "TLS", service } },
    });
    assert.equal(await run(plainPort, false), true);
    assert.equal(await run(securePort, true), true);
    assert.equal(await run(securePort, true, "service".repeat(30)), true);
  } finally {
    for (const server of [plain, secure]) if (server?.listening) await new Promise<void>((resolve) => server.close(() => resolve()));
    await rm(directory, { recursive: true, force: true });
  }
});
