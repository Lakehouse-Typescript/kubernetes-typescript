import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { generateKeyPairSync } from "node:crypto";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:https";
import type { IncomingMessage, ServerResponse } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { StructuredJwtAuthenticator } from "../../../src/auth/structured-jwt.js";

const opensslAvailable = spawnSync("openssl", ["version"], { stdio: "ignore" }).status === 0;
const maximumResponseBytes = 2 * 1024 * 1024;

function respondJson(response: ServerResponse, value: unknown, cacheControl?: string): void {
  response.setHeader("content-type", "application/json");
  if (cacheControl !== undefined) response.setHeader("cache-control", cacheControl);
  response.end(JSON.stringify(value));
}

test("structured JWT discovery and JWKS loading handle invalid responses and cache ages", {
  skip: !opensslAvailable,
  timeout: 20_000,
}, async () => {
  const directory = await mkdtemp(join(tmpdir(), "structured-jwt-discovery-edges-"));
  const certificatePath = join(directory, "issuer.crt");
  const privateKeyPath = join(directory, "issuer.key");
  const configPath = join(directory, "authentication.json");
  const keys = generateKeyPairSync("rsa", { modulusLength: 2048 });
  const publicJwk = { ...keys.publicKey.export({ format: "jwk" }), kid: "key-1", use: "sig" };
  let mode = "valid";
  execFileSync("openssl", ["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
    "-keyout", privateKeyPath, "-out", certificatePath, "-days", "1", "-subj", "/CN=localhost",
    "-addext", "subjectAltName=IP:127.0.0.1"]);
  const certificate = await readFile(certificatePath, "utf8");
  const privateKey = await readFile(privateKeyPath);
  const server = createServer({ cert: certificate, key: privateKey }, (request: IncomingMessage, response: ServerResponse) => {
    const path = request.url ?? "";
    if (path === "/issuer/.well-known/openid-configuration") {
      if (mode === "discovery-status") {
        response.writeHead(503).end();
        return;
      }
      if (mode === "discovery-json") {
        response.setHeader("content-type", "application/json");
        response.end("{");
        return;
      }
      if (mode === "discovery-mismatch") {
        respondJson(response, { issuer: issuer + "/different", jwks_uri: issuer + "/keys" });
        return;
      }
      if (mode === "discovery-bad-jwks-url") {
        respondJson(response, { issuer, jwks_uri: "http://issuer.example/keys" });
        return;
      }
      if (mode === "discovery-invalid-redirect") {
        response.writeHead(302, { location: "https://[" }).end();
        return;
      }
      if (mode === "discovery-redirect-loop") {
        response.writeHead(302, { location: "/issuer/.well-known/openid-configuration" }).end();
        return;
      }
      respondJson(response, { issuer, jwks_uri: issuer + "/keys" });
      return;
    }

    if (path === "/issuer/keys") {
      if (mode === "keys-status") {
        response.writeHead(503).end();
        return;
      }
      if (mode === "keys-json") {
        response.setHeader("content-type", "application/json");
        response.end("{");
        return;
      }
      if (mode === "keys-not-array") {
        respondJson(response, { keys: {} });
        return;
      }
      if (mode === "keys-unusable") {
        respondJson(response, { keys: [null, {}] });
        return;
      }
      if (mode === "keys-oversized") {
        response.setHeader("content-type", "application/json");
        response.end("x".repeat(maximumResponseBytes + 1));
        return;
      }
      const cacheControl = mode === "cache-default" ? undefined
        : mode === "cache-capped" ? "public, max-age=999999999"
          : mode === "cache-unsafe" ? "max-age=999999999999999999999999999999"
            : "max-age=3600";
      respondJson(response, { keys: [publicJwk] }, cacheControl);
      return;
    }

    response.writeHead(404).end();
  });
  let issuer = "";
  try {
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const address = server.address();
    assert.ok(address !== null && typeof address !== "string");
    issuer = `https://127.0.0.1:${address.port}/issuer`;
    const config = {
      apiVersion: "apiserver.config.k8s.io/v1",
      kind: "AuthenticationConfiguration",
      jwt: [{
        issuer: { url: issuer, certificateAuthority: certificate, audiences: ["api"] },
        claimMappings: { username: { claim: "sub", prefix: "oidc:" } },
      }],
    };
    await writeFile(configPath, JSON.stringify(config));

    const invalidCases: Array<[string, RegExp]> = [
      ["discovery-status", /HTTP 503/],
      ["discovery-json", /JSON/],
      ["discovery-mismatch", /does not match configured issuer/],
      ["discovery-bad-jwks-url", /absolute HTTPS URL/],
      ["discovery-invalid-redirect", /invalid redirect URL/],
      ["discovery-redirect-loop", /redirected too many times/],
      ["keys-status", /HTTP 503/],
      ["keys-json", /JSON/],
      ["keys-not-array", /must contain a keys array/],
      ["keys-unusable", /contains no usable public signing keys/],
      ["keys-oversized", /exceeds 2 MiB/],
    ];
    for (const [scenario, error] of invalidCases) {
      mode = scenario;
      const authenticator = new StructuredJwtAuthenticator({ configFile: configPath });
      try {
        await assert.rejects(authenticator.initialize(), error);
      } finally {
        authenticator.close();
      }
    }

    mode = "cache-default";
    const defaults = new StructuredJwtAuthenticator({ configFile: configPath });
    try {
      await defaults.initialize();
      const expiry = (defaults as unknown as { providers: Array<{ jwksExpiresAt: number }> }).providers[0]!.jwksExpiresAt;
      assert.ok(expiry - Date.now() > 4 * 60_000);
      assert.ok(expiry - Date.now() < 6 * 60_000);
    } finally {
      defaults.close();
    }

    mode = "cache-capped";
    const capped = new StructuredJwtAuthenticator({ configFile: configPath });
    try {
      await capped.initialize();
      const expiry = (capped as unknown as { providers: Array<{ jwksExpiresAt: number }> }).providers[0]!.jwksExpiresAt;
      assert.ok(expiry - Date.now() > 23 * 60 * 60_000);
      assert.ok(expiry - Date.now() <= 24 * 60 * 60_000);
    } finally {
      capped.close();
    }

    mode = "cache-unsafe";
    const unsafe = new StructuredJwtAuthenticator({ configFile: configPath });
    try {
      await unsafe.initialize();
      const expiry = (unsafe as unknown as { providers: Array<{ jwksExpiresAt: number }> }).providers[0]!.jwksExpiresAt;
      assert.ok(expiry - Date.now() > 4 * 60_000);
      assert.ok(expiry - Date.now() < 6 * 60_000);
    } finally {
      unsafe.close();
    }
  } finally {
    server.closeAllConnections();
    await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(directory, { recursive: true, force: true });
  }
});
