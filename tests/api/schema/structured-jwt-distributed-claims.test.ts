import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { generateKeyPairSync, sign, type KeyObject } from "node:crypto";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import type { IncomingMessage, ServerResponse } from "node:http";
import { createServer } from "node:https";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { StructuredJwtAuthenticator } from "../../../src/auth/structured-jwt.js";

const opensslAvailable = spawnSync("openssl", ["version"], { stdio: "ignore" }).status === 0;

function token(key: KeyObject, claims: Record<string, unknown>): string {
  const encode = (value: unknown) => Buffer.from(JSON.stringify(value)).toString("base64url");
  const signed = `${encode({ alg: "RS256", kid: "key-1" })}.${encode(claims)}`;
  return `${signed}.${sign("sha256", Buffer.from(signed), key).toString("base64url")}`;
}

function respondJson(response: ServerResponse, value: unknown): void {
  response.setHeader("content-type", "application/json");
  response.setHeader("cache-control", "max-age=3600");
  response.end(JSON.stringify(value));
}

test("structured JWT resolves distributed group claims, redirects and watches config changes", {
  skip: !opensslAvailable,
  timeout: 15_000,
}, async () => {
  const directory = await mkdtemp(join(tmpdir(), "structured-jwt-distributed-"));
  const certificatePath = join(directory, "issuer.crt");
  const privateKeyPath = join(directory, "issuer.key");
  const configPath = join(directory, "authentication.json");
  const keys = generateKeyPairSync("rsa", { modulusLength: 2048 });
  const distributedAuthorization: string[] = [];
  const crossOriginAuthorization: string[] = [];
  const crossOriginInitialAuthorization: string[] = [];
  let crossOriginTokenLocation = "";
  let externalServer: ReturnType<typeof createServer> | undefined;
  execFileSync("openssl", ["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
    "-keyout", privateKeyPath, "-out", certificatePath, "-days", "1", "-subj", "/CN=localhost",
    "-addext", "subjectAltName=IP:127.0.0.1"]);
  const certificate = await readFile(certificatePath, "utf8");
  const privateKey = await readFile(privateKeyPath);
  const server = createServer({ cert: certificate, key: privateKey }, (request: IncomingMessage, response: ServerResponse) => {
    const path = request.url ?? "";
    const issuer = path.startsWith("/distributed/") ? distributedIssuer : primaryIssuer;
    if (path === "/issuer/.well-known/openid-configuration" || path === "/distributed/.well-known/openid-configuration") {
      respondJson(response, { issuer, jwks_uri: issuer + "/keys" });
    } else if (path === "/issuer/keys" || path === "/distributed/keys") {
      respondJson(response, { keys: [{ ...keys.publicKey.export({ format: "jwk" }), kid: "key-1", use: "sig" }] });
    } else if (path === "/issuer/distributed-claim") {
      distributedAuthorization.push(typeof request.headers.authorization === "string" ? request.headers.authorization : "");
      response.writeHead(302, { location: "/issuer/distributed-token" });
      response.end();
    } else if (path === "/issuer/cross-origin-claim") {
      crossOriginInitialAuthorization.push(typeof request.headers.authorization === "string" ? request.headers.authorization : "");
      response.writeHead(302, { location: crossOriginTokenLocation });
      response.end();
    } else if (path === "/issuer/invalid-claim-redirect") {
      response.writeHead(302, { location: "https://[" });
      response.end();
    } else if (path === "/issuer/insecure-claim-redirect") {
      response.writeHead(302, { location: "http://issuer.example/claim" });
      response.end();
    } else if (path === "/issuer/credential-claim-redirect") {
      response.writeHead(302, { location: "https://user:secret@issuer.example/claim" });
      response.end();
    } else if (path === "/issuer/claim-redirect-loop") {
      response.writeHead(302, { location: "/issuer/claim-redirect-loop" });
      response.end();
    } else if (path === "/issuer/claim-oversized") {
      response.setHeader("content-type", "application/jwt");
      response.end("x".repeat(2 * 1024 * 1024 + 1));
    } else if (path === "/issuer/claim-im-used") {
      response.writeHead(226, { "content-type": "application/jwt" });
      response.end(distributedToken);
    } else if (path === "/issuer/distributed-token") {
      distributedAuthorization.push(typeof request.headers.authorization === "string" ? request.headers.authorization : "");
      response.setHeader("content-type", "application/jwt");
      response.end(distributedToken);
    } else {
      response.writeHead(404);
      response.end();
    }
  });
  let primaryIssuer = "";
  let distributedIssuer = "";
  let distributedToken = "";
  let authenticator: StructuredJwtAuthenticator | undefined;
  try {
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    externalServer = createServer({ cert: certificate, key: privateKey }, (request, response) => {
      if (request.url !== "/token") {
        response.writeHead(404);
        response.end();
        return;
      }
      crossOriginAuthorization.push(typeof request.headers.authorization === "string" ? request.headers.authorization : "");
      response.setHeader("content-type", "application/jwt");
      response.end(distributedToken);
    });
    await new Promise<void>((resolve) => externalServer!.listen(0, "127.0.0.1", resolve));
    const externalAddress = externalServer.address();
    assert.ok(externalAddress !== null && typeof externalAddress !== "string");
    crossOriginTokenLocation = `https://127.0.0.1:${externalAddress.port}/token`;
    const address = server.address();
    assert.ok(address !== null && typeof address !== "string");
    primaryIssuer = `https://127.0.0.1:${address.port}/issuer`;
    distributedIssuer = `https://127.0.0.1:${address.port}/distributed`;
    const config = (usernameExpression: string) => ({ apiVersion: "apiserver.config.k8s.io/v1", kind: "AuthenticationConfiguration",
      jwt: [{ issuer: { url: primaryIssuer, certificateAuthority: certificate, audiences: ["api"] },
        claimMappings: { username: { expression: usernameExpression }, groups: { claim: "groups", prefix: "team:" }, extra: [] } }] });
    await writeFile(configPath, JSON.stringify(config("claims.sub")));
    const now = Math.floor(Date.now() / 1000);
    distributedToken = token(keys.privateKey, {
      iss: distributedIssuer, sub: "alice", aud: ["api"], exp: now + 600, groups: ["developers", "reviewers"],
    });
    const primaryToken = token(keys.privateKey, {
      iss: primaryIssuer, sub: "alice", aud: ["api"], exp: now + 600,
      _claim_names: { groups: "source" },
      _claim_sources: { source: { endpoint: primaryIssuer + "/distributed-claim", access_token: "internal-token" } },
    });
    authenticator = new StructuredJwtAuthenticator({ configFile: configPath });
    await authenticator.initialize();

    const expected = { user: { username: "alice", groups: ["team:developers", "team:reviewers", "system:authenticated"] },
      audiences: ["api"] };
    assert.deepEqual(await authenticator.authenticate(primaryToken), expected);
    assert.deepEqual(await authenticator.authenticate(primaryToken), expected);
    assert.deepEqual(distributedAuthorization, ["Bearer internal-token", "Bearer internal-token", "Bearer internal-token", "Bearer internal-token"]);

    const baseClaims = { iss: primaryIssuer, sub: "alice", aud: ["api"], exp: now + 600 };
    const crossOriginToken = token(keys.privateKey, {
      ...baseClaims,
      _claim_names: { groups: "cross-origin" },
      _claim_sources: { "cross-origin": { endpoint: primaryIssuer + "/cross-origin-claim", access_token: "cross-origin-token" } },
    });
    assert.deepEqual(await authenticator.authenticate(crossOriginToken), expected);
    assert.deepEqual(crossOriginInitialAuthorization, ["Bearer cross-origin-token"]);
    assert.deepEqual(crossOriginAuthorization, [""]);
    const directGroups = await authenticator.authenticate(token(keys.privateKey, { ...baseClaims, groups: ["operators"] }));
    assert.deepEqual(directGroups, {
      user: { username: "alice", groups: ["team:operators", "system:authenticated"] },
      audiences: ["api"],
    });
    const invalidDistributedClaims: Record<string, unknown>[] = [
      { _claim_names: null },
      { _claim_names: [] },
      { _claim_names: { other: "source" }, _claim_sources: {} },
      { _claim_names: { groups: 7 }, _claim_sources: { source: { endpoint: primaryIssuer + "/distributed-claim" } } },
      { _claim_names: { groups: "source" }, _claim_sources: [] },
      { _claim_names: { groups: "source" }, _claim_sources: { source: null } },
      { _claim_names: { groups: "source" }, _claim_sources: { source: { endpoint: "" } } },
      { _claim_names: { groups: "source" }, _claim_sources: { source: { endpoint: 4 } } },
      { _claim_names: { groups: "source" }, _claim_sources: { source: { endpoint: "not a URL" } } },
      { _claim_names: { groups: "source" }, _claim_sources: { source: { endpoint: "http://issuer.example/claims" } } },
      { _claim_names: { groups: "source" }, _claim_sources: { source: { endpoint: primaryIssuer + "/claims#fragment" } } },
      { _claim_names: { groups: "source" }, _claim_sources: { source: { endpoint: primaryIssuer + "/claims", access_token: 7 } } },
    ];
    for (const claims of invalidDistributedClaims) {
      assert.equal(await authenticator.authenticate(token(keys.privateKey, { ...baseClaims, ...claims })), undefined);
    }
    const distributedTokenFor = (endpoint: string) => token(keys.privateKey, {
      ...baseClaims,
      _claim_names: { groups: "source" },
      _claim_sources: { source: { endpoint } },
    });
    for (const endpoint of [
      "/invalid-claim-redirect",
      "/insecure-claim-redirect",
      "/credential-claim-redirect",
      "/claim-redirect-loop",
      "/claim-oversized",
      "/missing-claim",
    ]) {
      assert.equal(await authenticator.authenticate(distributedTokenFor(primaryIssuer + endpoint)), undefined);
    }
    assert.deepEqual(await authenticator.authenticate(distributedTokenFor(primaryIssuer + "/claim-im-used")), expected);
    assert.equal(await authenticator.authenticate(token(keys.privateKey, baseClaims)), undefined);

    await writeFile(configPath, JSON.stringify(config("'updated:' + claims.sub")));
    let updated: Awaited<ReturnType<StructuredJwtAuthenticator["authenticate"]>>;
    const deadline = Date.now() + 6_000;
    do {
      await new Promise((resolve) => setTimeout(resolve, 100));
      updated = await authenticator.authenticate(primaryToken);
    } while (updated?.user.username !== "updated:alice" && Date.now() < deadline);
    assert.equal(updated?.user.username, "updated:alice");
  } finally {
    authenticator?.close();
    externalServer?.closeAllConnections();
    if (externalServer !== undefined) {
      await new Promise<void>((resolve, reject) => externalServer!.close((error) => error ? reject(error) : resolve()));
    }
    server.closeAllConnections();
    await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(directory, { recursive: true, force: true });
  }
});
