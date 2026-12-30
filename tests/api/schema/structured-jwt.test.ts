import assert from "node:assert/strict";
import { execFile, spawnSync } from "node:child_process";
import { constants, generateKeyPairSync, sign, type KeyObject } from "node:crypto";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:https";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { promisify } from "node:util";
import { StructuredJwtAuthenticator } from "../../../src/auth/structured-jwt.js";

const execute = promisify(execFile);
const opensslAvailable = spawnSync("openssl", ["version"], { stdio: "ignore" }).status === 0;

function tokenWithAlgorithm(
  key: KeyObject,
  kid: string | undefined,
  algorithm: string,
  claims: Record<string, unknown>,
): string {
  const encode = (value: unknown) => Buffer.from(JSON.stringify(value)).toString("base64url");
  const signed = `${encode({ alg: algorithm, ...(kid === undefined ? {} : { kid }) })}.${encode(claims)}`;
  const digest = algorithm.endsWith("256") ? "sha256" : algorithm.endsWith("384") ? "sha384" : "sha512";
  const signature = algorithm.startsWith("PS")
    ? sign(digest, Buffer.from(signed), {
      key,
      padding: constants.RSA_PKCS1_PSS_PADDING,
      saltLength: constants.RSA_PSS_SALTLEN_DIGEST,
    })
    : algorithm.startsWith("ES")
      ? sign(digest, Buffer.from(signed), { key, dsaEncoding: "ieee-p1363" })
      : sign(digest, Buffer.from(signed), key);
  return `${signed}.${signature.toString("base64url")}`;
}

function token(key: KeyObject, kid: string | undefined, claims: Record<string, unknown>): string {
  return tokenWithAlgorithm(key, kid, "RS256", claims);
}

test("structured JWT authentication maps claims, rotates keys and reloads configuration", {
  skip: !opensslAvailable, timeout: 30_000,
}, async (context) => {
  const dir = await mkdtemp(join(tmpdir(), "structured-jwt-"));
  const certPath = join(dir, "issuer.crt"), keyPath = join(dir, "issuer.key"), configPath = join(dir, "authentication.json");
  const redirectConfigPath = join(dir, "redirect-config.json"), loopConfigPath = join(dir, "redirect-loop.json");
  let authenticator: StructuredJwtAuthenticator | undefined;
  let server: ReturnType<typeof createServer> | undefined;
  try {
    await execute("openssl", ["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
      "-keyout", keyPath, "-out", certPath, "-days", "1", "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1"]);
    const cert = await readFile(certPath, "utf8");
    const keys = [0, 1].map(() => generateKeyPairSync("rsa", { modulusLength: 2048 }));
    const ecKeys = ["prime256v1", "secp384r1", "secp521r1"].map((namedCurve) =>
      generateKeyPairSync("ec", { namedCurve }));
    let active = 0;
    let issuer = "";
    let jwksResponseOverride: unknown;
    let jwksRawResponse: string | undefined;
    let discoveryStatus = 200;
    let discoveryDelayMs = 0;
    server = createServer({ cert, key: await readFile(keyPath) }, (request, response) => {
      response.setHeader("content-type", "application/json");
      response.setHeader("cache-control", "max-age=3600");
      if (request.url === "/issuer/redirect-discovery") {
        response.writeHead(302, { location: "/issuer/.well-known/openid-configuration" });
        response.end();
      } else if (request.url === "/issuer/invalid-redirect") {
        response.writeHead(302, { location: "https://[" });
        response.end();
      } else if (request.url === "/issuer/insecure-redirect") {
        response.writeHead(302, { location: "http://issuer.example/keys" });
        response.end();
      } else if (request.url === "/issuer/credential-redirect") {
        response.writeHead(302, { location: "https://user:secret@issuer.example/keys" });
        response.end();
      } else if (request.url === "/issuer/discovery-loop") {
        response.writeHead(302, { location: "/issuer/discovery-loop" });
        response.end();
      } else if (request.url === "/issuer/.well-known/openid-configuration") {
        const respond = () => {
          response.writeHead(discoveryStatus);
          response.end(JSON.stringify({ issuer, jwks_uri: issuer + "/keys" }));
        };
        if (discoveryDelayMs > 0) setTimeout(respond, discoveryDelayMs);
        else respond();
      } else if (request.url === "/issuer/keys") {
        if (jwksRawResponse !== undefined) {
          response.end(jwksRawResponse);
          return;
        }
        if (jwksResponseOverride !== undefined) {
          response.end(JSON.stringify(jwksResponseOverride));
          return;
        }
        const rsaJwk = keys[active]!.publicKey.export({ format: "jwk" });
        const ecJwks = ecKeys.map((key, index) => ({
          ...key.publicKey.export({ format: "jwk" }),
          kid: `ec-key-${index}`,
          alg: ["ES256", "ES384", "ES512"][index],
          use: "sig",
          key_ops: ["verify"],
        }));
        response.end(JSON.stringify({ keys: [
          { ...rsaJwk, kid: "wrong-use", use: "enc" },
          { ...rsaJwk, kid: "wrong-key-ops-type", key_ops: "verify" },
          { ...rsaJwk, kid: "wrong-key-ops", key_ops: ["sign"] },
          { ...rsaJwk, kid: "wrong-algorithm", alg: "RS512" },
          { ...rsaJwk, kid: `key-${active}`, use: "sig", key_ops: ["verify"], alg: "RS256" },
          { ...rsaJwk, kid: `ps-key-${active}`, use: "sig", key_ops: ["verify"], alg: "PS256" },
          ...["RS384", "RS512", "PS384", "PS512"].map((alg) => ({
            ...rsaJwk,
            kid: `${alg.toLowerCase()}-key-${active}`,
            use: "sig",
            key_ops: ["verify"],
            alg,
          })),
          { ...rsaJwk, kid: `key-${active}-without-metadata` },
          ...ecJwks,
        ] }));
      } else { response.writeHead(404); response.end(); }
    });
    await new Promise<void>((resolve) => server!.listen(0, "127.0.0.1", resolve));
    const address = server.address();
    assert.ok(address !== null && typeof address !== "string");
    issuer = `https://127.0.0.1:${address.port}/issuer`;
    const config = (prefix: string, discoveryURL?: string) => ({ apiVersion: "apiserver.config.k8s.io/v1", kind: "AuthenticationConfiguration",
      anonymous: { enabled: true, conditions: [{ path: "/healthz" }] },
      jwt: [{ issuer: { url: issuer, certificateAuthority: cert, audiences: ["api"], ...(discoveryURL === undefined ? {} : { discoveryURL }) },
        claimValidationRules: [{ claim: "tenant", requiredValue: "team" }, { expression: "claims.email_verified == true" },
          { expression: "claims.?groups.orValue([]).existsOne(group, group.lowerAscii() == group) || ['team', claims.tenant].isSorted()" }],
        claimMappings: { username: { claim: "sub", prefix }, groups: { claim: "groups", prefix: "team:" },
          uid: { claim: "uid" }, extra: [{ key: "example.com/department", valueExpression: "claims.department" }] },
        userValidationRules: [{ expression: `user.username.startsWith('${prefix}')` }] }] });
    await writeFile(configPath, JSON.stringify(config("oidc:")));
    discoveryStatus = 503;
    const failedInitialize = new StructuredJwtAuthenticator({ configFile: configPath });
    await assert.rejects(failedInitialize.initialize());
    failedInitialize.close();
    discoveryStatus = 200;
    authenticator = new StructuredJwtAuthenticator({ configFile: configPath });
    assert.deepEqual(authenticator.anonymousConfiguration, { enabled: true, conditions: ["/healthz"] });
    await authenticator.initialize();
    context.mock.method(console, "error", () => {});
    const reload = authenticator as unknown as { reload(): Promise<void> };
    await reload.reload();
    await writeFile(configPath, "{");
    await reload.reload();
    await writeFile(configPath, JSON.stringify(config("oidc:")));
    await reload.reload();

    const claims = { iss: issuer, sub: "alice", aud: ["api"], exp: Math.floor(Date.now() / 1000) + 600,
      tenant: "team", email_verified: true, groups: ["developers"], uid: "alice-uid", department: "engineering" };
    const first = token(keys[0]!.privateKey, "key-0", claims);
    const expected = { user: { username: "oidc:alice", uid: "alice-uid", groups: ["team:developers", "system:authenticated"],
      extra: { "example.com/department": ["engineering"] } }, audiences: ["api"] };
    const rejectJwksConfiguration = async (value: unknown, error: RegExp): Promise<void> => {
      jwksRawResponse = undefined;
      jwksResponseOverride = value;
      await writeFile(redirectConfigPath, JSON.stringify(config("bad-jwks:")));
      const invalidJwksAuthenticator = new StructuredJwtAuthenticator({ configFile: redirectConfigPath });
      try { await assert.rejects(invalidJwksAuthenticator.initialize(), error); }
      finally { invalidJwksAuthenticator.close(); }
    };
    await rejectJwksConfiguration({ keys: {} }, /must contain a keys array/);
    await rejectJwksConfiguration(null, /must be a JSON object/);
    await rejectJwksConfiguration({ keys: [null, keys[0]!.privateKey.export({ format: "jwk" }), { kty: "RSA", kid: "invalid" }] },
      /contains no usable public signing keys/);
    jwksResponseOverride = undefined;
    jwksRawResponse = "not JSON";
    await writeFile(redirectConfigPath, JSON.stringify(config("invalid-json:")));
    const invalidJsonAuthenticator = new StructuredJwtAuthenticator({ configFile: redirectConfigPath });
    try { await assert.rejects(invalidJsonAuthenticator.initialize(), /JSON|Unexpected/); }
    finally { invalidJsonAuthenticator.close(); }
    jwksRawResponse = JSON.stringify({ keys: [], padding: "x".repeat(2 * 1024 * 1024) });
    await writeFile(redirectConfigPath, JSON.stringify(config("large-jwks:")));
    const oversizedAuthenticator = new StructuredJwtAuthenticator({ configFile: redirectConfigPath });
    try { await assert.rejects(oversizedAuthenticator.initialize(), /response exceeds 2 MiB/); }
    finally { oversizedAuthenticator.close(); }
    jwksRawResponse = undefined;
    for (const [path, error] of [
      ["/invalid-redirect", /invalid redirect URL/],
      ["/insecure-redirect", /must use HTTPS without credentials/],
      ["/credential-redirect", /must use HTTPS without credentials/],
    ] as const) {
      await writeFile(redirectConfigPath, JSON.stringify(config("invalid-redirect:", issuer + path)));
      const invalidRedirectAuthenticator = new StructuredJwtAuthenticator({ configFile: redirectConfigPath });
      try { await assert.rejects(invalidRedirectAuthenticator.initialize(), error); }
      finally { invalidRedirectAuthenticator.close(); }
    }
    await writeFile(redirectConfigPath, JSON.stringify(config("redirect:", issuer + "/redirect-discovery")));
    const redirectedAuthenticator = new StructuredJwtAuthenticator({ configFile: redirectConfigPath });
    try {
      await redirectedAuthenticator.initialize();
      assert.equal((await redirectedAuthenticator.authenticate(first))?.user.username, "redirect:alice");
    } finally { redirectedAuthenticator.close(); }
    await writeFile(loopConfigPath, JSON.stringify(config("loop:", issuer + "/discovery-loop")));
    const loopingAuthenticator = new StructuredJwtAuthenticator({ configFile: loopConfigPath });
    try { await assert.rejects(loopingAuthenticator.initialize(), /redirected too many times/); }
    finally { loopingAuthenticator.close(); }
    assert.deepEqual(await authenticator.authenticate(first, ["api"]), expected);
    assert.deepEqual(await authenticator.authenticate(token(keys[0]!.privateKey, undefined, claims)), expected);
    const nowSeconds = Math.floor(Date.now() / 1000);
    assert.deepEqual(await authenticator.authenticate(token(keys[0]!.privateKey, "key-0", { ...claims, aud: "api", nbf: nowSeconds })), expected);
    assert.equal(await authenticator.authenticate(token(keys[1]!.privateKey, "key-0", claims)), undefined);
    for (const algorithm of ["PS256", "PS384", "PS512", "RS384", "RS512"]) {
      const kid = algorithm === "PS256" ? "ps-key-0" : `${algorithm.toLowerCase()}-key-0`;
      assert.deepEqual(await authenticator.authenticate(
        tokenWithAlgorithm(keys[0]!.privateKey, kid, algorithm, claims),
      ), expected);
    }
    for (const [index, algorithm] of ["ES256", "ES384", "ES512"].entries()) {
      assert.deepEqual(await authenticator.authenticate(tokenWithAlgorithm(
        ecKeys[index]!.privateKey,
        `ec-key-${index}`,
        algorithm,
        claims,
      )), expected);
    }
    const expressionConfiguration = config("oidc:");
    const expressionMappings = expressionConfiguration.jwt[0]!.claimMappings as Record<string, unknown>;
    expressionMappings.groups = { expression: "claims.groups" };
    expressionMappings.uid = { expression: "claims.uid" };
    await writeFile(configPath, JSON.stringify(expressionConfiguration));
    await reload.reload();
    const expressionMapped = await authenticator.authenticate(first);
    assert.deepEqual(expressionMapped?.user.groups, ["developers", "system:authenticated"]);
    assert.equal(expressionMapped?.user.uid, "alice-uid");
    const emptyUid = await authenticator.authenticate(token(keys[0]!.privateKey, "key-0", { ...claims, uid: "" }));
    assert.equal(emptyUid?.user.uid, undefined);
    expressionMappings.uid = { expression: "1" };
    await writeFile(configPath, JSON.stringify(expressionConfiguration));
    await reload.reload();
    assert.equal(await authenticator.authenticate(first), undefined);
    await writeFile(configPath, JSON.stringify(config("oidc:")));
    await reload.reload();
    const emailConfiguration = config("email:");
    const emailJwtConfiguration = emailConfiguration.jwt[0]!;
    (emailJwtConfiguration.claimMappings as Record<string, unknown>).username = { claim: "email", prefix: "email:" };
    emailJwtConfiguration.claimValidationRules = [{ expression: "claims.email_verified == true || claims.email_verified == false" }];
    await writeFile(configPath, JSON.stringify(emailConfiguration));
    await reload.reload();
    const emailClaims = { ...claims, email: "alice@example.test" };
    const emailMapped = await authenticator.authenticate(token(keys[0]!.privateKey, "key-0", emailClaims));
    assert.equal(emailMapped?.user.username, "email:alice@example.test");
    assert.equal(await authenticator.authenticate(token(keys[0]!.privateKey, "key-0", { ...emailClaims, email_verified: false })), undefined);
    const emptyUsernameConfiguration = config("oidc:");
    (emptyUsernameConfiguration.jwt[0]!.claimMappings as Record<string, unknown>).username = { expression: "''" };
    await writeFile(configPath, JSON.stringify(emptyUsernameConfiguration));
    await reload.reload();
    assert.equal(await authenticator.authenticate(first), undefined);
    await writeFile(configPath, JSON.stringify(config("oidc:")));
    await reload.reload();

    assert.equal(await authenticator.authenticate(first, ["other"]), undefined);
    for (const invalidClaims of [
      { ...claims, iss: "https://other-issuer.example" },
      { ...claims, aud: 42 },
      { ...claims, aud: ["api", 42] },
      { ...claims, aud: [] },
      { ...claims, aud: "other" },
      { ...claims, exp: "later" },
      { ...claims, exp: 1 },
      { ...claims, nbf: "now" },
      { ...claims, nbf: nowSeconds + 600 },
    ]) {
      assert.equal(await authenticator.authenticate(token(keys[0]!.privateKey, "key-0", invalidClaims)), undefined);
    }
    assert.equal(await authenticator.authenticate(tokenWithAlgorithm(keys[0]!.privateKey, "key-0", "none", claims)), undefined);
    for (const invalidMappingClaims of [
      { ...claims, sub: 7 },
      { ...claims, sub: "" },
      { ...claims, groups: 7 },
      { ...claims, uid: 7 },
      { ...claims, department: 7 },
    ]) {
      assert.equal(await authenticator.authenticate(token(keys[0]!.privateKey, "key-0", invalidMappingClaims)), undefined);
    }
    assert.deepEqual((await authenticator.authenticate(token(keys[0]!.privateKey, "key-0", { ...claims, groups: "developers" })))?.user.groups,
      ["team:developers", "system:authenticated"]);
    assert.deepEqual((await authenticator.authenticate(token(keys[0]!.privateKey, "key-0", { ...claims, groups: [], uid: "" })))?.user,
      { username: "oidc:alice", groups: ["system:authenticated"], extra: { "example.com/department": ["engineering"] } });
    assert.equal(await authenticator.authenticate(token(keys[0]!.privateKey, "key-0", { ...claims, tenant: "other" })), undefined);
    assert.equal(await authenticator.authenticate(token(keys[0]!.privateKey, "key-0", { ...claims, email_verified: false })), undefined);
    assert.equal(await authenticator.authenticate("not-a-token"), undefined);
    const encodePart = (value: unknown): string => Buffer.from(JSON.stringify(value)).toString("base64url");
    const claimsPart = encodePart(claims);
    const headerPart = encodePart({ alg: "RS256", kid: "key-0" });
    const malformedTokens = [
      `A.${claimsPart}.AA`,
      `AB.${claimsPart}.AA`,
      `${headerPart}.A.AA`,
      `${headerPart}.${claimsPart}.A`,
      `${headerPart}.${claimsPart}.`,
      `${encodePart("{")}.${claimsPart}.AA`,
      `${encodePart([])}.${claimsPart}.AA`,
      `${headerPart}.${encodePart([])}.AA`,
      `${encodePart({ alg: "RS256", b64: false })}.${claimsPart}.AA`,
      `${encodePart({ alg: "RS256", crit: [] })}.${claimsPart}.AA`,
      `${encodePart({ alg: "RS256", kid: 7 })}.${claimsPart}.AA`,
    ];
    for (const malformedToken of malformedTokens) {
      assert.equal(await authenticator.authenticate(malformedToken), undefined);
    }

    active = 1;
    const rotated = token(keys[1]!.privateKey, "key-1", claims);
    assert.deepEqual(await authenticator.authenticate(rotated), expected);
    await writeFile(configPath, JSON.stringify(config("new:")));
    await reload.reload();
    const mapped = await authenticator.authenticate(rotated);
    assert.equal(mapped?.user.username, "new:alice");

    discoveryStatus = 503;
    await writeFile(configPath, JSON.stringify(config("later:")));
    await reload.reload();
    assert.equal((await authenticator.authenticate(rotated))?.user.username, "new:alice");
    discoveryStatus = 200;
    await reload.reload();
    assert.equal((await authenticator.authenticate(rotated))?.user.username, "later:alice");

    const changedAnonymousConfiguration = { ...config("blocked:"), anonymous: { enabled: false, conditions: [] } };
    await writeFile(configPath, JSON.stringify(changedAnonymousConfiguration));
    await reload.reload();
    assert.equal((await authenticator.authenticate(rotated))?.user.username, "later:alice");

    const rejectedUserConfiguration = config("later:");
    rejectedUserConfiguration.jwt[0]!.userValidationRules = [{ expression: "false" }];
    await writeFile(configPath, JSON.stringify(rejectedUserConfiguration));
    await reload.reload();
    assert.equal(await authenticator.authenticate(rotated), undefined);

    await rm(configPath);
    await reload.reload();
    discoveryDelayMs = 50;
    await writeFile(configPath, JSON.stringify(config("closing:")));
    const closingReload = reload.reload();
    authenticator.close();
    await closingReload;
    authenticator.close();
    await reload.reload();
  } finally {
    authenticator?.close();
    if (server !== undefined) {
      server.closeAllConnections();
      await new Promise<void>((resolve, reject) => server!.close((error) => error ? reject(error) : resolve()));
    }
    await rm(dir, { recursive: true, force: true });
  }
});

test("structured JWT configuration validates mappings and issuer settings", async () => {
  const dir = await mkdtemp(join(tmpdir(), "structured-jwt-config-"));
  const path = join(dir, "config.json");
  const issuer = { url: "https://issuer.example.test", audiences: ["api"] };
  const base = { apiVersion: "apiserver.config.k8s.io/v1", kind: "AuthenticationConfiguration",
    jwt: [{ issuer, claimMappings: { username: { claim: "sub", prefix: "oidc:" } } }] };
  const cases: Array<[unknown, RegExp]> = [
    [{ ...base, apiVersion: "v1" }, /authentication configuration must use/],
    [{ ...base, jwt: [base.jwt[0], base.jwt[0]] }, /duplicate issuer/],
    [{ ...base, jwt: [{ ...base.jwt[0], issuer: { ...issuer, url: "http://issuer.example.test" } }] }, /HTTPS URL/],
    [{ ...base, jwt: [{ ...base.jwt[0], issuer: { ...issuer, audiences: ["api", "other"] } }] }, /MatchAny/],
    [{ ...base, jwt: [{ issuer, claimMappings: { username: { claim: "sub" } } }] }, /prefix is required/],
    [{ ...base, jwt: [{ issuer, claimMappings: { username: { claim: "email", prefix: "" } } }] }, /email_verified/],
    [{ ...base, anonymous: { enabled: false, conditions: [{ path: "/healthz" }] } }, /require enabled/],
  ];
  try {
    for (const [config, error] of cases) {
      await writeFile(path, JSON.stringify(config));
      assert.throws(() => new StructuredJwtAuthenticator({ configFile: path }), error);
    }
    await writeFile(path, JSON.stringify(base));
    assert.throws(() => new StructuredJwtAuthenticator({ configFile: path, serviceAccountIssuers: [issuer.url] }), /ServiceAccount issuer/);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("structured JWT reload retries use bounded exponential backoff", async (context) => {
  const dir = await mkdtemp(join(tmpdir(), "structured-jwt-retry-"));
  const path = join(dir, "config.json");
  const issuer = { url: "https://issuer.example.test", audiences: ["api"] };
  const config = { apiVersion: "apiserver.config.k8s.io/v1", kind: "AuthenticationConfiguration",
    jwt: [{ issuer, claimMappings: { username: { claim: "sub", prefix: "oidc:" } } }] };
  await writeFile(path, JSON.stringify(config));
  context.mock.method(console, "error", () => {});
  context.mock.timers.enable({ apis: ["setTimeout"] });
  const authenticator = new StructuredJwtAuthenticator({ configFile: path });
  const internals = authenticator as unknown as {
    scheduleReloadRetry(): void;
    reload(): Promise<void>;
    reloadRetryDelayMs: number;
    reloadRetryTimer: ReturnType<typeof setTimeout> | undefined;
  };
  try {
    internals.scheduleReloadRetry();
    assert.equal(internals.reloadRetryDelayMs, 10_000);
    context.mock.timers.tick(5_000);
    await internals.reload();
    assert.equal(internals.reloadRetryTimer, undefined);

    internals.scheduleReloadRetry();
    assert.equal(internals.reloadRetryDelayMs, 20_000);
    context.mock.timers.tick(10_000);
    await internals.reload();
    assert.equal(internals.reloadRetryTimer, undefined);

    internals.scheduleReloadRetry();
    authenticator.close();
    assert.equal(internals.reloadRetryTimer, undefined);
    context.mock.timers.tick(60_000);
  } finally {
    authenticator.close();
    await rm(dir, { recursive: true, force: true });
  }
});

test("structured JWT reload contains a one-time logging failure", async (context) => {
  const dir = await mkdtemp(join(tmpdir(), "structured-jwt-log-failure-"));
  const path = join(dir, "config.json");
  const config = { apiVersion: "apiserver.config.k8s.io/v1", kind: "AuthenticationConfiguration",
    jwt: [{ issuer: { url: "https://issuer.example.test", audiences: ["api"] },
      claimMappings: { username: { claim: "sub", prefix: "oidc:" } } }] };
  await writeFile(path, JSON.stringify(config));
  const authenticator = new StructuredJwtAuthenticator({ configFile: path });
  const internals = authenticator as unknown as { reload(): Promise<void> };
  let logCalls = 0;
  context.mock.method(console, "error", () => {
    logCalls += 1;
    if (logCalls === 1) throw new Error("temporary logger failure");
  });
  try {
    await writeFile(path, "{");
    await internals.reload();
    assert.equal(logCalls, 2);
  } finally {
    authenticator.close();
    await rm(dir, { recursive: true, force: true });
  }
});
