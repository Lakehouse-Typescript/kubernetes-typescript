import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { createServer as createHttpsServer } from "node:https";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { ApiError } from "../src/api/errors.js";
import { KubeconfigWebhookClient, TokenWebhookAuthenticator } from "../src/auth/token-webhook.js";

const opensslAvailable = spawnSync("openssl", ["version"], { stdio: "ignore" }).status === 0;

function kubeconfig(server: string, user?: Record<string, unknown>, clusterOptions: Record<string, unknown> = {}) {
  return { apiVersion: "v1", kind: "Config", "current-context": "webhook",
    contexts: [{ name: "webhook", context: { cluster: "review", ...(user === undefined ? {} : { user: "client" }) } }],
    clusters: [{ name: "review", cluster: { server, ...clusterOptions } }],
    ...(user === undefined ? {} : { users: [{ name: "client", user }] }) };
}

test("token webhook reviews share requests, cache results and respect audiences", async () => {
  const dir = await mkdtemp(join(tmpdir(), "token-webhook-"));
  const config = join(dir, "config.json");
  const requests: Array<{ body: Record<string, unknown>; authorization?: string }> = [];
  let mode: "valid" | "denied" | "invalid" | "unavailable" | "legacy" | "audience" | "invalid-audiences" | "invalid-user" = "valid";
  const server = createServer((request, response) => {
    const chunks: Buffer[] = [];
    request.on("data", (chunk: Buffer) => chunks.push(chunk));
    request.on("end", () => {
      const body = JSON.parse(Buffer.concat(chunks).toString()) as Record<string, unknown>;
      requests.push({ body, authorization: request.headers.authorization });
      response.setHeader("content-type", "application/json");
      if (mode === "unavailable") { response.writeHead(503).end(); return; }
      if (mode === "invalid") { response.end(JSON.stringify({ kind: "Unexpected" })); return; }
      const status = mode === "denied" ? { authenticated: false }
        : mode === "legacy" ? { authenticated: true, user: { username: "legacy" } }
          : mode === "audience" ? { authenticated: true, audiences: ["api"], user: { username: "audience-user" } }
            : mode === "invalid-audiences" ? { authenticated: true, audiences: "api", user: { username: "alice" } }
              : mode === "invalid-user" ? { authenticated: true, user: { username: "" } }
                : { authenticated: true, audiences: ["api"],
                  user: { username: "alice", uid: "user-uid", groups: ["team"], extra: { department: ["engineering"] } } };
      response.end(JSON.stringify({ apiVersion: body.apiVersion, kind: "TokenReview", status }));
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address !== null && typeof address !== "string");
  const url = `http://127.0.0.1:${address.port}/review`;
  try {
    await writeFile(config, JSON.stringify(kubeconfig(url, { token: "fixture-client" })));
    const auth = new TokenWebhookAuthenticator({ configFile: config, apiAudiences: ["api"], version: "v1" });
    const [first, second] = await Promise.all([auth.authenticate("fixture-user"), auth.authenticate("fixture-user")]);
    assert.deepEqual(first, { user: { username: "alice", uid: "user-uid", groups: ["team", "system:authenticated"],
      extra: { department: ["engineering"] } }, audiences: ["api"] });
    assert.deepEqual(second, first);
    assert.notEqual(second?.user.groups, first?.user.groups);
    assert.equal(requests.length, 1);
    assert.equal(requests[0]?.authorization, "Bearer fixture-client");
    assert.deepEqual(requests[0]?.body.spec, { token: "fixture-user", audiences: ["api"] });
    assert.equal(await auth.authenticate("fixture-user", ["other"]), undefined);
    mode = "denied";
    assert.equal(await auth.authenticate("fixture-denied"), undefined);
    const count = requests.length;
    assert.equal(await auth.authenticate("fixture-denied"), undefined);
    assert.equal(requests.length, count);
    mode = "invalid";
    await assert.rejects(auth.authenticate("fixture-invalid"), (error: unknown) => error instanceof ApiError && error.reason === "ServiceUnavailable");
    mode = "unavailable";
    await assert.rejects(auth.authenticate("fixture-retry"), (error: unknown) => error instanceof ApiError && error.reason === "ServiceUnavailable");
    mode = "valid";
    assert.equal((await auth.authenticate("fixture-retry"))?.user.username, "alice");
    const client = new KubeconfigWebhookClient(config);
    assert.equal((await client.postJson({ apiVersion: "authentication.k8s.io/v1", kind: "TokenReview", spec: {} }) as { kind: string }).kind, "TokenReview");

    mode = "legacy";
    const noAudienceAuth = new TokenWebhookAuthenticator({ configFile: config, apiAudiences: [], cacheTtlMs: 0, version: "v1beta1" });
    const beforeLegacy = requests.length;
    assert.deepEqual(await noAudienceAuth.authenticate("legacy-token"), {
      user: { username: "legacy", groups: ["system:authenticated"] }, audiences: [],
    });
    assert.deepEqual(requests[beforeLegacy]?.body, { apiVersion: "authentication.k8s.io/v1beta1", kind: "TokenReview",
      spec: { token: "legacy-token" } });
    assert.equal(await noAudienceAuth.authenticate("legacy-token", ["other"]), undefined);
    assert.equal(requests.length, beforeLegacy + 2);

    mode = "audience";
    assert.deepEqual((await noAudienceAuth.authenticate("response-audiences"))?.audiences, ["api"]);
    mode = "invalid-audiences";
    await assert.rejects(noAudienceAuth.authenticate("invalid-audiences"), (error: unknown) => error instanceof ApiError);
    mode = "invalid-user";
    await assert.rejects(noAudienceAuth.authenticate("invalid-user"), (error: unknown) => error instanceof ApiError);
  } finally {
    server.closeAllConnections();
    await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(dir, { recursive: true, force: true });
  }
});

test("webhook kubeconfig validates credential combinations and supports exec credentials", async () => {
  const dir = await mkdtemp(join(tmpdir(), "webhook-config-"));
  const config = join(dir, "config.json");
  const server = createServer((request, response) => {
    assert.equal(request.headers.authorization, "Bearer fixture-exec");
    request.resume();
    response.end(JSON.stringify({ apiVersion: "authentication.k8s.io/v1beta1", kind: "TokenReview", status: {
      authenticated: true, user: { username: "alice" },
    } }));
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address !== null && typeof address !== "string");
  const url = `http://127.0.0.1:${address.port}/review`;
  let requests = 0;
  server.removeAllListeners("request");
  server.on("request", (request, response) => {
    requests += 1;
    assert.equal(request.headers.authorization, "Bearer fixture-exec");
    request.resume();
    if (requests === 1) { response.writeHead(401).end(); return; }
    response.end(JSON.stringify({ apiVersion: "authentication.k8s.io/v1beta1", kind: "TokenReview", status: {
      authenticated: true, user: { username: "alice" },
    } }));
  });
  try {
    for (const user of [{ username: "client" }, { "client-certificate-data": "YQ==" }, { "auth-provider": {} },
      { exec: { command: process.execPath, apiVersion: "client.authentication.k8s.io/v1", interactiveMode: "Always" } }]) {
      await writeFile(config, JSON.stringify(kubeconfig(url, user)));
      assert.throws(() => new TokenWebhookAuthenticator({ configFile: config }));
    }
    const output = JSON.stringify({ apiVersion: "client.authentication.k8s.io/v1", kind: "ExecCredential", status: {
      token: "fixture-exec", expirationTimestamp: new Date(Date.now() + 60_000).toISOString(),
    } });
    const execScript = `const info = JSON.parse(process.env.KUBERNETES_EXEC_INFO || "{}");
      if (process.env.EXEC_TEST !== "passed" || info.spec?.cluster?.config?.clusterKey !== "clusterValue") process.exit(2);
      process.stdout.write(${JSON.stringify(output)})`;
    await writeFile(config, JSON.stringify(kubeconfig(url, { exec: { command: process.execPath,
      args: ["-e", execScript], apiVersion: "client.authentication.k8s.io/v1", interactiveMode: "Never",
      env: [{ name: "EXEC_TEST", value: "passed" }], provideClusterInfo: true } }, {
      extensions: [{ name: "client.authentication.k8s.io/exec", extension: { clusterKey: "clusterValue" } }],
    })));
    const auth = new TokenWebhookAuthenticator({ configFile: config });
    assert.equal((await auth.authenticate("fixture-user"))?.user.username, "alice");
    assert.equal(requests, 2);
    assert.equal((await auth.authenticate("fixture-user-again"))?.user.username, "alice");
    assert.equal(requests, 3);
  } finally {
    server.closeAllConnections();
    await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(dir, { recursive: true, force: true });
  }
});

test("token webhook validates kubeconfig shapes and paired TLS settings", async () => {
  const dir = await mkdtemp(join(tmpdir(), "webhook-shapes-"));
  const config = join(dir, "config.json");
  const httpsUrl = "https://webhook.example.test/review";
  const validExec = { command: process.execPath, apiVersion: "client.authentication.k8s.io/v1beta1" };
  const invalid: Array<[string, unknown, RegExp]> = [
    ["invalid document", { ...kubeconfig(httpsUrl), kind: "List" }, /must be a v1 Config/],
    ["missing current context", { ...kubeconfig(httpsUrl), "current-context": "" }, /current-context/],
    ["contexts are not an array", { ...kubeconfig(httpsUrl), contexts: {} }, /contexts must be an array/],
    ["named context is missing", { ...kubeconfig(httpsUrl), contexts: [] }, /no contexts entry/],
    ["context is not an object", { ...kubeconfig(httpsUrl), contexts: [{ name: "webhook", context: "bad" }] }, /context must be an object/],
    ["context has no cluster", { ...kubeconfig(httpsUrl), contexts: [{ name: "webhook", context: {} }] }, /context requires a cluster/],
    ["named cluster is missing", { ...kubeconfig(httpsUrl), clusters: [] }, /no clusters entry/],
    ["cluster is not an object", { ...kubeconfig(httpsUrl), clusters: [{ name: "review", cluster: [] }] }, /cluster must be an object/],
    ["server is absent", { ...kubeconfig(httpsUrl), clusters: [{ name: "review", cluster: {} }] }, /cluster requires a server/],
    ["server URL is malformed", kubeconfig("https://["), /must be a valid URL/],
    ["server URL uses an unsupported protocol", kubeconfig("ftp://webhook.example.test/review"), /must be an HTTP or HTTPS URL/],
    ["server URL contains credentials", kubeconfig("https://user:pass@webhook.example.test/review"), /without credentials or a fragment/],
    ["TLS verification flag is invalid", kubeconfig(httpsUrl, undefined, { "insecure-skip-tls-verify": "true" }), /must be a boolean/],
    ["HTTP server has a CA bundle", kubeconfig("http://webhook.example.test/review", undefined,
      { "certificate-authority-data": "YQ==" }), /TLS settings.*require an HTTPS server/],
    ["exec API version is invalid", kubeconfig(httpsUrl, { exec: { ...validExec, apiVersion: "v2" } }), /exec apiVersion must be/],
    ["exec arguments are invalid", kubeconfig(httpsUrl, { exec: { ...validExec, args: [1] } }), /args must be an array of strings/],
    ["exec environment is invalid", kubeconfig(httpsUrl, { exec: { ...validExec, env: "PATH" } }), /env must be an array/],
    ["exec environment entry is invalid", kubeconfig(httpsUrl, { exec: { ...validExec, env: [{ name: "", value: "x" }] } }), /requires string name and value/],
    ["v1 exec requires interactive mode", kubeconfig(httpsUrl, { exec: { ...validExec,
      apiVersion: "client.authentication.k8s.io/v1" } }), /interactiveMode is required/],
    ["exec interactive mode is invalid", kubeconfig(httpsUrl, { exec: { ...validExec, interactiveMode: "Sometimes" } }), /interactiveMode must be/],
    ["cluster-info flag is invalid", kubeconfig(httpsUrl, { exec: { ...validExec, provideClusterInfo: "yes" } }), /provideClusterInfo must be a boolean/],
    ["exec credentials conflict with static credentials", kubeconfig(httpsUrl, { token: "static", exec: { ...validExec } }), /combined with static user credentials/],
    ["client certificate data is incomplete", kubeconfig(httpsUrl, { "client-certificate-data": "YQ==" }), /requires both client-certificate and client-key/],
    ["HTTP client certificates are rejected", kubeconfig("http://webhook.example.test/review", {
      "client-certificate-data": "YQ==", "client-key-data": "Yg==",
    }), /client certificates require an HTTPS server/],
    ["basic authentication requires both fields", kubeconfig(httpsUrl, { username: "client" }), /requires both username and password/],
    ["empty token is rejected", kubeconfig(httpsUrl, { token: "" }), /user.token must be a non-empty string/],
  ];
  try {
    for (const [name, value, message] of invalid) {
      await writeFile(config, JSON.stringify(value));
      assert.throws(() => new TokenWebhookAuthenticator({ configFile: config }), message, name);
    }

    await writeFile(config, "apiVersion: [");
    assert.throws(() => new TokenWebhookAuthenticator({ configFile: config }), /could not read token webhook kubeconfig/);

    await writeFile(join(dir, "ca.crt"), "ca");
    await writeFile(join(dir, "client.crt"), "certificate");
    await writeFile(join(dir, "client.key"), "key");
    await writeFile(config, JSON.stringify(kubeconfig(httpsUrl, {
      "client-certificate": "client.crt", "client-key": "client.key", username: "client", password: "secret",
    }, { "certificate-authority": "ca.crt", "tls-server-name": "tls.example.test", "insecure-skip-tls-verify": true })));
    assert.doesNotThrow(() => new TokenWebhookAuthenticator({ configFile: config }));
  } finally { await rm(dir, { recursive: true, force: true }); }
});

test("token webhook reads outbound credentials and enforces response and timeout bounds", async () => {
  const dir = await mkdtemp(join(tmpdir(), "webhook-transport-"));
  const config = join(dir, "config.json");
  const tokenFile = join(dir, "token.txt");
  const authorizations: Array<string | undefined> = [];
  let mode: "ok" | "unauthorized" | "invalid-json" | "large-header" | "large-stream" | "aborted" | "timeout" = "ok";
  const server = createServer((request, response) => {
    request.resume();
    authorizations.push(request.headers.authorization);
    if (mode === "timeout") return;
    if (mode === "unauthorized") { response.writeHead(401).end(); return; }
    if (mode === "invalid-json") { response.end("{"); return; }
    if (mode === "large-header") { response.writeHead(200, { "content-length": "1048577" }).end(); return; }
    if (mode === "large-stream") {
      response.writeHead(200, { "transfer-encoding": "chunked" });
      response.write(Buffer.alloc(1_048_577, 65));
      response.end();
      return;
    }
    if (mode === "aborted") {
      response.writeHead(200, { "content-length": "100" });
      response.write("short");
      response.destroy();
      return;
    }
    response.end(JSON.stringify({ ok: true }));
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address !== null && typeof address !== "string");
  const url = `http://127.0.0.1:${address.port}/review`;
  try {
    await writeFile(tokenFile, "file-token\n");
    await writeFile(config, JSON.stringify(kubeconfig(url, { token: "fallback-token", tokenFile: "token.txt" })));
    const tokenAuth = new TokenWebhookAuthenticator({ configFile: config });
    await tokenAuth.postJson({ kind: "TokenReview" });
    assert.equal(authorizations.at(-1), "Bearer file-token");
    await rm(tokenFile);
    await tokenAuth.postJson({ kind: "TokenReview" });
    assert.equal(authorizations.at(-1), "Bearer fallback-token");

    await writeFile(config, JSON.stringify(kubeconfig(url, { username: "client", password: "secret" })));
    await new TokenWebhookAuthenticator({ configFile: config }).postJson({ kind: "TokenReview" });
    assert.equal(authorizations.at(-1), "Basic " + Buffer.from("client:secret").toString("base64"));

    await writeFile(config, JSON.stringify(kubeconfig(url)));
    const transport = new TokenWebhookAuthenticator({ configFile: config, timeoutMs: 10 });
    for (const failure of ["unauthorized", "invalid-json", "large-header", "large-stream", "aborted", "timeout"] as const) {
      mode = failure;
      await assert.rejects(transport.postJson({ kind: "TokenReview" }), (error: unknown) => error instanceof ApiError);
    }
  } finally {
    server.closeAllConnections();
    await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(dir, { recursive: true, force: true });
  }
});

test("exec credential providers reject failed, malformed and expired credentials", async () => {
  const dir = await mkdtemp(join(tmpdir(), "webhook-exec-errors-"));
  const config = join(dir, "config.json");
  const validApiVersion = "client.authentication.k8s.io/v1beta1";
  const cases: Array<[string, string | undefined]> = [
    ["process failure", undefined, undefined],
    ["invalid JSON", "not-json", undefined],
    ["wrong response version", JSON.stringify({ apiVersion: "v1", kind: "ExecCredential", status: { token: "x" } }), undefined],
    ["invalid token type", JSON.stringify({ apiVersion: validApiVersion, kind: "ExecCredential", status: { token: 42 } }), undefined],
    ["incomplete TLS identity", JSON.stringify({ apiVersion: validApiVersion, kind: "ExecCredential", status: { clientCertificateData: "cert" } }), undefined],
    ["missing credentials", JSON.stringify({ apiVersion: validApiVersion, kind: "ExecCredential", status: {} }), undefined],
    ["invalid expiration", JSON.stringify({ apiVersion: validApiVersion, kind: "ExecCredential", status: {
      token: "x", expirationTimestamp: "not-a-date",
    } }), undefined],
    ["expired credentials", JSON.stringify({ apiVersion: validApiVersion, kind: "ExecCredential", status: {
      token: "x", expirationTimestamp: new Date(Date.now() - 60_000).toISOString(),
    } }), undefined],
  ];
  try {
    for (const [name, output] of cases) {
      const args = output === undefined
        ? ["-e", "process.exit(1)"]
        : ["-e", `process.stdout.write(${JSON.stringify(output)})`];
      await writeFile(config, JSON.stringify(kubeconfig("http://127.0.0.1:1/review", {
        exec: { command: process.execPath, args, apiVersion: validApiVersion },
      })));
      const auth = new TokenWebhookAuthenticator({ configFile: config });
      await assert.rejects(auth.authenticate("provider-error-" + name), (error: unknown) => error instanceof ApiError, name);
    }
  } finally { await rm(dir, { recursive: true, force: true }); }
});

test("token webhook posts through HTTPS with server-name and client TLS settings", {
  skip: !opensslAvailable,
  timeout: 15_000,
}, async () => {
  const dir = await mkdtemp(join(tmpdir(), "webhook-https-"));
  const certificateFile = join(dir, "server.crt");
  const keyFile = join(dir, "server.key");
  const config = join(dir, "config.json");
  execFileSync("openssl", ["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
    "-keyout", keyFile, "-out", certificateFile, "-days", "1", "-subj", "/CN=webhook.example.test",
    "-addext", "subjectAltName=DNS:webhook.example.test"], { stdio: "ignore" });
  const server = createHttpsServer({ cert: readFileSync(certificateFile), key: readFileSync(keyFile) }, (request, response) => {
    assert.equal(request.headers.authorization, "Bearer https-token");
    request.resume();
    response.end(JSON.stringify({ ok: true }));
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address !== null && typeof address !== "string");
  try {
    await writeFile(config, JSON.stringify(kubeconfig(`https://127.0.0.1:${address.port}/review`, {
      token: "https-token", "client-certificate": certificateFile, "client-key": keyFile,
    }, { "tls-server-name": "webhook.example.test", "insecure-skip-tls-verify": true })));
    const auth = new TokenWebhookAuthenticator({ configFile: config });
    assert.deepEqual(await auth.postJson({ kind: "TokenReview" }), { ok: true });
  } finally {
    server.closeAllConnections();
    await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(dir, { recursive: true, force: true });
  }
});
