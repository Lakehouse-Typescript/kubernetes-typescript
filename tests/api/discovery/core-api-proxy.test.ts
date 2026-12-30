import assert from "node:assert/strict";
import { execFile, spawnSync } from "node:child_process";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { createServer as createSecureServer } from "node:https";
import { networkInterfaces, tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { once } from "node:events";
import { promisify } from "node:util";
import { gzipSync } from "node:zlib";
import WebSocket, { WebSocketServer } from "ws";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { proxyableAddress, splitProxyName } from "../../../src/server/core-api-proxy.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("proxy names and address boundaries", () => {
  assert.deepEqual(splitProxyName("web"), { scheme: "", name: "web", port: "" });
  assert.deepEqual(splitProxyName("web:8080"), { scheme: "", name: "web", port: "8080" });
  assert.deepEqual(splitProxyName("https:web:443"), { scheme: "https", name: "web", port: "443" });
  assert.throws(() => splitProxyName("file:web:80"));
  for (const address of ["127.0.0.1", "0.0.0.0", "169.254.1.2", "224.0.0.1", "255.255.255.255", "::1", "fe80::1", "ff02::1", "::ffff:127.0.0.1", "bad"]) {
    assert.equal(proxyableAddress(address), false, address);
  }
  for (const address of ["10.0.0.2", "192.168.1.2", "2001:db8::1", "fd00::2"]) assert.equal(proxyableAddress(address), true, address);
});

function localIPv4Address(): string | undefined {
  try {
    return Object.values(networkInterfaces()).flat().find((entry) => entry && !entry.internal && entry.family === "IPv4")?.address;
  } catch (error) {
    // Restricted hosts may deny interface discovery even when loopback works.
    const info = (error as { info?: { syscall?: string; errno?: number } }).info;
    if (info?.syscall === "uv_interface_addresses" && (info.errno === 1 || info.errno === 13)) return undefined;
    throw error;
  }
}

const localAddress = localIPv4Address();
const opensslAvailable = spawnSync("openssl", ["version"], { stdio: "ignore" }).status === 0;

test("HTTPS core proxies accept target certificates while kubelet connections retain verification", {
  skip: localAddress === undefined || !opensslAvailable,
}, async () => {
  const directory = await mkdtemp(join(tmpdir(), "core-proxy-tls-"));
  const cert = join(directory, "server.crt"), key = join(directory, "server.key");
  await promisify(execFile)("openssl", ["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
    "-keyout", key, "-out", cert, "-days", "1", "-subj", "/CN=proxy-test"]);
  const backend = createSecureServer({ cert: await readFile(cert), key: await readFile(key) }, (request, response) => {
    response.setHeader("content-type", "application/json");
    response.end(JSON.stringify({ authorization: request.headers.authorization ?? null }));
  });
  const sockets = new WebSocketServer({ noServer: true });
  backend.on("upgrade", (request, socket, head) => sockets.handleUpgrade(request, socket, head,
    (client) => client.on("message", (data) => client.send(data))));
  await new Promise<void>((resolve) => backend.listen(0, "0.0.0.0", resolve));
  const address = backend.address();
  assert.ok(address !== null && typeof address !== "string");
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  async function insert(plural: string, group: string, name: string, data: Record<string, unknown>, namespaced = true) {
    const resource = registry.getByPlural(plural, group)!;
    await store.create(resource, { apiVersion: resource.apiVersion, kind: resource.kind,
      metadata: { name, ...(namespaced ? { namespace: "default" } : {}) }, ...data });
  }
  await insert("pods", "", "web", { spec: { containers: [] }, status: { podIPs: [{ ip: localAddress }] } });
  await insert("services", "", "web", { spec: { clusterIP: "10.96.0.42", ports: [{ name: "tls", port: 443 }] } });
  await insert("endpointslices", "discovery.k8s.io", "web-1", {
    metadata: { name: "web-1", namespace: "default", labels: { "kubernetes.io/service-name": "web" } },
    addressType: "IPv4", ports: [{ name: "tls", port: address.port, protocol: "TCP" }],
    endpoints: [{ addresses: [localAddress], targetRef: { kind: "Pod", name: "web", namespace: "default" } }],
  });
  await insert("nodes", "", "node", { status: { addresses: [{ type: "InternalIP", address: localAddress }] } }, false);
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "admin-token",
    nodeStreamScheme: "https", nodeStreamPort: address.port, nodeStreamBearerToken: "kubelet-token" });
  await server.listen();
  const api = (server as unknown as { server: { address(): { port: number } } }).server.address();
  const base = "http://127.0.0.1:" + api.port;
  const pod = "/api/v1/namespaces/default/pods/https:web:" + address.port + "/proxy/";
  try {
    for (const path of [pod, "/api/v1/namespaces/default/services/https:web:tls/proxy/"]) {
      const result = await fetch(base + path, { headers: { authorization: "Bearer admin-token" } });
      assert.equal(result.status, 200, await result.clone().text());
      assert.deepEqual(await result.json(), { authorization: null });
    }
    const node = await fetch(base + "/api/v1/nodes/node/proxy/", { headers: { authorization: "Bearer admin-token" } });
    assert.equal(node.status, 503);
    const ws = new WebSocket(base.replace("http:", "ws:") + pod, { headers: { authorization: "Bearer admin-token" } });
    await once(ws, "open");
    const message = once(ws, "message");
    ws.send("secure");
    assert.equal((await message)[0].toString(), "secure");
    ws.close();
    await once(ws, "close");
  } finally {
    await server.close();
    sockets.close();
    await new Promise<void>((resolve) => backend.close(() => resolve()));
    await rm(directory, { recursive: true, force: true });
  }
});

test("core proxies forward HTTP and upgrades with scoped credentials and validated endpoints", { skip: localAddress === undefined }, async () => {
  const ip = localAddress!;
  const directory = await mkdtemp(join(tmpdir(), "core-proxy-"));
  const tokenFile = join(directory, "tokens.csv");
  await writeFile(tokenFile, "reader-token,reader,reader-uid,\n");
  const received: Array<{ url: string; method: string; headers: IncomingMessage["headers"]; body: string }> = [];
  const handleBackend = (request: IncomingMessage, response: ServerResponse): void => {
    let body = "";
    request.setEncoding("utf8");
    request.on("data", (chunk: string) => { body += chunk; });
    request.on("end", () => {
      const record = { url: request.url ?? "", method: request.method ?? "", headers: request.headers, body };
      received.push(record);
      if (record.url === "/html") {
        response.setHeader("content-type", "text/html; charset=utf-8");
        response.setHeader("access-control-allow-origin", "https://backend.example");
        response.end('<a href="/rewriteme">test</a>');
        return;
      }
      if (record.url === "/redirect") {
        response.writeHead(302, { location: "/rewriteme?x=1" });
        response.end();
        return;
      }
      if (record.url === "/gzip") {
        const content = gzipSync('<a href="/compressed">test</a>');
        response.writeHead(200, { "content-type": "text/html", "content-encoding": "gzip", "content-length": content.length });
        response.end(content);
        return;
      }
      response.setHeader("content-type", "application/json");
      response.end(JSON.stringify(record));
    });
  };
  const backend = createServer(handleBackend);
  const otherBackend = createServer(handleBackend);
  const sockets = new WebSocketServer({ noServer: true });
  backend.on("upgrade", (request, socket, head) => {
    received.push({ url: request.url ?? "", method: request.method ?? "", headers: request.headers, body: "" });
    sockets.handleUpgrade(request, socket, head, (client) => client.on("message", (data) => client.send(data)));
  });
  const listen = async (server: Server): Promise<number> => {
    await new Promise<void>((resolve) => server.listen(0, "0.0.0.0", resolve));
    const address = server.address();
    assert.ok(address !== null && typeof address !== "string");
    return address.port;
  };
  const port = await listen(backend);
  const otherPort = await listen(otherBackend);
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  async function insert(plural: string, group: string, name: string, data: Record<string, unknown>, namespaced = true) {
    const resource = registry.getByPlural(plural, group)!;
    await store.create(resource, { apiVersion: resource.apiVersion, kind: resource.kind,
      metadata: { name, ...(namespaced ? { namespace: "default" } : {}) }, ...data });
  }
  await insert("pods", "", "web", { spec: { containers: [{ name: "web", ports: [{ containerPort: port }] }] },
    status: { podIPs: [{ ip }] } });
  await insert("pods", "", "loopback", { spec: { containers: [] }, status: { podIPs: [{ ip: "127.0.0.1" }] } });
  await insert("services", "", "web", { spec: { clusterIP: "10.96.0.42", ports: [{ name: "web", port: 80 }] } });
  await insert("services", "", "invalid", { spec: { ports: [{ name: "web", port: 80 }] } });
  const endpoint = { addresses: [ip], conditions: { ready: true }, targetRef: { kind: "Pod", name: "web", namespace: "default" } };
  await insert("endpointslices", "discovery.k8s.io", "web-1", {
    metadata: { name: "web-1", namespace: "default", labels: { "kubernetes.io/service-name": "web" } },
    addressType: "IPv4", ports: [{ name: "web", port, protocol: "TCP" }], endpoints: [endpoint],
  });
  await insert("endpointslices", "discovery.k8s.io", "invalid-1", {
    metadata: { name: "invalid-1", namespace: "default", labels: { "kubernetes.io/service-name": "invalid" } },
    addressType: "IPv4", ports: [{ name: "web", port, protocol: "TCP" }],
    endpoints: [{ ...endpoint, targetRef: { kind: "Pod", name: "web", namespace: "other" } }],
  });
  await insert("nodes", "", "node", { status: { addresses: [{ type: "InternalIP", address: ip }] } }, false);
  await insert("clusterroles", "rbac.authorization.k8s.io", "proxy-reader", {
    rules: [{ apiGroups: [""], resources: ["pods/proxy"], verbs: ["get"] }],
  }, false);
  await insert("clusterrolebindings", "rbac.authorization.k8s.io", "proxy-reader", {
    roleRef: { apiGroup: "rbac.authorization.k8s.io", kind: "ClusterRole", name: "proxy-reader" },
    subjects: [{ kind: "User", name: "reader" }],
  }, false);
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "admin-token", tokenAuthFile: tokenFile,
    nodeStreamScheme: "http", nodeStreamPort: port, nodeStreamBearerToken: "kubelet-token" });
  await server.listen();
  const address = (server as unknown as { server: { address(): { port: number } } }).server.address();
  const base = "http://127.0.0.1:" + address.port;
  const pod = "/api/v1/namespaces/default/pods/web/proxy";
  async function send(path: string, method = "GET", token = "admin-token", body?: string) {
    return fetch(base + path, { method, headers: { authorization: "Bearer " + token, "x-remote-user": "forged",
      "x-forwarded-for": "forged", "content-type": "text/plain" }, ...(body === undefined ? {} : { body }) });
  }
  try {
    for (const path of [pod, "/api/v1/namespaces/default/services/web:80/proxy", "/api/v1/nodes/node:" + otherPort + "/proxy",
      "/api/v1/proxy/namespaces/default/pods/web"]) {
      for (const method of ["GET", "HEAD"]) {
        const redirect = await fetch(base + path + "?method=" + method + "&x=a%20b", {
          method, redirect: "manual", headers: { authorization: "Bearer admin-token" },
        });
        assert.equal(redirect.status, 301, path);
        assert.equal(redirect.headers.get("location"), path + "/?method=" + method + "&x=a%20b");
      }
    }
    const rootPost = await send(pod + "?method=POST", "POST", "admin-token", "root");
    assert.equal(rootPost.status, 200);
    assert.equal((await rootPost.json() as typeof received[number]).url, "/?method=POST");
    const rootSlash = await send(pod + "/");
    assert.equal(rootSlash.status, 200);
    assert.equal((await rootSlash.json() as typeof received[number]).url, "/");
    const response = await send(pod + "/hello%20world?x=1&fieldValidation=custom&dryRun=custom", "POST", "admin-token", "payload");
    assert.equal(response.status, 200, await response.clone().text());
    const record = await response.json() as typeof received[number];
    assert.equal(record.url, "/hello%20world?x=1&fieldValidation=custom&dryRun=custom");
    assert.equal(record.body, "payload");
    assert.equal(record.headers.authorization, undefined);
    assert.equal(record.headers["x-remote-user"], undefined);
    assert.notEqual(record.headers["x-forwarded-for"], "forged");
    assert.equal(record.headers["x-forwarded-uri"], pod + "/hello%20world");
    const html = await send(pod + "/html");
    assert.equal(html.headers.get("access-control-allow-origin"), null);
    assert.equal(await html.text(), '<a href="' + pod + '/rewriteme">test</a>');
    const redirect = await fetch(base + pod + "/redirect", { redirect: "manual", headers: { authorization: "Bearer admin-token" } });
    assert.equal(redirect.status, 302);
    assert.equal(redirect.headers.get("location"), pod + "/rewriteme?x=1");
    const compressed = await send(pod + "/gzip");
    assert.equal(compressed.headers.get("content-encoding"), "gzip");
    assert.equal(compressed.headers.get("content-length"), null);
    assert.equal(await compressed.text(), '<a href="' + pod + '/compressed">test</a>');
    for (const path of ["/api/v1/namespaces/default/services/web:80/proxy/hello/", "/api/v1/proxy/namespaces/default/pods/web/hello/"]) {
      const result = await send(path);
      assert.equal(result.status, 200, await result.clone().text());
      assert.equal((await result.json() as typeof record).url, "/hello/");
    }
    const node = await send("/api/v1/nodes/node/proxy/healthz");
    assert.equal(node.status, 200, await node.clone().text());
    assert.equal((await node.json() as typeof record).headers.authorization, "Bearer kubelet-token");
    const custom = await send("/api/v1/nodes/node:" + otherPort + "/proxy");
    assert.equal(custom.status, 200, await custom.clone().text());
    assert.equal((await custom.json() as typeof record).headers.authorization, undefined);
    const watched = await send(pod + "?watch=true&fieldSelector=unrelated", "GET", "reader-token");
    assert.equal(watched.status, 200, await watched.clone().text());
    assert.equal((await send("/api/v1/namespaces/default/pods/loopback/proxy")).status, 400);
    assert.equal((await send("/api/v1/namespaces/default/services/invalid:80/proxy")).status, 503);
    assert.equal((await send(pod, "GET", "reader-token")).status, 200);
    assert.equal((await send(pod, "POST", "reader-token", "x")).status, 403);
    assert.equal((await send("/api/v1/proxy/namespaces/default/pods/web", "GET", "reader-token")).status, 403);
    const ws = new WebSocket(base.replace("http:", "ws:") + pod + "/socket?x=1", { headers: { authorization: "Bearer admin-token" } });
    await once(ws, "open");
    const message = once(ws, "message");
    ws.send("hello");
    assert.equal((await message)[0].toString(), "hello");
    assert.equal(received.at(-1)?.url, "/socket?x=1");
    assert.equal(received.at(-1)?.headers.authorization, undefined);
    ws.close();
    await once(ws, "close");
    const reviews: Array<Record<string, unknown>> = [];
    const webhookClient = (server as unknown as {
      webhookClient: { postReview: (target: unknown, review: Record<string, unknown>) => Promise<unknown> };
    }).webhookClient;
    webhookClient.postReview = async (_target, review) => {
      const request = review.request as Record<string, unknown>;
      reviews.push(request);
      const options = request.object as Record<string, unknown>;
      assert.equal(options.kind, "PodProxyOptions");
      assert.equal(Object.hasOwn(options, "metadata"), false);
      const response: Record<string, unknown> = { uid: request.uid, allowed: true };
      if (options.path === "mutated") {
        response.patchType = "JSONPatch";
        response.patch = Buffer.from(JSON.stringify([{ op: "replace", path: "/path", value: "final" }])).toString("base64");
      }
      return { apiVersion: review.apiVersion, kind: "AdmissionReview", response };
    };
    async function postAdmission(plural: string, kind: string, name: string, spec: Record<string, unknown>) {
      const response = await fetch(base + "/apis/admissionregistration.k8s.io/v1/" + plural, {
        method: "POST", headers: { authorization: "Bearer admin-token", "content-type": "application/json" },
        body: JSON.stringify({ apiVersion: "admissionregistration.k8s.io/v1", kind, metadata: { name }, ...spec }),
      });
      assert.equal(response.status, 201, await response.text());
    }
    const rules = [{ apiGroups: [""], apiVersions: ["v1"], operations: ["CONNECT"], resources: ["pods/proxy"] }];
    await postAdmission("mutatingadmissionpolicies", "MutatingAdmissionPolicy", "proxy.example.com", { spec: {
      reinvocationPolicy: "Never", matchConstraints: { resourceRules: rules }, mutations: [
        { patchType: "JSONPatch", jsonPatch: { expression: '[JSONPatch{op:"replace",path:"/path",value:"mutated"}]' } },
      ],
    } });
    await postAdmission("mutatingadmissionpolicybindings", "MutatingAdmissionPolicyBinding", "proxy.example.com", {
      spec: { policyName: "proxy.example.com" },
    });
    await postAdmission("mutatingwebhookconfigurations", "MutatingWebhookConfiguration", "proxy.example.com", { webhooks: [{
      name: "proxy.example.com", clientConfig: { url: "https://webhook.example.com/mutate" },
      admissionReviewVersions: ["v1"], sideEffects: "None", rules,
    }] });
    await postAdmission("validatingadmissionpolicies", "ValidatingAdmissionPolicy", "check.example.com", { spec: {
      matchConstraints: { resourceRules: rules }, validations: [{ expression: 'request.kind.kind == "PodProxyOptions" && object.path == "final"' }],
    } });
    await postAdmission("validatingadmissionpolicybindings", "ValidatingAdmissionPolicyBinding", "check.example.com", {
      spec: { policyName: "check.example.com", validationActions: ["Deny"] },
    });
    const admitted = await send(pod + "/original");
    assert.equal(admitted.status, 200, await admitted.clone().text());
    assert.equal((await admitted.json() as typeof record).url, "/final");
    assert.equal((reviews[0]?.object as Record<string, unknown>).path, "mutated");
  } finally {
    for (const client of sockets.clients) client.terminate();
    sockets.close();
    await server.close();
    await new Promise<void>((resolve) => backend.close(() => resolve()));
    await new Promise<void>((resolve) => otherBackend.close(() => resolve()));
    await rm(directory, { recursive: true, force: true });
  }
});
