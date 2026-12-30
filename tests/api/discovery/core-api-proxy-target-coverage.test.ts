import assert from "node:assert/strict";
import type { IncomingMessage } from "node:http";
import { createServer } from "node:http";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { CoreApiProxy, forwardCoreProxy, proxyRequestHeaders, splitProxyName } from "../../../src/server/core-api-proxy.js";
import type { ParsedRoute } from "../../../src/server/request-route.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

function fixture() {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const proxy = new CoreApiProxy(store, registry);
  const route = (resource: ResourceDefinition, name: string | undefined, extra: Partial<ParsedRoute> = {}): ParsedRoute => ({
    resource, group: resource.group, version: resource.version, namespace: "ns", name, proxyPath: ["health check"], ...extra,
  });
  const add = (resource: ResourceDefinition, object: KubernetesObject) => store.create(resource, object);
  return { registry, store, proxy, route, add };
}

test("core proxy target validates route scope and Pod addresses", async () => {
  const f = fixture();
  try {
    const pods = f.registry.getByPlural("pods")!;
    const deployments = f.registry.getByPlural("deployments", "apps")!;
    const podRoute = f.route(pods, "web");
    await assert.rejects(f.proxy.target({ ...podRoute, name: undefined }, new URL("http://api/"), async () => new URL("http://node"), {}),
      /proxy subresource not found/);
    await assert.rejects(f.proxy.target(f.route(deployments, "web"), new URL("http://api/"), async () => new URL("http://node"), {}),
      /proxy subresource not found/);
    await assert.rejects(f.proxy.target({ ...podRoute, namespace: undefined }, new URL("http://api/"), async () => new URL("http://node"), {}),
      /proxy requires a namespace/);
    await assert.rejects(f.proxy.target(podRoute, new URL("http://api/"), async () => new URL("http://node"), {}), /not found/);

    await f.add(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "loopback", namespace: "ns" },
      spec: { containers: [{ name: "web", ports: [{ containerPort: 8080 }] }] }, status: { podIPs: [{ ip: "127.0.0.1" }] } });
    await assert.rejects(f.proxy.target(f.route(pods, "loopback"), new URL("http://api/"), async () => new URL("http://node"), {}),
      /pod proxy address is not allowed/);

    await f.add(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "ns" },
      spec: { containers: [{ name: "web", ports: [{ containerPort: 8080 }] }] }, status: { podIPs: [{ ip: "192.168.1.20" }] } });
    const base = new URL("http://api/proxy?watch=true");
    const direct = await f.proxy.target(f.route(pods, "web"), base, async () => new URL("http://node"), {});
    assert.equal(direct.url.toString(), "http://192.168.1.20:8080/health%20check?watch=true");
    assert.equal(direct.hostHeader, "192.168.1.20:8080");
    const withoutPort = await f.proxy.target(f.route(pods, "web"), base, async () => new URL("http://node"), {});
    assert.equal(withoutPort.url.port, "8080");
    await assert.rejects(f.proxy.target(f.route(pods, "web:bad"), base, async () => new URL("http://node"), {}), /proxy port must be numeric/);
    for (const invalid of ["web:0", "web:65536", "web:9007199254740992", "web:80:extra:1", "http::80"]) {
      await assert.rejects(f.proxy.target(f.route(pods, invalid), base, async () => new URL("http://node"), {}));
    }
    await f.add(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "no-port", namespace: "ns" },
      spec: { containers: [{ name: "web" }] }, status: { podIPs: [{ ip: "192.168.1.21" }] } });
    const portless = await f.proxy.target(f.route(pods, "no-port"), base, async () => new URL("http://node"), {});
    assert.equal(portless.url.toString(), "http://192.168.1.21/health%20check?watch=true");
    const emptyPath = await f.proxy.target(f.route(pods, "no-port", { proxyPath: undefined }), new URL("http://api/"),
      async () => new URL("http://node"), {});
    assert.equal(emptyPath.url.pathname, "/");
    await f.add(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "no-ip", namespace: "ns" },
      spec: {}, status: { podIPs: "invalid" } });
    await assert.rejects(f.proxy.target(f.route(pods, "no-ip"), base, async () => new URL("http://node"), {}),
      /pod proxy address is not allowed/);
  } finally { await f.store.close(); }
});

test("node proxy targets preserve kubelet credentials and isolate custom ports", async () => {
  const f = fixture();
  try {
    const nodes = f.registry.getByPlural("nodes")!;
    const credentials = { ca: Buffer.from("node-ca"), authorization: "Bearer kubelet" };
    const source = new URL("http://api/proxy/hello/?x=1");
    const nodeTarget = async () => new URL("https://192.168.1.30:10250");
    const kubelet = await f.proxy.target(f.route(nodes, "worker"), source, nodeTarget, credentials);
    assert.equal(kubelet.url.toString(), "https://192.168.1.30:10250/health%20check/?x=1");
    assert.equal(kubelet.hostHeader, "192.168.1.30:10250");
    assert.equal(kubelet.authorization, "Bearer kubelet");
    assert.equal(kubelet.ca, credentials.ca);
    assert.equal(kubelet.skipTLSVerification, undefined);

    const custom = await f.proxy.target(f.route(nodes, "https:worker:9443"), source, nodeTarget, credentials);
    assert.equal(custom.url.protocol, "https:");
    assert.equal(custom.url.port, "9443");
    assert.equal(custom.skipTLSVerification, true);
    assert.equal(custom.authorization, undefined);

    await assert.rejects(f.proxy.target(f.route(nodes, "worker:bad"), source, nodeTarget, credentials), /proxy port must be numeric/);
    await assert.rejects(f.proxy.target(f.route(nodes, "worker"), source, async () => new URL("http://127.0.0.1:10250"), credentials),
      /node proxy address is not allowed/);
    const ipv6 = await f.proxy.target(f.route(nodes, "worker"), source,
      async () => new URL("https://[fd00::30]"), credentials);
    assert.equal(ipv6.url.hostname, "[fd00::30]");
    assert.equal(ipv6.hostHeader, "[fd00::30]:443");
    assert.equal(ipv6.servername, undefined);
    const httpDefault = await f.proxy.target(f.route(nodes, "worker"), source,
      async () => new URL("http://192.0.2.30"), credentials);
    assert.equal(httpDefault.hostHeader, "192.0.2.30:80");

    const resolved = new CoreApiProxy(f.store, f.registry, async (host) => {
      assert.equal(host, "worker.example");
      return ["192.0.2.40", "2001:db8::40"];
    });
    const named = await resolved.target(f.route(nodes, "worker"), source,
      async () => new URL("https://worker.example:10250"), credentials);
    assert.equal(named.url.hostname, "192.0.2.40");
    assert.equal(named.servername, "worker.example");
    assert.equal(named.hostHeader, "worker.example:10250");

    const empty = new CoreApiProxy(f.store, f.registry, async () => []);
    await assert.rejects(empty.target(f.route(nodes, "worker"), source,
      async () => new URL("http://empty.example:10250"), credentials), /node proxy address is not allowed/);
    const failed = new CoreApiProxy(f.store, f.registry, async () => { throw new Error("lookup failed"); });
    await assert.rejects(failed.target(f.route(nodes, "worker"), source,
      async () => new URL("http://failed.example:10250"), credentials), /node proxy address could not be resolved/);
  } finally { await f.store.close(); }
});

test("Service proxy targets validate ports and discard unusable EndpointSlice entries", async () => {
  const f = fixture();
  try {
    const services = f.registry.getByPlural("services")!;
    const pods = f.registry.getByPlural("pods")!;
    const slices = f.registry.getByPlural("endpointslices", "discovery.k8s.io", "v1")!;
    await f.add(services, { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "ns" },
      spec: { clusterIP: "2001:db8::42", ports: [{ name: "web", port: 80 }] } });
    await assert.rejects(f.proxy.target(f.route(services, "web:81"), new URL("http://api/"), async () => new URL("http://node"), {}),
      /service port was not found/);
    await f.add(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "ready", namespace: "ns" },
      status: { podIPs: [{ ip: "10.0.0.9" }] } });
    const endpoint = (name: string, address: unknown, ref: unknown, conditions: unknown = {}) => ({
      addresses: [address], conditions, targetRef: ref,
    });
    await f.add(slices, { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice", metadata: { name: "wrong", namespace: "ns",
      labels: { "kubernetes.io/service-name": "other" } }, addressType: "IPv4", ports: [{ name: "web", port: 80 }], endpoints: [] });
    await f.add(slices, { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice", metadata: { name: "unusable", namespace: "ns",
      labels: { "kubernetes.io/service-name": "web" } }, addressType: "IPv4", ports: [
        { name: "web", port: 0 }, { name: "web", port: 90_000 }, { name: "web", protocol: "UDP", port: 80 },
      ], endpoints: [] });
    await f.add(slices, { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice", metadata: { name: "malformed", namespace: "ns",
      labels: { "kubernetes.io/service-name": "web" } }, ports: "invalid", endpoints: "invalid" });
    await f.add(slices, { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice", metadata: { name: "filtered", namespace: "ns",
      labels: { "kubernetes.io/service-name": "web" } }, addressType: "IPv4", ports: [{ name: "web", port: 8080 }], endpoints: [
        endpoint("not-ready", "10.0.0.1", { namespace: "ns", name: "ready" }, { ready: false }),
        endpoint("wrong-namespace", "10.0.0.2", { namespace: "other", name: "ready" }),
        endpoint("no-name", "10.0.0.3", { namespace: "ns" }),
        endpoint("bad-address", 42, { namespace: "ns", name: "ready" }),
        { addresses: "invalid", conditions: null, targetRef: null },
        endpoint("empty-address", undefined, { namespace: "ns", name: "ready" }),
        endpoint("loopback", "127.0.0.1", { namespace: "ns", name: "ready" }),
        endpoint("missing-pod", "10.0.0.4", { namespace: "ns", name: "missing" }),
        endpoint("ip-mismatch", "10.0.0.5", { namespace: "ns", name: "ready" }),
        endpoint("valid", "10.0.0.9", { namespace: "ns", name: "ready" }),
      ] });

    const target = await f.proxy.target(f.route(services, "web:80"), new URL("http://api/"), async () => new URL("http://node"), {});
    assert.equal(target.url.toString(), "http://10.0.0.9:8080/health%20check/");
    await f.add(services, { apiVersion: "v1", kind: "Service", metadata: { name: "unavailable", namespace: "ns" },
      spec: { ports: [{ port: 80 }] } });
    await assert.rejects(f.proxy.target(f.route(services, "unavailable:80"), new URL("http://api/"), async () => new URL("http://node"), {}),
      /no valid service endpoints/);
    await f.add(services, { apiVersion: "v1", kind: "Service", metadata: { name: "empty", namespace: "ns" }, spec: {} });
    await assert.rejects(f.proxy.target(f.route(services, "empty"), new URL("http://api/"), async () => new URL("http://node"), {}),
      /no valid service endpoints/);
    const withoutSlices = new CoreApiProxy(f.store, {
      getByPlural: (plural, group, version) => plural === "endpointslices" ? undefined : f.registry.getByPlural(plural, group, version),
    } as ResourceRegistry);
    await assert.rejects(withoutSlices.target(f.route(services, "web"), new URL("http://api/"), async () => new URL("http://node"), {}),
      /service endpoints are unavailable/);
  } finally { await f.store.close(); }
});

test("Service proxy targets fall back when EndpointSlices lack the Service address family", async () => {
  const f = fixture();
  try {
    const services = f.registry.getByPlural("services")!;
    const pods = f.registry.getByPlural("pods")!;
    const slices = f.registry.getByPlural("endpointslices", "discovery.k8s.io", "v1")!;
    await f.add(services, { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "ns" },
      spec: { clusterIP: "2001:db8::42", ports: [{ port: 80 }] } });
    await f.add(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "ready", namespace: "ns" },
      status: { podIPs: [{ ip: "10.0.0.9" }] } });
    await f.add(slices, { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice", metadata: { name: "web", namespace: "ns",
      labels: { "kubernetes.io/service-name": "web" } }, addressType: "IPv4", ports: [{ port: 8080 }],
      endpoints: [{ addresses: ["10.0.0.9"], targetRef: { namespace: "ns", name: "ready" } }] });

    const target = await f.proxy.target(f.route(services, "web"), new URL("http://api/"), async () => new URL("http://node"), {});

    assert.equal(target.url.toString(), "http://10.0.0.9:8080/health%20check/");
  } finally { await f.store.close(); }
});

test("core proxy request headers remove client forwarding metadata and set trusted defaults", () => {
  const source = {
    headers: { connection: "x-remove, keep-alive", host: undefined, authorization: "Bearer client",
      "x-remove": "drop", "x-remote-user": "spoofed", "x-forwarded-for": "spoofed", accept: "application/json",
      "x-empty": undefined },
    socket: { remoteAddress: undefined, encrypted: true },
    url: undefined,
  } as unknown as IncomingMessage;
  const target = { url: new URL("https://backend.example/"), hostHeader: "backend.example", skipTLSVerification: true };

  const headers = proxyRequestHeaders(source, target);

  assert.deepEqual(headers, {
    accept: "application/json",
    host: "backend.example",
    "x-forwarded-host": "",
    "x-forwarded-proto": "https",
    "x-forwarded-uri": "/",
  });
  const explicit = proxyRequestHeaders({
    headers: { host: "client.example", connection: "", authorization: undefined },
    socket: { remoteAddress: "192.0.2.4", encrypted: false },
    url: "/path?q=1",
  } as unknown as IncomingMessage, {
    url: new URL("http://backend.example/"), hostHeader: "backend.example", authorization: "Bearer upstream",
  });
  assert.equal(explicit.host, "client.example");
  assert.equal(explicit.authorization, "Bearer upstream");
  assert.equal(explicit["x-forwarded-for"], "192.0.2.4");
  assert.equal(explicit["x-forwarded-proto"], "http");
  assert.equal(explicit["x-forwarded-uri"], "/path");
  const missingConnection = proxyRequestHeaders({
    headers: {}, socket: {},
  } as IncomingMessage, { url: new URL("http://backend.example/"), hostHeader: "backend.example" });
  assert.equal(missingConnection.host, "backend.example");
  assert.deepEqual(splitProxyName("https:web:443"), { scheme: "https", name: "web", port: "443" });
});

test("core proxy maps unreachable targets and invalid upstream encodings to service errors", async () => {
  const invalidBackend = createServer((_request, response) => {
    response.writeHead(200, { "content-type": "text/html", "content-encoding": "gzip" });
    response.end("not compressed");
  });
  await new Promise<void>((resolve) => invalidBackend.listen(0, "127.0.0.1", resolve));
  const invalidAddress = invalidBackend.address();
  assert.ok(invalidAddress !== null && typeof invalidAddress !== "string");
  const closed = createServer();
  await new Promise<void>((resolve) => closed.listen(0, "127.0.0.1", resolve));
  const closedAddress = closed.address();
  assert.ok(closedAddress !== null && typeof closedAddress !== "string");
  await new Promise<void>((resolve, reject) => closed.close((error) => error ? reject(error) : resolve()));
  let released = 0;
  const gateway = createServer((request, response) => {
    const unavailable = request.url === "/unavailable";
    const port = unavailable ? closedAddress.port : invalidAddress.port;
    const target = { url: new URL(`http://127.0.0.1:${port}/`), hostHeader: `127.0.0.1:${port}`,
      ...(unavailable ? {} : { servername: "worker.example" }), skipTLSVerification: true };
    void forwardCoreProxy(request, response, target, () => { released += 1; }).catch((error: unknown) => {
      if (response.destroyed) return;
      if (response.headersSent) { response.destroy(); return; }
      response.statusCode = 503;
      response.end(error instanceof Error ? error.message : String(error));
    });
  });
  await new Promise<void>((resolve) => gateway.listen(0, "127.0.0.1", resolve));
  const gatewayAddress = gateway.address();
  assert.ok(gatewayAddress !== null && typeof gatewayAddress !== "string");
  try {
    const unavailable = await fetch(`http://127.0.0.1:${gatewayAddress.port}/unavailable`, { headers: { connection: "close" } });
    assert.equal(unavailable.status, 503);
    assert.match(await unavailable.text(), /proxy target could not be reached/);
    await assert.rejects(fetch(`http://127.0.0.1:${gatewayAddress.port}/invalid`, { headers: { connection: "close" } }),
      (error: unknown) => error instanceof Error);
    assert.equal(released, 1);
  } finally {
    await Promise.all([
      new Promise<void>((resolve) => gateway.close(() => resolve())),
      new Promise<void>((resolve) => invalidBackend.close(() => resolve())),
    ]);
  }
});
