import assert from "node:assert/strict";
import { createServer, request as httpRequest } from "node:http";
import test from "node:test";
import {
  connectObjectSelectorMatches,
  connectSchema,
  connectWireObject,
  podConnectKind,
  podConnectOptions,
  podConnectUrl,
  proxyConnectKind,
} from "../src/api/connect-options.js";
import { ResourceRegistry } from "../src/api/resources.js";
import { KubeApiServer } from "../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

function upgradeStatus(port: number, path: string, method = "GET", token: string | null = "admin-token"): Promise<number> {
  return new Promise((resolve, reject) => {
    const request = httpRequest({ host: "127.0.0.1", port, path, method, headers: {
      ...(token === null ? {} : { authorization: "Bearer " + token }),
      connection: "Upgrade", upgrade: "SPDY/3.1",
    } });
    request.once("upgrade", (response, socket) => { socket.destroy(); resolve(response.statusCode ?? 101); });
    request.once("response", (response) => { response.resume(); response.once("end", () => resolve(response.statusCode ?? 500)); });
    request.once("error", reject);
    request.end();
  });
}

test("connection options follow Kubernetes query conversion", () => {
  const url = new URL("http://example.test/exec?stdin=&stdout=false&tty=anything&command=echo&command=hello&container=app");
  const options = podConnectOptions("exec", url);
  assert.deepEqual(options, { apiVersion: "v1", kind: "PodExecOptions", metadata: {},
    stdin: true, tty: true, container: "app", command: ["echo", "hello"] });
  options.container = "other";
  options.stdin = false;
  const updated = podConnectUrl(url, options);
  assert.equal(updated.searchParams.get("container"), "other");
  assert.equal(updated.searchParams.has("stdin"), false);
  assert.deepEqual(updated.searchParams.getAll("command"), ["echo", "hello"]);
  assert.deepEqual(podConnectOptions("portforward", new URL("http://example.test/?ports=80,443&ports=8080")).ports, [80, 443, 8080]);
  assert.throws(() => podConnectOptions("portforward", new URL("http://example.test/?ports=65536")));
  assert.throws(() => podConnectUrl(url, { ...options, container: 42 }));
});

test("connection helpers validate supported kinds, selectors, schemas, and URL values", () => {
  const pods = new ResourceRegistry().getByPlural("pods")!;
  assert.equal(podConnectKind("exec"), "PodExecOptions");
  assert.equal(podConnectKind("attach"), "PodAttachOptions");
  assert.equal(podConnectKind("portforward"), "PodPortForwardOptions");
  assert.equal(podConnectKind("unknown"), undefined);
  assert.equal(proxyConnectKind(pods, "proxy"), "PodProxyOptions");
  assert.equal(proxyConnectKind(pods, "exec"), undefined);
  assert.equal(connectObjectSelectorMatches(undefined), true);
  assert.equal(connectObjectSelectorMatches({ matchLabels: "invalid" }), true);
  assert.equal(connectObjectSelectorMatches({ matchLabels: {}, matchExpressions: [] }), true);
  assert.equal(connectObjectSelectorMatches({ matchLabels: { app: "web" } }), false);
  assert.equal(connectObjectSelectorMatches({ matchExpressions: [{}] }), false);

  const exec = podConnectOptions("exec", new URL("http://example.test/exec?stdin=false&container=app"));
  assert.equal(exec.command, null);
  assert.deepEqual(connectWireObject(exec), {
    apiVersion: "v1", kind: "PodExecOptions", container: "app", command: null,
  });
  const execSchema = connectSchema(pods, "PodExecOptions");
  const portForwardSchema = connectSchema(pods, "PodPortForwardOptions");
  const proxySchema = connectSchema(pods, "PodProxyOptions");
  assert.ok((execSchema.openApiSchema as Record<string, { properties?: Record<string, unknown> }>).properties?.command);
  assert.ok((portForwardSchema.openApiSchema as Record<string, { properties?: Record<string, unknown> }>).properties?.ports);
  assert.ok((proxySchema.openApiSchema as Record<string, { properties?: Record<string, unknown> }>).properties?.path);

  assert.throws(() => podConnectOptions("unknown", new URL("http://example.test/")));
  assert.throws(() => podConnectUrl(new URL("http://example.test/"), {
    apiVersion: "v1", kind: "PodExecOptions", metadata: {}, extra: true,
  }));
  assert.throws(() => podConnectUrl(new URL("http://example.test/"), {
    apiVersion: "v1", kind: "PodExecOptions", metadata: {}, command: ["echo", 1],
  }));
  assert.throws(() => podConnectUrl(new URL("http://example.test/"), {
    apiVersion: "v1", kind: "PodPortForwardOptions", metadata: {}, ports: [1, 1.5],
  }));
  assert.throws(() => podConnectUrl(new URL("http://example.test/"), {
    apiVersion: "v1", kind: "PodAttachOptions", metadata: null,
  } as unknown as Parameters<typeof podConnectUrl>[1]));
  assert.deepEqual(podConnectOptions("attach", new URL("http://example.test/attach?stdout=0")), {
    apiVersion: "v1", kind: "PodAttachOptions", metadata: {},
  });
});

test("Pod upgrade routes reject missing namespaces, unsupported methods and dry runs", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = native.address();
  assert.ok(address !== null && typeof address !== "string");
  try {
    assert.equal(await upgradeStatus(address.port, "/api/v1/pods", "GET", null), 403);
    assert.equal(await upgradeStatus(address.port, "/api/v1/pods/app/exec"), 400);
    assert.equal(await upgradeStatus(address.port, "/api/v1/namespaces/default/pods/app/exec", "DELETE"), 405);
    assert.equal(await upgradeStatus(address.port, "/api/v1/namespaces/default/pods/app/exec?dryRun=All"), 400);
    assert.equal(await upgradeStatus(address.port, "/unknown"), 404);
  } finally {
    await server.close();
  }
});

test("Pod upgrades report missing Pods, containers, nodes, and node addresses", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const nodes = registry.getByPlural("nodes");
  const pods = registry.getByPlural("pods");
  assert.ok(nodes && pods);

  await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "worker" },
    status: { addresses: [{ type: "InternalIP", address: "127.0.0.1" }] } });
  await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "no-address" }, status: {} });
  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "unassigned", namespace: "default", uid: "unassigned-uid" },
    spec: { containers: [{ name: "app" }] } });
  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "empty", namespace: "default", uid: "empty-uid" },
    spec: { nodeName: "worker", containers: [] } });
  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "unknown-node", namespace: "default", uid: "unknown-node-uid" },
    spec: { nodeName: "missing", containers: [{ name: "app" }] } });
  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "no-address", namespace: "default", uid: "no-address-uid" },
    spec: { nodeName: "no-address", containers: [{ name: "app" }] } });

  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token", registry, store,
    nodeStreamPreferredAddressTypes: ["InternalIP"] });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = native.address();
  assert.ok(address !== null && typeof address !== "string");
  const path = (name: string, includeContainer = true) =>
    `/api/v1/namespaces/default/pods/${name}/exec${includeContainer ? "?container=app" : ""}`;
  try {
    assert.equal(await upgradeStatus(address.port, path("absent")), 404);
    assert.equal(await upgradeStatus(address.port, path("unassigned")), 503);
    assert.equal(await upgradeStatus(address.port, path("empty", false)), 400);
    assert.equal(await upgradeStatus(address.port, path("unknown-node")), 404);
    assert.equal(await upgradeStatus(address.port, path("no-address")), 503);
  } finally {
    await server.close();
    await store.close();
  }
});

test("CONNECT policies and webhooks govern and mutate live Pod upgrades", async () => {
  const targets: string[] = [];
  const upstream = createServer();
  upstream.on("upgrade", (request, socket) => {
    targets.push(request.url ?? "");
    socket.end("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: SPDY/3.1\r\n\r\n");
  });
  await new Promise<void>((resolve) => upstream.listen(0, "127.0.0.1", resolve));
  const upstreamAddress = upstream.address();
  assert.ok(upstreamAddress !== null && typeof upstreamAddress !== "string");
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token",
    nodeStreamScheme: "http", nodeStreamPort: upstreamAddress.port });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = native.address();
  assert.ok(address !== null && typeof address !== "string");
  const base = "http://127.0.0.1:" + address.port;
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  const post = async (path: string, body: unknown): Promise<void> => {
    const response = await fetch(base + path, { method: "POST", headers, body: JSON.stringify(body) });
    const text = await response.text();
    assert.equal(response.status, 201, text);
  };
  const upgrade = (command: string): Promise<number> => new Promise((resolve, reject) => {
    const request = httpRequest(base + "/api/v1/namespaces/default/pods/app/exec?container=app&command=" + command, {
      headers: { authorization: "Bearer admin-token", connection: "Upgrade", upgrade: "SPDY/3.1" },
    });
    request.once("upgrade", (response, socket) => { socket.destroy(); resolve(response.statusCode ?? 101); });
    request.once("response", (response) => { response.resume(); response.once("end", () => resolve(response.statusCode ?? 500)); });
    request.once("error", reject);
    request.end();
  });
  const reviews: Array<Record<string, unknown>> = [];
  const webhookClient = (server as unknown as {
    webhookClient: { postReview: (target: unknown, review: Record<string, unknown>) => Promise<unknown> };
  }).webhookClient;
  webhookClient.postReview = async (target, review) => {
    const request = review.request as Record<string, unknown>;
    reviews.push(request);
    const options = request.object as Record<string, unknown>;
    assert.equal(options.kind, "PodExecOptions");
    assert.equal(Object.hasOwn(options, "metadata"), false);
    const response: Record<string, unknown> = { uid: request.uid, allowed: true };
    if ((target as { path: string }).path === "/mutate" && Array.isArray(options.command) && options.command[0] !== "blocked") {
      response.patchType = "JSONPatch";
      response.patch = Buffer.from(JSON.stringify([{ op: "replace", path: "/command/0", value: "from-webhook" }])).toString("base64");
    }
    return { apiVersion: review.apiVersion, kind: "AdmissionReview", response };
  };
  try {
    const nodes = server.registry.getByPlural("nodes");
    const pods = server.registry.getByPlural("pods");
    assert.ok(nodes && pods);
    await server.store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "node" },
      status: { addresses: [{ type: "InternalIP", address: "127.0.0.1" }] } });
    await server.store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "app", namespace: "default", uid: "pod-uid" },
      spec: { nodeName: "node", containers: [{ name: "app", image: "app" }] } });
    const group = "/apis/admissionregistration.k8s.io/v1";
    const apiVersion = "admissionregistration.k8s.io/v1";
    const match = { resourceRules: [{ apiGroups: [""], apiVersions: ["v1"], operations: ["CONNECT"], resources: ["pods/exec"] }] };
    await post(group + "/mutatingadmissionpolicies", { apiVersion, kind: "MutatingAdmissionPolicy", metadata: { name: "connect.example.com" },
      spec: { reinvocationPolicy: "Never", matchConstraints: match, mutations: [
        { patchType: "JSONPatch", jsonPatch: { expression: '[JSONPatch{op:"replace",path:"/container",value:"sidecar"}]' } },
      ] } });
    await post(group + "/mutatingadmissionpolicybindings", { apiVersion, kind: "MutatingAdmissionPolicyBinding",
      metadata: { name: "connect.example.com" }, spec: { policyName: "connect.example.com" } });
    await post(group + "/validatingadmissionpolicies", { apiVersion, kind: "ValidatingAdmissionPolicy", metadata: { name: "deny.example.com" },
      spec: { matchConstraints: match, validations: [{ expression: 'request.kind.kind == "PodExecOptions" && object.container == "sidecar" && object.command[0] != "blocked"' }] } });
    await post(group + "/validatingadmissionpolicybindings", { apiVersion, kind: "ValidatingAdmissionPolicyBinding",
      metadata: { name: "deny.example.com" }, spec: { policyName: "deny.example.com", validationActions: ["Deny"] } });
    for (const [kind, plural, name] of [
      ["MutatingWebhookConfiguration", "mutatingwebhookconfigurations", "mutate"],
      ["ValidatingWebhookConfiguration", "validatingwebhookconfigurations", "validate"],
    ] as const) {
      await post(group + "/" + plural, { apiVersion, kind, metadata: { name: name + ".example.com" }, webhooks: [{
        name: name + ".example.com", clientConfig: { url: "https://webhook.example.com/" + name },
        admissionReviewVersions: ["v1"], sideEffects: "None", rules: match.resourceRules,
        matchConditions: [{ name: "authorized", expression: 'authorizer.requestResource.check("create").allowed()' }],
      }] });
    }
    assert.equal(await upgrade("blocked"), 422);
    assert.equal(targets.length, 0);
    assert.equal(reviews.length, 1);
    assert.equal(await upgrade("allowed"), 101);
    assert.equal(targets.length, 1);
    assert.equal(reviews.length, 3);
    assert.deepEqual((reviews[2]?.object as Record<string, unknown>).command, ["from-webhook"]);
    const target = new URL(targets[0] ?? "", "http://node");
    assert.equal(target.pathname, "/exec/default/app/pod-uid/sidecar");
    assert.equal(target.searchParams.get("container"), "sidecar");
    assert.equal(target.searchParams.get("command"), "from-webhook");
  } finally {
    await server.close();
    await new Promise<void>((resolve) => upstream.close(() => resolve()));
  }
});
