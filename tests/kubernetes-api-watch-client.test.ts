import assert from "node:assert/strict";
import test from "node:test";
import { KubernetesApiClient, KubernetesApiError } from "../src/node/kubernetes-api-client.js";

function stream(...chunks: Uint8Array[]): Response {
  return new Response(new ReadableStream<Uint8Array>({
    start(controller) {
      for (const chunk of chunks) controller.enqueue(chunk);
      controller.close();
    },
  }), { status: 200 });
}

const encoded = (value: string) => new TextEncoder().encode(value);
const event = (type: string, revision: string, name = "pod") => JSON.stringify({
  type, object: { metadata: { name, resourceVersion: revision } },
});

test("an interrupted initial watch keeps its starting version until the snapshot is complete", async (context) => {
  const client = new KubernetesApiClient("http://localhost", "test-token");
  const first = event("ADDED", "9", "a"), last = event("ADDED", "2", "z");
  for (const start of [null, "0"]) {
    const versions: Array<string | null> = [];
    const fetchMock = context.mock.method(globalThis, "fetch", async (url: URL) => {
      versions.push(url.searchParams.get("resourceVersion"));
      if (versions.length === 1) return new Response(first + "\n");
      return new Response([first, last, event("BOOKMARK", "10")].join("\n"));
    });
    const path = "/api/v1/pods" + (start === null ? "" : "?resourceVersion=0");
    const received: unknown[] = [];
    for await (const change of client.watch(path, {}, new AbortController().signal)) {
      if (change.type === "BOOKMARK") break;
      received.push(change);
    }
    assert.deepEqual(versions, [start, start]);
    assert.deepEqual(received, [first, first, last].map(line => JSON.parse(line)));
    fetchMock.mock.restore();
  }
});

test("watch keeps selectors on incremental retries and restores initial events after expiry", async (context) => {
  const requests: URLSearchParams[] = [];
  const bookmark = JSON.stringify({ type: "BOOKMARK", object: {
    metadata: { resourceVersion: "10", annotations: { "k8s.io/initial-events-end": "true" } },
  } });
  const responses = [
    new Response(bookmark),
    new Response(null, { status: 410 }),
    new Response(event("ADDED", "8")),
    new Response(bookmark),
  ];
  context.mock.method(globalThis, "fetch", async (url: URL) => {
    requests.push(url.searchParams);
    assert.ok(responses.length);
    return responses.shift()!;
  });
  const client = new KubernetesApiClient("http://localhost", "test-token");
  const path = "/api/v1/pods?labelSelector=app%3Dweb&fieldSelector=old&resourceVersion=3&watch=false";
  const query = { fieldSelector: "spec.nodeName=node", resourceVersion: "5", sendInitialEvents: "true",
    resourceVersionMatch: "NotOlderThan" };
  const watch = client.watch(path, query, new AbortController().signal);
  try {
    assert.equal((await watch.next()).value?.type, "BOOKMARK");
    assert.equal((await watch.next()).value?.type, "ADDED");
    assert.equal((await watch.next()).value?.type, "BOOKMARK");
    assert.deepEqual(requests.map(params => params.get("resourceVersion")), ["5", "10", null, null]);
    assert.deepEqual(requests.map(params => params.get("sendInitialEvents")), ["true", null, "true", "true"]);
    assert.deepEqual(requests.map(params => params.get("resourceVersionMatch")), ["NotOlderThan", null, "NotOlderThan", "NotOlderThan"]);
    for (const params of requests) {
      assert.deepEqual(params.getAll("labelSelector"), ["app=web"]);
      assert.deepEqual(params.getAll("fieldSelector"), [query.fieldSelector]);
      assert.deepEqual(params.getAll("watch"), ["true"]);
    }
  } finally { await watch.return(undefined); }
});

test("an interrupted watch resumes at the last bookmark and never checkpoints an error", async (context) => {
  const versions: Array<string | null> = [];
  const retries: unknown[] = [];
  const first = event("ADDED", "rev-2", "first"), second = event("ADDED", "rev-2", "second");
  const responses = [
    new Response(event("BOOKMARK", "rev-1") + "\n" + first + "\n" + second.slice(0, -1)),
    new Response("proxy unavailable", { status: 503 }),
    new Response(first + "\n" + JSON.stringify({ type: "ERROR", object: { code: 429, metadata: { resourceVersion: "rev-3" } } })),
    new Response(first + "\n" + second),
  ];
  context.mock.method(globalThis, "fetch", async (url: URL) => {
    versions.push(url.searchParams.get("resourceVersion"));
    assert.ok(responses.length);
    return responses.shift()!;
  });
  const client = new KubernetesApiClient("http://localhost", "test-token");
  const received: unknown[] = [];
  for await (const change of client.watch("/api/v1/pods", { resourceVersion: "start" }, new AbortController().signal,
    { replayLastRevision: true, onRetry: error => retries.push(error) })) {
    received.push(change);
    if (received.length === 5) break;
  }
  assert.deepEqual(received, [event("BOOKMARK", "rev-1"), first, first, first, second].map(line => JSON.parse(line)));
  assert.deepEqual(versions, ["start", "rev-1", "rev-1", "rev-1"]);
  assert.equal(retries.length, 3);
  assert.ok(retries[1] instanceof KubernetesApiError && retries[1].statusCode === 503);
  assert.ok(retries[2] instanceof KubernetesApiError && retries[2].statusCode === 429);
});

test("aborting a watch discards events buffered in the same chunk and closes the reader", async (context) => {
  const controller = new AbortController();
  let canceled = false;
  context.mock.method(globalThis, "fetch", async () => new Response(new ReadableStream({
    start(stream) { stream.enqueue(encoded(event("ADDED", "1") + "\n" + event("DELETED", "2") + "\n")); },
    cancel() { canceled = true; },
  })));
  const client = new KubernetesApiClient("http://localhost", "test-token");
  const watch = client.watch("/api/v1/pods", {}, controller.signal);
  assert.equal((await watch.next()).value?.type, "ADDED");
  controller.abort();
  assert.equal((await watch.next()).done, true);
  assert.equal(canceled, true);
});

test("watch recovery surfaces permanent HTTP errors and malformed complete records", async (context) => {
  const responses = [
    new Response("access denied", { status: 403 }), new Response('{"type":\n'), new Response("null\n"),
    new Response("invalid"),
  ];
  const requests = context.mock.method(globalThis, "fetch", async () => {
    assert.ok(responses.length);
    return responses.shift()!;
  });
  const client = new KubernetesApiClient("http://localhost", "test-token");
  const next = () => client.watch("/api/v1/pods", {}, new AbortController().signal).next();
  await assert.rejects(next(), (error: unknown) => error instanceof KubernetesApiError && error.statusCode === 403);
  await assert.rejects(next(), SyntaxError);
  await assert.rejects(next(), /invalid watch event/);
  await assert.rejects(client.list("/api/v1/pods"), /invalid JSON with HTTP 200/);
  assert.equal(requests.mock.callCount(), 4);
});

test("node API watches decode split events and preserve the last revision", async (context) => {
  const requests: URL[] = [];
  const body = encoded("\n" + event("ADDED", "10", "café") + "\n" + event("BOOKMARK", "11") + "\n" + event("MODIFIED", "12"));
  const split = body.indexOf(0xc3) + 1;
  context.mock.method(globalThis, "fetch", async (input: URL | RequestInfo, init?: RequestInit) => {
    requests.push(new URL(String(input)));
    assert.equal(new Headers(init?.headers).get("accept"), "application/json;stream=watch");
    return stream(body.slice(0, split), body.slice(split, split + 3), body.slice(split + 3));
  });
  const client = new KubernetesApiClient("http://localhost", "test-token");
  const watch = client.watch("/api/v1/pods", { resourceVersion: "7", fieldSelector: "spec.nodeName=node" }, new AbortController().signal);
  try {
    const events = [await watch.next(), await watch.next(), await watch.next()];
    assert.deepEqual(events.map((entry) => entry.value?.type), ["ADDED", "BOOKMARK", "MODIFIED"]);
    assert.equal((events[0]?.value?.object as { metadata: { name: string } }).metadata.name, "café");
    assert.equal(requests[0]?.searchParams.get("resourceVersion"), "7");
    assert.equal(requests[0]?.searchParams.get("fieldSelector"), "spec.nodeName=node");
    assert.equal(requests[0]?.searchParams.get("allowWatchBookmarks"), "true");
  } finally { await watch.return(undefined); }
});

test("node API watches relist after expired HTTP and streamed revisions", async (context) => {
  for (const expired of ["http", "stream"] as const) {
    const requests: URL[] = [];
    const fetchMock = context.mock.method(globalThis, "fetch", async (input: URL | RequestInfo) => {
      requests.push(new URL(String(input)));
      if (requests.length === 1) {
        if (expired === "http") return Response.json({ reason: "Expired" }, { status: 410 });
        return stream(encoded(JSON.stringify({ type: "ERROR", object: { code: 410, reason: "Expired" } }) + "\n"));
      }
      return stream(encoded(event("ADDED", "20") + "\n"));
    });
    const client = new KubernetesApiClient("http://localhost", "test-token");
    const watch = client.watch("/api/v1/pods", { resourceVersion: "9" }, new AbortController().signal);
    try {
      assert.equal((await watch.next()).value?.type, "ADDED");
      assert.equal(requests[0]?.searchParams.get("resourceVersion"), "9");
      assert.equal(requests[1]?.searchParams.has("resourceVersion"), false);
    } finally {
      await watch.return(undefined);
      fetchMock.mock.restore();
    }
  }
});

test("node API watches retry temporary failures and surface permanent responses", async (context) => {
  let requests = 0;
  const fetchMock = context.mock.method(globalThis, "fetch", async () => {
    if (++requests === 1) throw new TypeError("connection unavailable");
    if (requests === 2) return Response.json({ reason: "Unavailable", message: "retry" }, { status: 503 });
    return stream(encoded(event("ADDED", "30") + "\n"));
  });
  const client = new KubernetesApiClient("http://localhost", "test-token");
  const watch = client.watch("/api/v1/pods", {}, new AbortController().signal);
  try {
    assert.equal((await watch.next()).value?.type, "ADDED");
    assert.equal(requests, 3);
  } finally {
    await watch.return(undefined);
    fetchMock.mock.restore();
  }
  const permanent = context.mock.method(globalThis, "fetch", async () => Response.json({
    reason: "NotFound", message: "missing", details: { causes: [{ field: "path", message: "missing" }] },
  }, { status: 404 }));
  try {
    const failed = client.watch("/api/v1/pods", {}, new AbortController().signal);
    await assert.rejects(failed.next(), (error: unknown) => error instanceof KubernetesApiError &&
      error.statusCode === 404 && error.message === "missing: path: missing");
  } finally { permanent.mock.restore(); }
});

test("node API watches can delegate expired revisions to the caller", async (context) => {
  context.mock.method(globalThis, "fetch", async () => Response.json({ reason: "Expired" }, { status: 410 }));
  const client = new KubernetesApiClient("http://localhost", "test-token");
  const watch = client.watch("/api/v1/pods", { resourceVersion: "1" }, new AbortController().signal, { restartOnExpired: true });
  await assert.rejects(watch.next(), (error: unknown) => error instanceof KubernetesApiError && error.statusCode === 410);
  const aborted = client.watch("/api/v1/pods", {}, AbortSignal.abort());
  assert.equal((await aborted.next()).done, true);
});

test("a client uses its own transport for list pages, a fragmented watch and reconnects", async () => {
  const calls: string[] = [];
  const large = event("MODIFIED", "9007199254740993", "Zürich⇄東京🚅".repeat(4096));
  const tail = event("DELETED", "9007199254740994");
  const source = encoded(large + "\r\n\n" + tail);
  const chunks: Uint8Array[] = [];
  for (let start = 0; start < source.length; start += 67) chunks.push(source.subarray(start, start + 67));
  const client = new KubernetesApiClient("https://example.test", "local", {
    requestTimeoutMs: 1234,
    async fetch(url, init) {
      calls.push(url.pathname);
      assert.ok(init.signal);
      assert.equal(url.searchParams.get("labelSelector"), "app=fare");
      if (!url.searchParams.has("watch")) {
        return Response.json({ items: [], metadata: { resourceVersion: "9007199254740992" } });
      }
      assert.equal(url.searchParams.get("resourceVersion"), "9007199254740992");
      if (calls.length === 2) return stream(encoded('{"type":"ADDED","object":{"name":"'), Uint8Array.of(0xf0, 0x9f));
      return stream(...chunks);
    },
  });
  const changes = client.listAndWatch("/api/v1/configmaps?labelSelector=app%3Dfare", AbortSignal.timeout(10_000));
  try {
    assert.deepEqual((await changes.next()).value, { type: "SNAPSHOT", resourceVersion: "9007199254740992", items: [] });
    assert.deepEqual((await changes.next()).value, { ...JSON.parse(large), resourceVersion: "9007199254740993" });
    assert.deepEqual((await changes.next()).value, { ...JSON.parse(tail), resourceVersion: "9007199254740994" });
    assert.deepEqual(calls, Array(3).fill("/api/v1/configmaps"));
  } finally {
    await changes.return(undefined);
  }
});

test("a damaged UTF-8 field never becomes a watch update with replacement text", async () => {
  const client = new KubernetesApiClient("https://example.test", "local", {
    fetch: async () => stream(encoded('{"type":"ADDED","object":{"name":"'), Uint8Array.of(0xff), encoded('"}}\n')),
  });
  const watch = client.watch("/api/v1/configmaps", {}, AbortSignal.timeout(5000));
  await assert.rejects(watch.next(), /invalid UTF-8/);
});
