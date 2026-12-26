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

test("watch retries use HTTP status when the response is not JSON", async (context) => {
  const responses = [
    new Response("Too many requests", { status: 429 }),
    new Response("<html>Unavailable</html>", { status: 503 }),
    new Response("Forbidden", { status: 403 }),
  ];
  context.mock.method(globalThis, "fetch", async () => {
    assert.ok(responses.length);
    return responses.shift()!;
  });
  const retries: number[] = [];
  const client = new KubernetesApiClient("http://localhost", "test-token");
  const watch = client.watch("/api/v1/pods", {}, new AbortController().signal, {
    onRetry(error) {
      assert.ok(error instanceof KubernetesApiError);
      retries.push(error.statusCode);
    },
  });
  await assert.rejects(watch.next(), (error: unknown) => error instanceof KubernetesApiError && error.statusCode === 403);
  assert.deepEqual(retries, [429, 503]);
  context.mock.method(globalThis, "fetch", async () => new Response("bad JSON"));
  await assert.rejects(client.get("/api/v1/pods"), /invalid JSON with HTTP 200/);
});

test("watch ignores a trailing ERROR revision when resuming without replay", async (context) => {
  const requests: Array<string | null> = [];
  context.mock.method(globalThis, "fetch", async (url: URL) => {
    requests.push(url.searchParams.get("resourceVersion"));
    return requests.length === 1
      ? new Response(event("ADDED", "6") + "\n" + JSON.stringify({ type: "ERROR", object: { code: 500, metadata: { resourceVersion: "99" } } }))
      : new Response(event("MODIFIED", "7"));
  });
  const client = new KubernetesApiClient("http://localhost", "test-token");
  const watch = client.watch("/api/v1/pods", { resourceVersion: "5" }, new AbortController().signal);
  try {
    assert.equal((await watch.next()).value?.type, "ADDED");
    assert.equal((await watch.next()).value?.type, "MODIFIED");
    assert.deepEqual(requests, ["5", "6"]);
  } finally { await watch.return(undefined); }
});

test("abort stops events already buffered in the same chunk", async (context) => {
  context.mock.method(globalThis, "fetch", async () => new Response(event("ADDED", "1") + "\n" + event("DELETED", "2") + "\n"));
  const controller = new AbortController();
  const client = new KubernetesApiClient("http://localhost", "test-token");
  const watch = client.watch("/api/v1/pods", {}, controller.signal);
  assert.equal((await watch.next()).value?.type, "ADDED");
  controller.abort();
  assert.equal((await watch.next()).done, true);
});

test("malformed watch envelopes fail without retrying or yielding", async (context) => {
  const client = new KubernetesApiClient("http://localhost", "test-token");
  for (const body of ["null\n", "{}", '{"type":"ADDED","object":null}\n', '{"type":1,"object":{}}']) {
    const fetchMock = context.mock.method(globalThis, "fetch", async () => new Response(body));
    const watch = client.watch("/api/v1/pods", {}, new AbortController().signal, {
      onRetry() { assert.fail("malformed response must not retry"); },
    });
    await assert.rejects(watch.next(), /Invalid Kubernetes watch event/);
    fetchMock.mock.restore();
  }
});
