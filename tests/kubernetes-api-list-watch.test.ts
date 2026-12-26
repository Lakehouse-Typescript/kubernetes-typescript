import assert from "node:assert/strict";
import test from "node:test";
import { KubernetesApiClient, KubernetesApiError } from "../src/client/index.js";

const path = "/api/v1/pods";
const client = () => new KubernetesApiClient("http://localhost", "test-token");
const expired = () => Response.json({ reason: "Expired" }, { status: 410 });
const page = (version: string, names: string[], token = "") => Response.json({
  metadata: { resourceVersion: version, continue: token }, items: names.map(name => ({ metadata: { name } })),
});
const stream = (...events: unknown[]) => new Response(events.map(event => JSON.stringify(event) + "\n").join(""));

test("listAndWatch publishes the complete snapshot before watching the same selectors", async (context) => {
  const requests: URL[] = [];
  const modified = { type: "MODIFIED", object: { metadata: { name: "b", resourceVersion: "rev-b" } } };
  const responses = [
    page("rev-a", ["a"], "next/+"), page("rev-a", ["b"]),
    stream(modified, { type: "BOOKMARK", object: { metadata: { resourceVersion: "rev-c" } } }),
  ];
  context.mock.method(globalThis, "fetch", async (url: URL) => {
    requests.push(url);
    return responses.shift()!;
  });
  const controller = new AbortController();
  const query = new URLSearchParams({ limit: "1", fieldSelector: "spec.nodeName=node", labelSelector: "app in (a,b)" });
  const changes = client().listAndWatch(path + "?" + query, controller.signal);
  const initial = await changes.next();
  assert.ok(!initial.done && initial.value.type === "SNAPSHOT");
  assert.deepEqual(initial.value.items.map(item => item.metadata.name), ["a", "b"]);
  assert.equal(initial.value.resourceVersion, "rev-a");
  assert.equal(requests.length, 2);
  assert.equal(requests[1]?.searchParams.get("continue"), "next/+");
  initial.value.resourceVersion = "changed-by-caller";
  assert.deepEqual((await changes.next()).value, { ...modified, resourceVersion: "rev-b" });
  assert.deepEqual((await changes.next()).value, { type: "BOOKMARK", resourceVersion: "rev-c" });
  assert.equal(requests.length, 3);
  for (const url of requests) {
    assert.equal(url.pathname, path);
    assert.equal(url.searchParams.get("fieldSelector"), "spec.nodeName=node");
    assert.equal(url.searchParams.get("labelSelector"), "app in (a,b)");
  }
  const watch = requests[2]!.searchParams;
  assert.equal(watch.get("watch"), "true");
  assert.equal(watch.get("resourceVersion"), "rev-a");
  assert.equal(watch.has("limit"), false);
  assert.equal(watch.has("continue"), false);
  controller.abort();
  assert.equal((await changes.next()).done, true);
});

test("listAndWatch discards expired pages and replaces state after HTTP and streamed watch expiration", async (context) => {
  const responses = [
    page("1", ["partial"], "stale"), expired(), page("2", ["old"]), expired(),
    page("3", []), stream({ type: "ERROR", object: { code: 410, reason: "Expired" } }),
    page("4", ["new"]), stream({ type: "ADDED", object: { metadata: { name: "live", resourceVersion: "5" } } }),
  ];
  const requests: URL[] = [];
  context.mock.method(globalThis, "fetch", async (url: URL) => {
    requests.push(url);
    assert.ok(responses.length);
    return responses.shift()!;
  });
  const changes = client().listAndWatch(path, new AbortController().signal);
  try {
    for (const [resourceVersion, names] of [["2", ["old"]], ["3", []], ["4", ["new"]]] as const) {
      const snapshot = await changes.next();
      assert.ok(!snapshot.done && snapshot.value.type === "SNAPSHOT");
      assert.equal(snapshot.value.resourceVersion, resourceVersion);
      assert.deepEqual(snapshot.value.items.map(item => item.metadata.name), names);
    }
    assert.equal((await changes.next()).value?.type, "ADDED");
    assert.equal(requests[2]?.searchParams.has("continue"), false);
    assert.deepEqual(requests.filter(url => url.searchParams.has("watch")).map(url => url.searchParams.get("resourceVersion")),
      ["2", "3", "4"]);
  } finally { await changes.return(undefined); }
});

test("listAndWatch rejects partial requests, missing versions and non-expiration errors", async (context) => {
  const signal = new AbortController().signal;
  const responses = [
    Response.json({ items: [] }),
    Response.json({ reason: "Forbidden" }, { status: 403 }),
    page("1", []), stream({ type: "MODIFIED", object: { metadata: {} } }),
  ];
  const requests = context.mock.method(globalThis, "fetch", async () => responses.shift()!);
  for (const query of ["continue=partial", "resourceVersion=7", "watch=true", "limit=1&limit=2"]) {
    await assert.rejects(client().listAndWatch(path + "?" + query, signal).next(), /listAndWatch/);
  }
  assert.equal((await client().listAndWatch(path, AbortSignal.abort()).next()).done, true);
  assert.equal(requests.mock.callCount(), 0);
  await assert.rejects(client().listAndWatch(path, signal).next(), /resource version/);
  await assert.rejects(client().listAndWatch(path, signal).next(), (error: unknown) =>
    error instanceof KubernetesApiError && error.statusCode === 403);
  const changes = client().listAndWatch(path, signal);
  await changes.next();
  await assert.rejects(changes.next(), /resource version/);
  assert.equal(requests.mock.callCount(), 4);
});

test("listAndWatch replays the last revision when a watch ends between two changes", async (context) => {
  const event = (name: string) => ({ type: "ADDED", object: { metadata: { name, resourceVersion: "2" } } });
  const requests: URL[] = [];
  const responses = [page("1", []), stream(event("a")), stream(event("a"), event("b"))];
  context.mock.method(globalThis, "fetch", async (url: URL) => {
    requests.push(url);
    assert.ok(responses.length);
    return responses.shift()!;
  });
  const names: string[] = [];
  for await (const change of client().listAndWatch(path, new AbortController().signal)) {
    if (change.type === "ADDED") names.push(change.object.metadata.name!);
    if (names.length === 3) break;
  }
  assert.deepEqual(names, ["a", "a", "b"]);
  assert.deepEqual(requests.map(request => request.searchParams.get("resourceVersion")), [null, "1", "1"]);
});

test("an ERROR cannot mark a partially delivered revision complete", async (context) => {
  const added = (name: string) => ({ type: "ADDED", object: { metadata: { name, resourceVersion: "6" } } });
  const requests: Array<string | null> = [];
  const responses = [
    page("5", []),
    stream(added("a"), { type: "ERROR", object: { code: 503, metadata: { resourceVersion: "99" } } }),
    stream(added("a"), added("b")),
  ];
  context.mock.method(globalThis, "fetch", async (url: URL) => {
    requests.push(url.searchParams.get("resourceVersion"));
    assert.ok(responses.length);
    return responses.shift()!;
  });
  const names: string[] = [];
  for await (const change of client().listAndWatch(path, new AbortController().signal)) {
    if (change.type === "ADDED") names.push(change.object.metadata.name!);
    if (names.length === 3) break;
  }
  assert.deepEqual(requests, [null, "5", "5"]);
  assert.deepEqual(names, ["a", "a", "b"]);
});

test("listAndWatch restarts a partial list even when HTTP 410 carries plain text", async (context) => {
  const responses = [page("1", ["partial"], "next"), new Response("Gone", { status: 410 }), page("2", ["new"])];
  context.mock.method(globalThis, "fetch", async () => {
    assert.ok(responses.length);
    return responses.shift()!;
  });
  const changes = client().listAndWatch(path, new AbortController().signal);
  try {
    const snapshot = await changes.next();
    assert.ok(!snapshot.done && snapshot.value.type === "SNAPSHOT");
    assert.deepEqual(snapshot.value.items.map(item => item.metadata.name), ["new"]);
  } finally { await changes.return(undefined); }
});
