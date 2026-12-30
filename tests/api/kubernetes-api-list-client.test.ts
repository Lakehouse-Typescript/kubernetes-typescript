import assert from "node:assert/strict";
import test from "node:test";
import { KubernetesApiClient, KubernetesApiError } from "../../src/client/index.js";

const client = () => new KubernetesApiClient("http://localhost", "test-token");

test("listPages follows opaque tokens on demand, including after an empty page", async (context) => {
  const requests: URL[] = [];
  const token = "next/+ =?&%";
  context.mock.method(globalThis, "fetch", async (input: URL | RequestInfo) => {
    requests.push(new URL(String(input)));
    return Response.json({
      metadata: { resourceVersion: "rev/a", continue: requests.length === 1 ? token : "" },
      items: requests.length === 1 ? [] : [{ name: "second" }],
    });
  });
  const query = new URLSearchParams({ limit: "3", fieldSelector: "spec.nodeName=node-1", labelSelector: "app in (a,b)",
    resourceVersion: "rev/a", resourceVersionMatch: "Exact" });
  const pages = client().listPages<{ name: string }>("/api/v1/pods?" + query);
  assert.equal(requests.length, 0);
  const first = await pages.next();
  assert.ok(!first.done);
  assert.deepEqual(first.value.items, []);
  assert.equal(requests.length, 1);
  assert.equal(requests[0]?.search, "?" + query);
  first.value.metadata!.continue = "mutated by caller";
  const second = await pages.next();
  assert.ok(!second.done);
  assert.equal(second.value.items[0]?.name, "second");
  assert.equal((await pages.next()).done, true);
  assert.equal(requests.length, 2);
  query.delete("resourceVersion");
  query.delete("resourceVersionMatch");
  query.set("continue", token);
  assert.equal(requests[1]?.search, "?" + query);
});

test("listPages stops on early return and cancellation without fetching more pages", async (context) => {
  let requests = 0;
  const controller = new AbortController();
  context.mock.method(globalThis, "fetch", async (input: URL | RequestInfo) => {
    requests++;
    assert.equal(String(input), "http://localhost/api/v1/pods?limit=500");
    return Response.json({ metadata: { resourceVersion: "2", continue: "more" }, items: [] });
  });
  for await (const page of client().listPages("/api/v1/pods")) {
    assert.equal(page.metadata?.continue, "more");
    break;
  }
  const pages = client().listPages("/api/v1/pods", controller.signal);
  await pages.next();
  controller.abort(new Error("stop"));
  await assert.rejects(pages.next(), /stop/);
  await assert.rejects(client().listPages("/api/v1/pods", controller.signal).next(), /stop/);
  assert.equal(requests, 2);
});

test("listPages surfaces expiration instead of mixing snapshots or repeating earlier items", async (context) => {
  let requests = 0;
  context.mock.method(globalThis, "fetch", async () => {
    if (++requests === 1) return Response.json({ metadata: { resourceVersion: "5", continue: "a" }, items: [1] });
    return Response.json({ reason: "Expired", message: "expired", metadata: { continue: "replacement" } }, { status: 410 });
  });
  const pages = client().listPages<number>("/api/v1/pods");
  assert.deepEqual((await pages.next()).value?.items, [1]);
  await assert.rejects(pages.next(), (error: unknown) => error instanceof KubernetesApiError && error.statusCode === 410);
  assert.equal(requests, 2);
});

test("listPages rejects invalid pages before yielding them", async (context) => {
  const responses = [
    { metadata: {} },
    { metadata: { continue: 42 }, items: [] },
    { metadata: { continue: "more" }, items: [] },
    { metadata: { resourceVersion: "10", continue: "start" }, items: [] },
    { metadata: { resourceVersion: "10", continue: "next" }, items: [] },
    { metadata: { resourceVersion: "11" }, items: [] },
  ];
  context.mock.method(globalThis, "fetch", async () => Response.json(responses.shift()));
  const path = "/api/v1/pods";
  await assert.rejects(client().listPages(path).next(), /items array/);
  await assert.rejects(client().listPages(path).next(), /invalid continuation/);
  await assert.rejects(client().listPages(path).next(), /resource version/);
  await assert.rejects(client().listPages(path + "?continue=start").next(), /repeated a continuation/);
  const pages = client().listPages(path);
  await pages.next();
  await assert.rejects(pages.next(), /resource version/);
});

test("resuming with a saved token omits version constraints from the first request", async (context) => {
  context.mock.method(globalThis, "fetch", async (input: URL) => {
    assert.equal(input.searchParams.get("continue"), "saved/+");
    assert.equal(input.searchParams.get("labelSelector"), "app=web");
    assert.equal(input.searchParams.has("resourceVersion"), false);
    assert.equal(input.searchParams.has("resourceVersionMatch"), false);
    return Response.json({ metadata: { resourceVersion: "7" }, items: [] });
  });
  const query = new URLSearchParams({ continue: "saved/+", resourceVersion: "7", resourceVersionMatch: "Exact", labelSelector: "app=web" });
  const result = await client().listPages("/api/v1/pods?" + query).next();
  assert.equal(result.value?.metadata?.resourceVersion, "7");
});
