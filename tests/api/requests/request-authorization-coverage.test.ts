import assert from "node:assert/strict";
import type { IncomingMessage } from "node:http";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { AuthorizationAttributes } from "../../../src/auth/rbac-authorizer.js";
import { requestAuthorizationAttributes } from "../../../src/server/request-authorization.js";

function request(method?: string): IncomingMessage {
  return { method } as IncomingMessage;
}

const apiService = { apiVersion: "apiregistration.k8s.io/v1", kind: "APIService",
  metadata: { name: "v1.external.example" } };

async function attributes(
  method: string | undefined,
  path: string,
  registry = new ResourceRegistry(),
  serviceFor: (group: string, version: string) => Promise<typeof apiService | undefined> = async () => undefined,
): Promise<AuthorizationAttributes> {
  const url = new URL("http://localhost" + path);
  return requestAuthorizationAttributes(request(method), url, url.pathname.split("/").filter(Boolean), registry,
    serviceFor as Parameters<typeof requestAuthorizationAttributes>[4]);
}

test("authorization attributes distinguish non-resource, watch and named built-in routes", async () => {
  assert.deepEqual(await attributes("HEAD", "/readyz"), { verb: "get", nonResourceURL: "/readyz" });
  assert.deepEqual(await attributes(undefined, "/healthz"), { verb: "get", nonResourceURL: "/healthz" });
  assert.deepEqual(await attributes("GET", "/api/v1/watch/pods"), { verb: "watch", group: "", resource: "pods" });
  assert.deepEqual(await attributes("GET", "/api/v1/namespaces/ns/pods?watch=1"), {
    verb: "watch", group: "", resource: "pods", namespace: "ns",
  });
  assert.deepEqual(await attributes("GET", "/api/v1/pods?fieldSelector=metadata.name%3Dweb"), {
    verb: "list", group: "", resource: "pods", name: "web", fieldSelector: "metadata.name=web",
  });
  assert.deepEqual(await attributes("GET", "/api/v1/pods?fieldSelector=metadata.name%3Dweb%2Cmetadata.name%3Dother"), {
    verb: "list", group: "", resource: "pods", fieldSelector: "metadata.name=web,metadata.name=other",
  });
  assert.deepEqual(await attributes("GET", "/api/v1/pods?fieldSelector=metadata.name%21%3Dweb"), {
    verb: "list", group: "", resource: "pods", fieldSelector: "metadata.name!=web",
  });
  assert.deepEqual(await attributes("GET", "/api/v1/namespaces/ns/pods/web/exec"), {
    verb: "create", group: "", resource: "pods", namespace: "ns", name: "web", subresource: "exec",
  });
  assert.deepEqual(await attributes("GET", "/api/v1/proxy/nodes/worker/healthz"), {
    verb: "proxy", group: "", resource: "nodes", name: "worker",
  });
  assert.deepEqual(await attributes("POST", "/api/v1/proxy/namespaces/ns/pods/web/exec"), {
    verb: "proxy", group: "", resource: "pods", namespace: "ns", name: "web",
  });
});

test("authorization attributes map every HTTP method to a resource verb", async () => {
  const cases: Array<[string | undefined, string]> = [
    [undefined, "list"], ["GET", "list"], ["HEAD", "list"], ["POST", "create"], ["PUT", "update"],
    ["PATCH", "patch"], ["DELETE", "deletecollection"], ["OPTIONS", ""], ["TRACE", "trace"],
  ];
  for (const [method, verb] of cases) {
    assert.equal((await attributes(method, "/api/v1/pods")).verb, verb, String(method));
  }
  assert.equal((await attributes("GET", "/api/v1/namespaces/ns/pods/web?watch=true")).verb, "get");
  assert.equal((await attributes("DELETE", "/api/v1/namespaces/ns/pods/web")).verb, "delete");
  assert.equal((await attributes("GET", "/api/v1/pods?watch=false")).verb, "list");
  assert.equal((await attributes("GET", "/api/v1/pods?watch=0")).verb, "list");
});

test("aggregated API authorization parses namespaced paths and falls back by method", async () => {
  const serviceFor = async (group: string, version: string) =>
    group === "external.example" && version === "v1" ? apiService : undefined;
  assert.deepEqual(await attributes("GET", "/apis/external.example/v1/widgets?fieldSelector=metadata.name%3Done",
    undefined, serviceFor), {
    verb: "list", group: "external.example", resource: "widgets", name: "one",
  });
  assert.deepEqual(await attributes("PATCH", "/apis/external.example/v1/namespaces/ns/widgets/name/status",
    undefined, serviceFor), {
    verb: "patch", group: "external.example", resource: "widgets", subresource: "status", namespace: "ns", name: "name",
  });
  assert.deepEqual(await attributes(undefined, "/apis/external.example/v1/namespaces/ns/widgets/name",
    undefined, serviceFor), {
    verb: "get", group: "external.example", resource: "widgets", namespace: "ns", name: "name",
  });
  const cases: Array<[string, string]> = [
    ["GET", "list"], ["HEAD", "list"], ["POST", "create"], ["PUT", "update"],
    ["PATCH", "patch"], ["DELETE", "deletecollection"], ["OPTIONS", "options"],
  ];
  for (const [method, verb] of cases) {
    assert.equal((await attributes(method, "/apis/external.example/v1/widgets", undefined, serviceFor)).verb, verb, method);
  }
  assert.equal((await attributes("GET", "/apis/external.example/v1/widgets?watch=true", undefined, serviceFor)).verb, "watch");
  assert.equal((await attributes("DELETE", "/apis/external.example/v1/widgets/one", undefined, serviceFor)).verb, "delete");
  await assert.rejects(attributes("GET", "/apis/external.example/v1/widgets"), /could not find the requested resource/);
  await assert.rejects(attributes("GET", "/apis/missing.example/v1/widgets", undefined, serviceFor), /could not find the requested resource/);
});

test("invalid resource routes and invalid metadata-name selectors do not invent names", async () => {
  for (const selector of ["metadata.name=", "metadata.name=.", "metadata.name=..", "metadata.name=has/slash",
    "metadata.name=has%percent"]) {
    assert.equal((await attributes("GET", "/api/v1/pods?fieldSelector=" + encodeURIComponent(selector))).name, undefined, selector);
  }
  await assert.rejects(attributes("GET", "/api/v1/unknown-resource"), /could not find the requested resource/);
});
