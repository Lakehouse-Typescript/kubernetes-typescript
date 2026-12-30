import assert from "node:assert/strict";
import type { IncomingMessage } from "node:http";
import test from "node:test";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

type AuditContext = {
  auditID: string;
  requestURI: string;
  sourceIPs: string[];
  userAgent?: string;
  match: { verb: string; nonResourceURL?: string; resource?: string };
  objectRef?: {
    apiGroup: string;
    apiVersion: string;
    resource: string;
    namespace?: string;
    name?: string;
    subresource?: string;
  };
};

type AuditContextProbe = {
  auditRequestContext(request: IncomingMessage, url: URL, auditID: string): Promise<AuditContext>;
};

test("API audit contexts accept array-valued proxy headers and malformed request paths", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test-token" });
  const probe = server as unknown as AuditContextProbe;
  try {
    const request = {
      method: "GET",
      url: "/healthz",
      headers: {
        "x-forwarded-for": ["198.51.100.8", "::1", "198.51.100.8"],
        "x-real-ip": ["203.0.113.8", "203.0.113.9"],
        "user-agent": "coverage-test/1",
      },
      socket: { remoteAddress: "::ffff:127.0.0.1" },
    } as unknown as IncomingMessage;
    const context = await probe.auditRequestContext(request, new URL("http://localhost/healthz"), "audit-array");
    assert.deepEqual(context.sourceIPs, ["198.51.100.8", "::1", "203.0.113.8", "127.0.0.1"]);
    assert.equal(context.userAgent, "coverage-test/1");

    const malformed = { headers: {}, socket: {} } as unknown as IncomingMessage;
    const fallback = await probe.auditRequestContext(malformed, new URL("http://localhost/%E0%A4%A"), "audit-malformed");
    assert.equal(fallback.requestURI, "/%E0%A4%A");
    assert.deepEqual(fallback.match, { username: "", groups: [], verb: "get", nonResourceURL: "/%E0%A4%A" });
    assert.deepEqual(fallback.sourceIPs, []);
  } finally {
    await server.close();
  }
});

test("API audit contexts include resource object references only for named requests", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test-token" });
  const probe = server as unknown as AuditContextProbe;
  try {
    const named = await probe.auditRequestContext({
      method: "PATCH",
      url: "/apis/apps/v1/namespaces/team/deployments/web/status?fieldManager=test",
      headers: { "user-agent": ["array-valued-agent"] },
      socket: { remoteAddress: "::ffff:192.0.2.8" },
    } as unknown as IncomingMessage,
    new URL("http://localhost/apis/apps/v1/namespaces/team/deployments/web/status?fieldManager=test"), "audit-resource");
    assert.deepEqual(named.match, {
      username: "", groups: [], verb: "patch", group: "apps", resource: "deployments", subresource: "status",
      namespace: "team", name: "web",
    });
    assert.deepEqual(named.objectRef, {
      apiGroup: "apps", apiVersion: "v1", resource: "deployments", namespace: "team", name: "web", subresource: "status",
    });
    assert.equal(named.requestURI, "/apis/apps/v1/namespaces/team/deployments/web/status?fieldManager=test");
    assert.deepEqual(named.sourceIPs, ["192.0.2.8"]);
    assert.equal(named.userAgent, undefined);

    const collection = await probe.auditRequestContext({
      method: "GET",
      url: "/api/v1/namespaces/team/pods",
      headers: {},
      socket: {},
    } as unknown as IncomingMessage,
    new URL("http://localhost/api/v1/namespaces/team/pods"), "audit-collection");
    assert.equal(collection.match.verb, "list");
    assert.equal(collection.match.resource, "pods");
    assert.equal(collection.objectRef, undefined);
    assert.deepEqual(collection.sourceIPs, []);
  } finally {
    await server.close();
  }
});
