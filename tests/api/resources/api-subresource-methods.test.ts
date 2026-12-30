import assert from "node:assert/strict";
import test from "node:test";
import { ApiError, type ApiErrorReason } from "../../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

test("resource subresources accept their supported methods and require the right scope", () => {
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods")!, namespaces = registry.getByPlural("namespaces")!;
  const requests = registry.getByPlural("certificatesigningrequests", "certificates.k8s.io", "v1")!;
  const server = Object.create(KubeApiServer.prototype) as {
    validateResourceSubresourceMethod(route: { subresource: string; namespace?: string; name?: string }, resource: ResourceDefinition, method: string): void;
  };
  const route = (subresource: string) => ({ subresource, namespace: "ns", name: "object" });
  const rejects = (subresource: string, resource: ResourceDefinition, method: string, reason: ApiErrorReason) => {
    assert.throws(() => server.validateResourceSubresourceMethod(route(subresource), resource, method),
      (error: unknown) => error instanceof ApiError && error.reason === reason);
  };
  for (const [subresource, resource, methods] of [
    ["status", pods, ["GET", "PUT", "PATCH"]], ["approval", requests, ["GET", "PUT", "PATCH"]],
    ["ephemeralcontainers", pods, ["GET", "PUT", "PATCH"]], ["resize", pods, ["GET", "PUT", "PATCH"]],
    ["finalize", namespaces, ["PUT"]], ["binding", pods, ["POST"]], ["eviction", pods, ["POST"]],
  ] as const) {
    for (const method of methods) server.validateResourceSubresourceMethod(route(subresource), resource, method);
    rejects(subresource, resource, "DELETE", "MethodNotAllowed");
  }
  rejects("approval", pods, "GET", "NotFound");
  for (const subresource of ["ephemeralcontainers", "resize"]) {
    rejects(subresource, namespaces, "GET", "NotFound");
    for (const incomplete of [{ subresource, name: "object" }, { subresource, namespace: "ns" }]) {
      assert.throws(() => server.validateResourceSubresourceMethod(incomplete, pods, "PATCH"),
        (error: unknown) => error instanceof ApiError && error.reason === "BadRequest");
    }
  }
  rejects("finalize", pods, "PUT", "MethodNotAllowed");
  rejects("eviction", namespaces, "POST", "MethodNotAllowed");
});

test("resource subresource dispatch validates upgrade routes, proxy methods, and token issuance", async () => {
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods")!;
  const services = registry.getByPlural("services")!;
  const accounts = registry.getByPlural("serviceaccounts")!;
  const server = Object.create(KubeApiServer.prototype) as {
    handleResourceSubresource(...args: unknown[]): Promise<unknown>;
  };
  const invoke = (resource: ResourceDefinition, subresource: string | undefined, method: string) =>
    server.handleResourceSubresource({}, {}, new URL("http://kubernetes.default"), {
      namespace: "ns", name: "object", ...(subresource === undefined ? {} : { subresource }),
    }, resource, { username: "user", groups: [] }, method, false, "Strict", () => {});

  assert.equal(await invoke(pods, undefined, "GET"), false);
  await assert.rejects(invoke(pods, "unknown", "GET"), (error: unknown) => error instanceof ApiError && error.reason === "NotFound");
  await assert.rejects(invoke(services, "proxy", "TRACE"), (error: unknown) => error instanceof ApiError && error.reason === "MethodNotAllowed");
  await assert.rejects(invoke(pods, "exec", "PATCH"), (error: unknown) => error instanceof ApiError && error.reason === "MethodNotAllowed");
  await assert.rejects(invoke(pods, "exec", "GET"), (error: unknown) => error instanceof ApiError &&
    error.reason === "BadRequest" && /connection upgrade/.test(error.message));
  assert.ok(accounts.subresources?.includes("token"));
  await assert.rejects(invoke(accounts, "token", "POST"), (error: unknown) => error instanceof ApiError &&
    error.reason === "NotFound" && /issuance is not configured/.test(error.message));
});
