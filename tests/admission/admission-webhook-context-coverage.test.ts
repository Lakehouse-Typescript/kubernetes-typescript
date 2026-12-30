import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";

interface AdmissionContextAccess {
  admissionConditionsMatch(...args: unknown[]): Promise<boolean>;
}

test("webhook match conditions receive complete, absent, and CONNECT request context", async () => {
  const registry = new ResourceRegistry();
  const configMaps = registry.getByPlural("configmaps", "", "v1")!;
  const pods = registry.getByPlural("pods", "", "v1")!;
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, shutdownGracePeriodMs: 0 });
  const access = server as unknown as AdmissionContextAccess;
  const object: KubernetesObject = { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "app", namespace: "default" } };
  const route = { resource: configMaps, group: "", version: "v1", namespace: "default", name: "app", subresource: "status" };

  try {
    assert.equal(await access.admissionConditionsMatch(
      { matchConditions: [{ expression: "request.operation == 'UPDATE' && request.name == 'app' && " +
        "request.namespace == 'default' && request.subResource == 'status' && request.options.fieldManager == 'coverage' && " +
        "request.userInfo.uid == 'user-id' && object.metadata.name == 'app' && oldObject.metadata.name == 'app' && " +
        "namespaceObject == null" }] },
      configMaps, configMaps, route, "UPDATE", object, object, { username: "test", uid: "user-id", groups: [] },
      false, { fieldManager: "coverage" }, "request-uid",
    ), true);

    assert.equal(await access.admissionConditionsMatch(
      { matchConditions: [{ expression: "object.kind == 'PodExecOptions' && request.operation == 'CONNECT'" }] },
      pods, pods, { resource: pods, group: "", version: "v1", namespace: "default", name: "app", subresource: "exec" },
      "CONNECT", { apiVersion: "v1", kind: "PodExecOptions", metadata: {}, command: ["true"] }, undefined,
      { username: "test", groups: [] }, false, undefined, "request-uid",
    ), true);

    const partialRegistry = new Proxy(registry, {
      get(target, property, receiver) {
        if (property === "getByPlural") {
          return (plural: string, group?: string, version?: string) =>
            plural === "namespaces" ? undefined : target.getByPlural(plural, group, version);
        }
        return Reflect.get(target, property, receiver) as unknown;
      },
    });
    const partialServer = new KubeApiServer({ host: "127.0.0.1", port: 0, registry: partialRegistry, shutdownGracePeriodMs: 0 });
    try {
      const partialAccess = partialServer as unknown as AdmissionContextAccess;
      assert.equal(await partialAccess.admissionConditionsMatch(
        { matchConditions: [{ expression: "object == null && oldObject == null && namespaceObject == null" }] },
        configMaps, configMaps, { resource: configMaps, group: "", version: "v1", namespace: "default" },
        "DELETE", undefined, undefined, { username: "test", groups: [] }, false, undefined, "request-uid",
      ), true);
    } finally {
      await partialServer.close();
    }
  } finally {
    await server.close();
  }
});
