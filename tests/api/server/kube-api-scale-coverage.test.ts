import assert from "node:assert/strict";
import test from "node:test";
import { Readable } from "node:stream";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

function scaleResource(options: {
  apiVersion?: string;
  group?: string;
  version?: string;
  plural?: string;
  kind?: string;
  customScale?: ResourceDefinition["customScale"];
} = {}): ResourceDefinition {
  const group = options.group ?? "example.test";
  const version = options.version ?? "v1";
  const kind = options.kind ?? "Widget";
  return {
    apiVersion: options.apiVersion ?? `${group}/${version}`,
    group,
    version,
    plural: options.plural ?? "widgets",
    singularName: kind.toLowerCase(),
    kind,
    namespaced: true,
    verbs: ["get", "list", "create", "update", "patch"],
    subresources: ["scale"],
    implementedSubresources: ["scale"],
    ...(options.customScale === undefined ? {} : { customScale: options.customScale }),
  };
}

function registryWith(...resources: ResourceDefinition[]): ResourceRegistry {
  return new ResourceRegistry([...new ResourceRegistry().list(), ...resources]);
}

async function runWithScaleServer<T>(
  resource: ResourceDefinition,
  object: KubernetesObject,
  action: (port: number, store: MemoryObjectStore) => Promise<T>,
): Promise<T> {
  const registry = registryWith(resource);
  const store = new MemoryObjectStore();
  await store.create(resource, object);
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "scale-token" });
  await server.listen();
  const port = server.address?.port;
  assert.ok(port);
  try {
    return await action(port, store);
  } finally {
    await server.close();
    await store.close();
  }
}

function scalePath(resource: ResourceDefinition, name = "sample"): string {
  return `/apis/${resource.group}/${resource.version}/namespaces/default/${resource.plural}/${name}/scale`;
}

async function sendScaleRequest(
  port: number,
  path: string,
  method = "GET",
  body?: unknown,
): Promise<Response> {
  return fetch(`http://127.0.0.1:${port}${path}`, {
    method,
    headers: {
      authorization: "Bearer scale-token",
      ...(body === undefined ? {} : { "content-type": "application/json" }),
    },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
}

test("scale reads default replicas and handles GET, HEAD, watch, and unsupported methods", async () => {
  const resource = scaleResource();
  const object: KubernetesObject = {
    apiVersion: resource.apiVersion,
    kind: resource.kind,
    metadata: { name: "sample", namespace: "default" },
    spec: {
      selector: {
        matchLabels: { app: "sample", ignored: 42 },
        matchExpressions: [
          null,
          { key: "tier", operator: "In", values: ["gold", 42] },
          { key: "role", operator: "NotIn", values: ["worker"] },
          { key: "node", operator: "Exists" },
          { key: "deprecated", operator: "DoesNotExist" },
          { key: 42, operator: "In", values: ["ignored"] },
          { key: "unknown", operator: "Other" },
        ],
      },
    },
  };

  await runWithScaleServer(resource, object, async (port) => {
    const path = scalePath(resource);
    const get = await sendScaleRequest(port, path);
    assert.equal(get.status, 200);
    assert.deepEqual(await get.json(), {
      apiVersion: "autoscaling/v1",
      kind: "Scale",
      metadata: { name: "sample", namespace: "default", resourceVersion: "1" },
      spec: { replicas: 1 },
      status: { replicas: 0, selector: "!deprecated,app=sample,node,role notin (worker),tier in (gold)" },
    });

    const head = await sendScaleRequest(port, path, "HEAD");
    assert.equal(head.status, 200);
    await head.arrayBuffer();

    const watch = await sendScaleRequest(port, `${path}?watch=true`);
    assert.equal(watch.status, 400);
    const remove = await sendScaleRequest(port, path, "DELETE");
    assert.equal(remove.status, 405);
  });
});

test("custom scale paths read and update replicas and validate selector fields", async () => {
  const resource = scaleResource({
    customScale: {
      specReplicasPath: ".spec.scaling.replicas",
      statusReplicasPath: ".status.scaling.replicas",
      labelSelectorPath: ".status.selector",
    },
  });
  const object: KubernetesObject = {
    apiVersion: resource.apiVersion,
    kind: resource.kind,
    metadata: { name: "sample", namespace: "default" },
    spec: { scaling: { replicas: 3 } },
    status: { scaling: { replicas: 2 }, selector: "app=sample" },
  };

  await runWithScaleServer(resource, object, async (port, store) => {
    const path = scalePath(resource);
    const get = await sendScaleRequest(port, path);
    assert.equal(get.status, 200);
    assert.equal((await get.json() as KubernetesObject).status?.selector, "app=sample");

    const updated = await sendScaleRequest(port, path, "PUT", {
      apiVersion: "autoscaling/v1",
      kind: "Scale",
      metadata: { name: "sample", namespace: "default" },
      spec: { replicas: 5 },
    });
    assert.equal(updated.status, 200, await updated.text());
    assert.equal((await store.get(resource, "default", "sample"))?.spec?.scaling &&
      ((await store.get(resource, "default", "sample"))?.spec?.scaling as { replicas?: number }).replicas, 5);

    const mismatchedVersion = await sendScaleRequest(port, path, "PUT", {
      apiVersion: "example.test/v1",
      kind: "Scale",
      metadata: { name: "sample", namespace: "default" },
      spec: { replicas: 1 },
    });
    assert.equal(mismatchedVersion.status, 400);
  });
});

test("scale API version follows legacy resource versions and rejects invalid custom selectors", async () => {
  for (const resource of [
    scaleResource({ apiVersion: "extensions/v1beta1", group: "extensions", version: "v1beta1", plural: "legacywidgets", kind: "LegacyWidget" }),
    scaleResource({ apiVersion: "apps/v1beta2", group: "apps", version: "v1beta2", plural: "olderwidgets", kind: "OlderWidget" }),
  ]) {
    await runWithScaleServer(resource, {
      apiVersion: resource.apiVersion,
      kind: resource.kind,
      metadata: { name: "sample", namespace: "default" },
      spec: { replicas: 2 },
    }, async (port) => {
      const response = await sendScaleRequest(port, scalePath(resource));
      assert.equal(response.status, 200);
      assert.equal((await response.json() as KubernetesObject).apiVersion, resource.apiVersion);
    });
  }

  const resource = scaleResource({ customScale: {
    specReplicasPath: ".spec.replicas",
    statusReplicasPath: ".status.replicas",
    labelSelectorPath: ".status.selector",
  } });
  await runWithScaleServer(resource, {
    apiVersion: resource.apiVersion,
    kind: resource.kind,
    metadata: { name: "sample", namespace: "default" },
    spec: { replicas: 2 },
    status: { replicas: 1, selector: 42 },
  }, async (port) => {
    const response = await sendScaleRequest(port, scalePath(resource));
    assert.equal(response.status, 400);
  });
});

test("custom scales omit missing selectors and reject absent or invalid replica values", async () => {
  const noSelectorPath = scaleResource({ customScale: {
    specReplicasPath: ".spec.replicas",
    statusReplicasPath: ".status.replicas",
  } });
  await runWithScaleServer(noSelectorPath, {
    apiVersion: noSelectorPath.apiVersion,
    kind: noSelectorPath.kind,
    metadata: { name: "sample", namespace: "default" },
    spec: { replicas: 3 },
    status: { replicas: 2 },
  }, async (port) => {
    const response = await sendScaleRequest(port, scalePath(noSelectorPath));
    assert.equal(response.status, 200);
    assert.deepEqual((await response.json() as KubernetesObject).status, { replicas: 2 });
  });

  for (const scenario of [
    { name: "missing spec replicas", spec: {}, status: { replicas: 2 } },
    { name: "invalid status replicas", spec: { replicas: 2 }, status: { replicas: -1 } },
  ]) {
    const resource = scaleResource({ customScale: {
      specReplicasPath: ".spec.replicas",
      statusReplicasPath: ".status.replicas",
    } });
    await runWithScaleServer(resource, {
      apiVersion: resource.apiVersion,
      kind: resource.kind,
      metadata: { name: "sample", namespace: "default" },
      spec: scenario.spec,
      status: scenario.status,
    }, async (port) => {
      const response = await sendScaleRequest(port, scalePath(resource));
      assert.equal(response.status, 400, scenario.name);
    });
  }
});

test("scale reads default missing specs and empty custom selector paths", async () => {
  const standard = scaleResource();
  await runWithScaleServer(standard, {
    apiVersion: standard.apiVersion,
    kind: standard.kind,
    metadata: { name: "sample", namespace: "default" },
  }, async (port) => {
    const response = await sendScaleRequest(port, scalePath(standard));
    assert.equal(response.status, 200);
    assert.deepEqual(await response.json(), {
      apiVersion: "autoscaling/v1",
      kind: "Scale",
      metadata: { name: "sample", namespace: "default", resourceVersion: "1" },
      spec: { replicas: 1 },
      status: { replicas: 0, selector: "" },
    });
  });

  const custom = scaleResource({ customScale: {
    specReplicasPath: ".spec.replicas",
    statusReplicasPath: ".status.replicas",
    labelSelectorPath: ".status.selector",
  } });
  await runWithScaleServer(custom, {
    apiVersion: custom.apiVersion,
    kind: custom.kind,
    metadata: { name: "sample", namespace: "default" },
    spec: { replicas: 2 },
    status: { replicas: 1 },
  }, async (port) => {
    const response = await sendScaleRequest(port, scalePath(custom));
    assert.equal(response.status, 200);
    assert.deepEqual((await response.json() as KubernetesObject).status, { replicas: 1, selector: "" });
  });
});

test("scale handler rejects missing route identity, target, media type, and replica input", async () => {
  const resource = scaleResource();
  const registry = registryWith(resource);
  const store = new MemoryObjectStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store }) as unknown as {
    handleScaleSubresource(...args: unknown[]): Promise<void>;
  };
  const path = scalePath(resource);
  const user = { username: "scale-test", groups: [] };
  const call = (request: unknown, route: { name?: string; namespace: string; subresource: string }) =>
    server.handleScaleSubresource(
      request,
      Object.assign(Readable.from([]), { destroyed: false }),
      new URL("http://localhost" + path),
      route,
      resource,
      user,
      false,
      "Ignore",
    );
  const route = { name: "sample", namespace: "default", subresource: "scale" };
  const input = (method: string | undefined, value?: unknown, headers: Record<string, string> = { "content-type": "application/json" }) =>
    Object.assign(Readable.from(value === undefined ? [] : [JSON.stringify(value)]), { method, headers, url: path });

  try {
    await assert.rejects(call(input("GET"), { namespace: "default", subresource: "scale" }), /requires an object name/);
    await assert.rejects(call(input(undefined), { ...route, name: "missing" }), /not found/);
    await assert.rejects(call(input("PUT", { kind: "Scale", spec: { replicas: 2 } }), { ...route, name: "missing" }), /not found/);

    await store.create(resource, {
      apiVersion: resource.apiVersion,
      kind: resource.kind,
      metadata: { name: "sample", namespace: "default" },
      spec: { replicas: 2 },
    });
    await assert.rejects(call(input("PATCH", {} , {}), route), /unsupported scale patch type/);
    await assert.rejects(call(input("PUT", null), route), /must be a JSON object/);
    await assert.rejects(call(input("PUT", {
      apiVersion: "autoscaling/v1", kind: "Scale", metadata: { name: "sample", namespace: "default" },
    }), route), /spec.replicas/);
  } finally {
    await store.close();
  }
});
