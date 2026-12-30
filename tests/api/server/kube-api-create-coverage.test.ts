import assert from "node:assert/strict";
import { PassThrough } from "node:stream";
import type { IncomingMessage, ServerResponse } from "node:http";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

interface CreateResourceAccess {
  registry: ResourceRegistry;
  controllerStore: MemoryObjectStore;
  createResource(request: IncomingMessage, response: ServerResponse, route: object, resource: ResourceDefinition,
    user: { username: string; groups: string[] }, dryRun: boolean, fieldValidation: "Ignore" | "Warn" | "Strict",
    body: unknown): Promise<void>;
}

interface AdmissionCreateAccess extends CreateResourceAccess {
  runMutatingAdmissionPolicies(...args: unknown[]): Promise<KubernetesObject | undefined>;
  runAdmissionWebhooks(...args: unknown[]): Promise<KubernetesObject | undefined>;
  runValidatingAdmissionPolicies(...args: unknown[]): Promise<void>;
  prepareForCreate(...args: unknown[]): KubernetesObject;
  finalizeAdmissionObject(...args: unknown[]): KubernetesObject;
}

test("resource creation checks namespace availability and create support before admission", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const api = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store }) as unknown as CreateResourceAccess;
  const configMaps = registry.getByPlural("configmaps", "", "v1")!;
  const nodes = registry.getByPlural("nodes", "", "v1")!;
  const request = () => Object.assign(new PassThrough(), { headers: {} }) as unknown as IncomingMessage;
  const response = new PassThrough() as unknown as ServerResponse;
  const user = { username: "test-user", groups: ["system:authenticated"] };
  const create = (route: object, resource: ResourceDefinition) =>
    api.createResource(request(), response, route, resource, user, false, "Strict", {});

  try {
    await assert.rejects(create({}, configMaps), (error: unknown) => error instanceof ApiError && error.reason === "BadRequest");

    const getByPlural = registry.getByPlural.bind(registry);
    registry.getByPlural = ((plural: string, group?: string, version?: string) =>
      plural === "namespaces" ? undefined : getByPlural(plural, group, version)) as typeof registry.getByPlural;
    await assert.rejects(create({ namespace: "default" }, configMaps), /Namespace .* not found/);
    registry.getByPlural = getByPlural;

    await assert.rejects(create({ namespace: "default" }, configMaps), /Namespace .* not found/);

    const namespaces = registry.getByPlural("namespaces", "", "v1")!;
    const terminatingNamespace: KubernetesObject = { apiVersion: "v1", kind: "Namespace",
      metadata: { name: "closing" }, status: { phase: "Terminating" } };
    await api.controllerStore.create(namespaces, terminatingNamespace);
    await assert.rejects(create({ namespace: "closing" }, configMaps), /namespace closing because it is being terminated/);

    const noCreateVerb = { ...nodes, verbs: nodes.verbs.filter((verb) => verb !== "create") };
    await assert.rejects(create({}, noCreateVerb), (error: unknown) => error instanceof ApiError &&
      error.reason === "MethodNotAllowed");
  } finally { await store.close(); }
});

test("resource creation rejects removed objects and reinvokes policies after webhook mutation", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const api = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store }) as unknown as AdmissionCreateAccess;
  const node = registry.getByPlural("nodes", "", "v1")!;
  const request = () => Object.assign(new PassThrough(), { headers: {} }) as unknown as IncomingMessage;
  const response = new PassThrough() as unknown as ServerResponse;
  const user = { username: "test-user", groups: ["system:authenticated"] };
  const body: KubernetesObject = { apiVersion: "v1", kind: "Node", metadata: { name: "worker" } };
  const create = () => api.createResource(request(), response, { name: "worker" }, node, user, false, "Strict", body);

  try {
    api.runAdmissionWebhooks = async () => undefined;
    await assert.rejects(create(), (error: unknown) => error instanceof ApiError && error.reason === "InternalError" &&
      error.message.includes("admission removed the object"));

    let webhookCalls = 0;
    let policyCalls = 0;
    api.runMutatingAdmissionPolicies = async (...args) => {
      policyCalls++;
      const reinvocable = args[9] as Set<string>;
      reinvocable.add("example-policy");
      return args[4] as KubernetesObject;
    };
    api.runAdmissionWebhooks = async (...args) => {
      webhookCalls++;
      const current = args[4] as KubernetesObject;
      if (webhookCalls > 1) return current;
      return { ...current, metadata: { ...current.metadata,
        annotations: { "example.test/webhook-mutated": "true" } } };
    };
    const finalizeError = new Error("stop after admission reinvocation");
    api.finalizeAdmissionObject = () => { throw finalizeError; };
    await assert.rejects(create(), finalizeError);
    assert.equal(webhookCalls, 1);
    assert.equal(policyCalls, 2);
  } finally { await store.close(); }
});

test("CustomResourceDefinition creation initializes stored versions from storage declarations", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const api = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store }) as unknown as AdmissionCreateAccess;
  const resource = registry.getByPlural("customresourcedefinitions", "apiextensions.k8s.io", "v1")!;
  const request = () => Object.assign(new PassThrough(), { headers: {} }) as unknown as IncomingMessage;
  const response = new PassThrough() as unknown as ServerResponse;
  const user = { username: "test-user", groups: ["system:authenticated"] };
  const validationStop = new Error("captured stored versions");
  const storedVersions: unknown[] = [];
  api.prepareForCreate = (body) => structuredClone(body as KubernetesObject);
  api.runMutatingAdmissionPolicies = async (...args) => args[4] as KubernetesObject;
  api.runAdmissionWebhooks = async (...args) => args[4] as KubernetesObject;
  api.runValidatingAdmissionPolicies = async () => {};
  api.finalizeAdmissionObject = (object) => object as KubernetesObject;
  registry.validateCustomResourceDefinition = (definition) => {
    storedVersions.push(definition.status?.storedVersions);
    throw validationStop;
  };
  const create = (versions?: unknown) => {
    const body: KubernetesObject = { apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition",
      metadata: { name: "widgets.example.com" }, spec: { ...(versions === undefined ? {} : { versions }) } };
    return api.createResource(request(), response, {}, resource, user, false, "Strict", body);
  };

  try {
    await assert.rejects(create(), validationStop);
    await assert.rejects(create([{ name: "v1", storage: false }]), validationStop);
    await assert.rejects(create([{ name: "v1", storage: true }]), validationStop);
    assert.deepEqual(storedVersions, [[], [], ["v1"]]);
  } finally { await store.close(); }
});

test("resource creation rejects an invalid FlowSchema before persistence", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const api = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store }) as unknown as AdmissionCreateAccess;
  const resource = registry.getByPlural("flowschemas", "flowcontrol.apiserver.k8s.io", "v1")!;
  const request = Object.assign(new PassThrough(), { headers: {} }) as unknown as IncomingMessage;
  const response = new PassThrough() as unknown as ServerResponse;
  const body: KubernetesObject = { apiVersion: "flowcontrol.apiserver.k8s.io/v1", kind: "FlowSchema",
    metadata: { name: "broken" }, spec: null as unknown as Record<string, unknown> };
  api.prepareForCreate = (value) => structuredClone(value as KubernetesObject);
  api.runMutatingAdmissionPolicies = async (...args) => args[4] as KubernetesObject;
  api.runAdmissionWebhooks = async (...args) => args[4] as KubernetesObject;
  api.runValidatingAdmissionPolicies = async () => {};
  api.finalizeAdmissionObject = (value) => value as KubernetesObject;
  try {
    await assert.rejects(api.createResource(request, response, {}, resource,
      { username: "test-user", groups: ["system:authenticated"] }, false, "Strict", body),
    (error: unknown) => error instanceof ApiError && error.reason === "Invalid" && (error.details.causes?.length ?? 0) > 0);
  } finally { await store.close(); }
});
