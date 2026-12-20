import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { KubeApiServer } from "../src/server/kube-api-server.js";

interface AdmissionAccess {
  webhookClient: {
    target(config: unknown): Promise<unknown>;
    postReview(target: unknown, review: Record<string, unknown>, timeoutSeconds?: number): Promise<unknown>;
  };
  callAdmissionWebhook(...args: unknown[]): Promise<unknown>;
  admissionConditionsMatch(...args: unknown[]): Promise<boolean>;
  runAdmissionWebhooks(...args: unknown[]): Promise<unknown>;
}

const registry = new ResourceRegistry();
const configMaps = registry.getByPlural("configmaps", "", "v1")!;
const route = { namespace: "default", name: "app" };
const object: KubernetesObject = {
  apiVersion: "v1", kind: "ConfigMap", metadata: { name: "app", namespace: "default" },
};
const user = { username: "test", groups: ["system:authenticated"] };

function reviewFor(review: Record<string, unknown>, response: Record<string, unknown> = {}): Record<string, unknown> {
  const request = review.request as Record<string, unknown>;
  return {
    apiVersion: review.apiVersion, kind: "AdmissionReview",
    response: { uid: request.uid, allowed: true, ...response },
  };
}

test("admission webhook call validates provider responses", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry });
  const access = server as unknown as AdmissionAccess;
  access.webhookClient.target = async () => ({ url: "https://example.test/review" });
  let providerResponse: (review: Record<string, unknown>) => unknown = (review) => reviewFor(review);
  let lastReview: Record<string, unknown> | undefined;
  access.webhookClient.postReview = async (_target, review) => {
    lastReview = review;
    return providerResponse(review);
  };

  const webhook = {
    name: "review.example.test", clientConfig: { url: "https://example.test/review" },
    admissionReviewVersions: ["v1"], timeoutSeconds: 10,
  };
  const call = (overrides: Record<string, unknown> = {}, mutating = false) => access.callAdmissionWebhook(
    { ...webhook, ...overrides }, configMaps, configMaps, route, "CREATE", object, undefined,
    user, false, undefined, "request-uid", mutating, [],
  );

  try {
    const invalidResponses: Array<{ response: (review: Record<string, unknown>) => unknown; message: string }> = [
      { response: () => null, message: "webhook returned an invalid AdmissionReview" },
      { response: (review) => ({ ...reviewFor(review), apiVersion: "admission.k8s.io/v1beta1" }), message: "webhook returned an invalid AdmissionReview" },
      { response: (review) => reviewFor(review, { uid: "different-request" }), message: "webhook returned a mismatched request UID" },
      { response: (review) => ({ ...reviewFor(review), response: { uid: "request-uid" } }), message: "webhook response is missing allowed" },
      { response: (review) => reviewFor(review, { warnings: "warning" }), message: "webhook returned invalid warnings" },
      { response: (review) => reviewFor(review, { warnings: ["ok", 1] }), message: "webhook returned invalid warnings" },
      { response: (review) => reviewFor(review, { patchType: "JSONPatch", patch: "W10=" }), message: "validating webhook returned a mutation patch" },
    ];
    for (const scenario of invalidResponses) {
      providerResponse = scenario.response;
      await assert.rejects(call(), (error: unknown) => error instanceof Error && error.message.includes(scenario.message));
    }

    providerResponse = (review) => reviewFor(review);
    await assert.rejects(call({ admissionReviewVersions: ["v2"] }), /no supported AdmissionReview version/);
    await assert.rejects(call({ admissionReviewVersions: undefined }), /no supported AdmissionReview version/);
    await assert.rejects(call({ clientConfig: undefined }), /clientConfig is missing/);
    await assert.rejects(call({ timeoutSeconds: 0 }), /timeoutSeconds must be between 1 and 30/);
    await assert.doesNotReject(call({}, true));

    const pods = registry.getByPlural("pods", "", "v1")!;
    const podExecOptions: KubernetesObject = {
      apiVersion: "v1", kind: "PodExecOptions", metadata: {}, command: ["echo", "hello"],
    };
    await access.callAdmissionWebhook(
      { ...webhook, admissionReviewVersions: ["v2", 7, "v1beta1"] }, pods, pods,
      { namespace: "default", name: "app", subresource: "exec" }, "CONNECT", podExecOptions, undefined,
      { ...user, uid: "user-id" }, false, { stdin: true }, "request-uid", true, [],
    );
    const connectRequest = lastReview?.request as Record<string, unknown>;
    assert.equal(lastReview?.apiVersion, "admission.k8s.io/v1beta1");
    assert.equal((connectRequest.userInfo as Record<string, unknown>).uid, "user-id");
    assert.deepEqual(connectRequest.options, { stdin: true });

    providerResponse = (review) => reviewFor(review, {
      patchType: "JSONPatch",
      patch: Buffer.from(JSON.stringify([{ op: "add", path: "/data", value: { source: "webhook" } }])).toString("base64"),
    });
    const mutated = await call({}, true) as KubernetesObject;
    assert.deepEqual(mutated.data, { source: "webhook" });

    providerResponse = (review) => reviewFor(review, { patchType: "JSONPatch", patch: Buffer.from("invalid").toString("base64") });
    await assert.rejects(call({}, true), /invalid JSONPatch/);
    providerResponse = (review) => reviewFor(review, {
      patchType: "JSONPatch", patch: Buffer.from(JSON.stringify([{ op: "remove", path: "/metadata" }])).toString("base64"),
    });
    await assert.rejects(call({}, true), /object with metadata/);
    providerResponse = (review) => reviewFor(review, {
      patchType: "JSONPatch", patch: Buffer.from(JSON.stringify([{ op: "replace", path: "/metadata/name", value: "other" }])).toString("base64"),
    });
    await assert.rejects(call({}, true), /changed object identity/);

    providerResponse = (review) => reviewFor(review, {
      patchType: "JSONPatch", patch: Buffer.from(JSON.stringify([{ op: "add", path: "/metadata", value: {} }])).toString("base64"),
    });
    await assert.rejects(access.callAdmissionWebhook(
      webhook, pods, pods, { namespace: "default", name: "app", subresource: "exec" }, "CONNECT",
      podExecOptions, undefined, user, false, undefined, "request-uid", true, [],
    ), /changed connection options identity/);

    providerResponse = (review) => reviewFor(review);
    await access.callAdmissionWebhook(
      webhook, configMaps, configMaps, {}, "DELETE", undefined, object,
      { ...user, uid: "user-id" }, false, { gracePeriodSeconds: 0 }, "request-uid", false, [],
    );
    const deleteRequest = lastReview?.request as Record<string, unknown>;
    assert.equal(deleteRequest.object, null);
    assert.deepEqual((deleteRequest.oldObject as KubernetesObject).metadata, object.metadata);
    assert.equal(deleteRequest.name, undefined);
    assert.deepEqual(deleteRequest.options, { gracePeriodSeconds: 0 });
  } finally {
    await server.close();
  }
});

test("admission webhook match conditions distinguish false and invalid results", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry });
  const access = server as unknown as AdmissionAccess;
  const matches = (matchConditions: unknown[]) => access.admissionConditionsMatch(
    { matchConditions }, configMaps, configMaps, route, "CREATE", object, undefined,
    user, false, undefined, "request-uid",
  );

  try {
    assert.equal(await matches([]), true);
    assert.equal(await matches([{ name: "allow", expression: "true" }]), true);
    assert.equal(await matches([{ name: "skip", expression: "false" }]), false);
    await assert.rejects(matches([{}]), /condition is missing an expression/);
    await assert.rejects(matches([{ expression: "1" }]), /must evaluate to a boolean/);
    await assert.rejects(matches([{ name: "broken", expression: "unknownFunction(" }]), /match condition evaluation failed/);
    await assert.rejects(matches(Array.from({ length: 65 }, () => ({ expression: "true" }))), /more than 64 match conditions/);
  } finally {
    await server.close();
  }
});

test("admission webhook policy handles condition failures, dry runs, and CONNECT selectors", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry });
  const access = server as unknown as AdmissionAccess;
  const configurations = registry.getByPlural("mutatingwebhookconfigurations", "admissionregistration.k8s.io", "v1");
  const pods = registry.getByPlural("pods", "", "v1")!;
  assert.ok(configurations);
  const routeFor = (resource: ResourceDefinition, subresource?: string) => ({ group: resource.group, version: resource.version,
    resource, namespace: "default", name: "app", ...(subresource === undefined ? {} : { subresource }) });
  const createConfiguration = (name: string, webhook: Record<string, unknown>) => server.controllerStore.create(configurations, {
    apiVersion: configurations.apiVersion, kind: configurations.kind, metadata: { name }, webhooks: [webhook],
  });
  const removeConfiguration = (name: string) => server.controllerStore.delete(configurations, undefined, name);
  const run = (resource: ResourceDefinition, operation: string, object: KubernetesObject | undefined, dryRun = false,
    subresource?: string) => access.runAdmissionWebhooks("mutatingwebhookconfigurations", resource,
    routeFor(resource, subresource), operation, object, undefined, user, dryRun, undefined, []);
  const webhook = (name: string, overrides: Record<string, unknown> = {}) => ({
    name: name + ".example.test", clientConfig: { url: "https://example.test/review" }, admissionReviewVersions: ["v1"],
    sideEffects: "None", failurePolicy: "Fail", rules: [{ apiGroups: [""], apiVersions: ["v1"],
      operations: ["CREATE"], resources: ["configmaps"] }], ...overrides,
  });
  try {
    await createConfiguration("ignore-failure", webhook("ignore", { failurePolicy: "Ignore" }));
    access.admissionConditionsMatch = async () => { throw "condition evaluation failed"; };
    assert.equal(await run(configMaps, "CREATE", object), object);
    await removeConfiguration("ignore-failure");

    await createConfiguration("fail-closed", webhook("fail"));
    await assert.rejects(run(configMaps, "CREATE", object), (error: unknown) => error instanceof ApiError &&
      error.reason === "InternalError" && /fail.example.test failed: condition evaluation failed/.test(error.message));
    await removeConfiguration("fail-closed");

    access.admissionConditionsMatch = async () => true;
    await createConfiguration("dry-run-side-effects", webhook("side-effects", { sideEffects: "Some" }));
    await assert.rejects(run(configMaps, "CREATE", object, true), (error: unknown) => error instanceof ApiError &&
      error.reason === "BadRequest" && /sideEffects/.test(error.message));
    await removeConfiguration("dry-run-side-effects");

    await createConfiguration("connect-selector", {
      name: "connect.example.test", clientConfig: { url: "https://example.test/review" }, admissionReviewVersions: ["v1"],
      sideEffects: "None", failurePolicy: "Fail", objectSelector: { matchLabels: { app: "selected" } },
      rules: [{ apiGroups: [""], apiVersions: ["v1"], operations: ["CONNECT"], resources: ["pods/exec"] }],
    });
    const connectOptions = { apiVersion: "v1", kind: "PodExecOptions", metadata: {}, command: ["true"] };
    assert.equal(await run(pods, "CONNECT", connectOptions, false, "exec"), connectOptions);
  } finally {
    await server.close();
  }
});
