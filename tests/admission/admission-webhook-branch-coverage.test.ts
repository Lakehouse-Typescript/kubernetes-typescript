import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";

interface AdmissionAccess {
  webhookClient: {
    target(config: unknown): Promise<unknown>;
    postReview(target: unknown, review: Record<string, unknown>, timeoutSeconds?: number): Promise<unknown>;
  };
  callAdmissionWebhook(...args: unknown[]): Promise<unknown>;
  admissionObjectVersion(...args: unknown[]): Promise<unknown>;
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

test("admission converts eviction objects to policy/v1", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry });
  const access = server as unknown as AdmissionAccess;
  const eviction: KubernetesObject = {
    apiVersion: "policy/v1", kind: "Eviction", metadata: { name: "app", namespace: "default" },
  };

  const converted = await access.admissionObjectVersion(eviction, configMaps, configMaps, "default", {
    group: "", version: "v1", resource: configMaps, namespace: "default", name: "app", subresource: "eviction",
  }) as KubernetesObject;

  assert.deepEqual(converted, { ...eviction, apiVersion: "policy/v1" });
  assert.notEqual(converted, eviction);
  await server.close();
});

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

test("API warning headers cap a large set of webhook warnings", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, bearerToken: "admin-token" });
  const access = server as unknown as AdmissionAccess;
  const configurations = registry.getByPlural("mutatingwebhookconfigurations", "admissionregistration.k8s.io", "v1");
  assert.ok(configurations);
  const warnings = Array.from({ length: 80 }, (_, index) => `warning-${index}-` + "x".repeat(110));
  access.webhookClient.target = async () => ({ url: "https://example.test/review" });
  access.webhookClient.postReview = async (_target, review) => reviewFor(review, { warnings });
  await server.controllerStore.create(configurations, {
    apiVersion: configurations.apiVersion, kind: configurations.kind, metadata: { name: "large-warnings" },
    webhooks: [{ name: "warnings.example.test", clientConfig: { url: "https://example.test/review" },
      admissionReviewVersions: ["v1"], sideEffects: "None", failurePolicy: "Fail",
      rules: [{ apiGroups: [""], apiVersions: ["v1"], operations: ["CREATE"], resources: ["configmaps"] }] }],
  });
  await server.listen();
  const address = server.address;
  assert.ok(address);
  try {
    const response = await fetch(`http://127.0.0.1:${address.port}/api/v1/namespaces/default/configmaps`, {
      method: "POST", headers: { authorization: "Bearer admin-token", "content-type": "application/json" },
      body: JSON.stringify({ apiVersion: "v1", kind: "ConfigMap", metadata: { name: "warning-cap" } }),
    });

    assert.equal(response.status, 201, await response.clone().text());
    const warningHeader = response.headers.get("warning") ?? "";
    assert.match(warningHeader, /additional warnings omitted/);
    assert.ok(Buffer.byteLength(warningHeader) <= 6_100);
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

test("admission webhook policy skips malformed and unmatched entries and applies failure policies", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry });
  const access = server as unknown as AdmissionAccess;
  const configurations = registry.getByPlural("mutatingwebhookconfigurations", "admissionregistration.k8s.io", "v1");
  assert.ok(configurations);
  const create = (name: string, webhooks: unknown) => server.controllerStore.create(configurations, {
    apiVersion: configurations.apiVersion, kind: configurations.kind, metadata: { name }, webhooks,
  });
  const remove = (name: string) => server.controllerStore.delete(configurations, undefined, name);
  const run = () => access.runAdmissionWebhooks("mutatingwebhookconfigurations", configMaps, route,
    "CREATE", object, undefined, user, false, undefined, []);
  const validWebhook = (overrides: Record<string, unknown> = {}) => ({
    clientConfig: { url: "https://example.test/review" }, admissionReviewVersions: ["v1"],
    rules: [{ apiGroups: [""], apiVersions: ["v1"], operations: ["CREATE"], resources: ["configmaps"] }],
    ...overrides,
  });
  let calls = 0;
  access.callAdmissionWebhook = async (...args: unknown[]) => { calls++; return args[5]; };
  try {
    await create("malformed-webhooks", "invalid");
    assert.equal(await run(), object);
    await remove("malformed-webhooks");

    await create("missing-rules", [{}]);
    assert.equal(await run(), object);
    await remove("missing-rules");

    access.admissionConditionsMatch = async () => false;
    await create("condition-skipped", [validWebhook()]);
    assert.equal(await run(), object);
    assert.equal(calls, 0);
    await remove("condition-skipped");

    access.admissionConditionsMatch = async () => { throw "condition transport failed"; };
    await create("condition-failed", [validWebhook()]);
    await assert.rejects(run(), (error: unknown) => error instanceof ApiError && error.reason === "InternalError" &&
      error.message.includes("unnamed admission webhook failed: condition transport failed"));
    await remove("condition-failed");

    access.admissionConditionsMatch = async () => true;
    access.callAdmissionWebhook = async () => { throw new Error("webhook transport failed"); };
    await create("ignored-call-failure", [validWebhook({ failurePolicy: "Ignore" })]);
    assert.equal(await run(), object);
    await remove("ignored-call-failure");

    await create("failed-call", [validWebhook()]);
    await assert.rejects(run(), (error: unknown) => error instanceof ApiError && error.reason === "InternalError" &&
      error.message.includes("unnamed admission webhook failed: webhook transport failed"));
    await remove("failed-call");
  } finally {
    await server.close();
  }
});

test("admission webhook rules cover malformed fields, wildcards, subresources, and scope", async () => {
  const configurations = registry.getByPlural("mutatingwebhookconfigurations", "admissionregistration.k8s.io", "v1");
  const pods = registry.getByPlural("pods", "", "v1")!;
  assert.ok(configurations);
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry });
  const access = server as unknown as AdmissionAccess;
  let invoked = 0;
  access.callAdmissionWebhook = async (...args: unknown[]) => {
    invoked++;
    return args[5];
  };
  const scenarios: Array<{
    rule: unknown;
    resource?: ResourceDefinition;
    subresource?: string;
    operation?: "CREATE" | "CONNECT";
    matchPolicy?: string;
    matches: boolean;
  }> = [
    { rule: null, matches: false },
    { rule: { resources: ["configmaps"] }, matches: false },
    { rule: { operations: ["CREATE"], resources: "configmaps" }, matches: false },
    { rule: { operations: ["CREATE"], resources: ["widgets"], apiGroups: [""], apiVersions: ["v1"] }, matches: false },
    { rule: { operations: ["CREATE"], resources: ["configmaps"], apiGroups: [""], apiVersions: ["v1"] }, matches: true },
    { rule: { operations: ["CREATE"], resources: ["*"], apiGroups: ["*"], apiVersions: ["*"] }, matches: true },
    { rule: { operations: ["CREATE"], resources: ["configmaps"], apiGroups: "", apiVersions: ["v1"] }, matches: false },
    { rule: { operations: ["CREATE"], resources: ["configmaps"], apiGroups: [""], apiVersions: "v1" }, matches: false },
    { rule: { operations: ["CREATE"], resources: ["configmaps"], apiGroups: ["*"], apiVersions: ["v2"] }, matches: false },
    { rule: { operations: ["CREATE"], resources: ["configmaps"], apiGroups: [""], apiVersions: ["v1"], scope: "Cluster" }, matches: false },
    { rule: { operations: ["CONNECT"], resources: ["pods/*"], apiGroups: [""], apiVersions: ["v1"] },
      resource: pods, subresource: "exec", operation: "CONNECT", matches: true },
    { rule: { operations: ["CONNECT"], resources: ["pods/*"], apiGroups: [""], apiVersions: ["v1"] },
      resource: pods, operation: "CONNECT", matches: false },
    { rule: { operations: ["CONNECT"], resources: ["*/*"], apiGroups: [""], apiVersions: ["v1"] },
      resource: pods, subresource: "exec", operation: "CONNECT", matches: true },
  ];

  try {
    for (const [index, scenario] of scenarios.entries()) {
      const name = `rule-case-${index}`;
      await server.controllerStore.create(configurations, {
        apiVersion: configurations.apiVersion, kind: configurations.kind, metadata: { name },
        webhooks: [{ name: `${name}.example.test`, clientConfig: { url: "https://example.test/review" },
          admissionReviewVersions: ["v1"], sideEffects: "None", failurePolicy: "Fail",
          ...(scenario.matchPolicy === undefined ? {} : { matchPolicy: scenario.matchPolicy }), rules: [scenario.rule] }],
      });
      const resource = scenario.resource ?? configMaps;
      const operation = scenario.operation ?? "CREATE";
      const previousCalls = invoked;
      const result = await access.runAdmissionWebhooks("mutatingwebhookconfigurations", resource,
        { group: resource.group, version: resource.version, resource, namespace: "default", name: "app",
          ...(scenario.subresource === undefined ? {} : { subresource: scenario.subresource }) },
        operation, object, undefined, user, false, undefined, []);
      assert.equal(result, object);
      assert.equal(invoked - previousCalls, scenario.matches ? 1 : 0, `rule case ${index}`);
      await server.controllerStore.delete(configurations, undefined, name);
    }
  } finally {
    await server.close();
  }
});

test("admission webhook label selectors cover expression operators and malformed shapes", async () => {
  const configurations = registry.getByPlural("mutatingwebhookconfigurations", "admissionregistration.k8s.io", "v1");
  assert.ok(configurations);
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry });
  const access = server as unknown as AdmissionAccess;
  let invoked = 0;
  access.callAdmissionWebhook = async (...args: unknown[]) => {
    invoked++;
    return args[5];
  };
  const scenarios: Array<{
    selector: unknown;
    labels?: unknown;
    matches: boolean;
  }> = [
    { selector: { matchExpressions: [
      { key: "app", operator: "In", values: ["web"] },
      { key: "role", operator: "NotIn", values: ["admin"] },
      { key: "app", operator: "Exists" },
      { key: "missing", operator: "DoesNotExist" },
    ] }, labels: { app: "web", role: "worker" }, matches: true },
    { selector: { matchExpressions: [{ key: "app", operator: "In", values: ["other"] }] },
      labels: { app: "web" }, matches: false },
    { selector: { matchExpressions: [{ key: "role", operator: "NotIn", values: ["worker"] }] },
      labels: { role: "worker" }, matches: false },
    { selector: { matchExpressions: [{ key: "missing", operator: "Exists" }] }, labels: {}, matches: false },
    { selector: { matchExpressions: [{ key: "app", operator: "DoesNotExist" }] }, labels: { app: "web" }, matches: false },
    { selector: { matchExpressions: [{ key: "app", operator: "Unknown" }] }, labels: { app: "web" }, matches: false },
    { selector: { matchExpressions: [null] }, labels: { app: "web" }, matches: false },
    { selector: { matchLabels: "malformed", matchExpressions: "malformed" }, labels: { app: "web" }, matches: true },
    { selector: "malformed", labels: { app: "web" }, matches: true },
    { selector: { matchExpressions: [{ key: "missing", operator: "DoesNotExist" }] }, labels: "malformed", matches: true },
  ];

  try {
    for (const [index, scenario] of scenarios.entries()) {
      const name = `selector-case-${index}`;
      await server.controllerStore.create(configurations, {
        apiVersion: configurations.apiVersion,
        kind: configurations.kind,
        metadata: { name },
        webhooks: [{
          name: `selector-${index}.example.test`,
          clientConfig: { url: "https://example.test/review" },
          admissionReviewVersions: ["v1"],
          sideEffects: "None",
          failurePolicy: "Fail",
          objectSelector: scenario.selector,
          rules: [{ apiGroups: [""], apiVersions: ["v1"], operations: ["CREATE"], resources: ["configmaps"] }],
        }],
      });
      const candidate = {
        ...object,
        metadata: { ...object.metadata, labels: scenario.labels as Record<string, string> | undefined },
      };
      const previousCalls = invoked;
      const result = await access.runAdmissionWebhooks("mutatingwebhookconfigurations", configMaps,
        { group: "", version: "v1", resource: configMaps, namespace: "default", name: "app" },
        "CREATE", candidate, undefined, user, false, undefined, []);
      assert.equal(result, candidate);
      assert.equal(invoked - previousCalls, scenario.matches ? 1 : 0, `selector case ${index}`);
      await server.controllerStore.delete(configurations, undefined, name);
    }
  } finally {
    await server.close();
  }
});

test("admission namespace selectors handle current, old, and missing namespace objects", async () => {
  const namespaces = registry.getByPlural("namespaces")!;
  const nodes = registry.getByPlural("nodes")!;
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry });
  const access = server as unknown as AdmissionAccess & {
    registry: ResourceRegistry;
    admissionNamespaceSelectorMatches(...args: unknown[]): Promise<boolean>;
  };
  const currentNamespace: KubernetesObject = {
    apiVersion: "v1", kind: "Namespace", metadata: { name: "default", labels: { team: "blue" } },
  };
  const namespaceRoute = { group: "", version: "v1", resource: namespaces, name: "default" };
  const podRoute = { group: "", version: "v1", resource: configMaps, namespace: "default", name: "app" };
  const matches = (...args: unknown[]) => access.admissionNamespaceSelectorMatches(...args);

  try {
    assert.equal(await matches(undefined, configMaps, podRoute, undefined, undefined), true);
    assert.equal(await matches(null, configMaps, podRoute, undefined, undefined), true);
    assert.equal(await matches({ matchLabels: { team: "blue" } }, namespaces, namespaceRoute, currentNamespace, undefined), true);
    assert.equal(await matches({ matchExpressions: [{ key: "team", operator: "Exists" }] },
      namespaces, namespaceRoute, undefined, currentNamespace), true);
    assert.equal(await matches({ matchLabels: { team: "blue" } }, namespaces, namespaceRoute, undefined, undefined), false);
    assert.equal(await matches({ matchExpressions: [{ key: "team", operator: "Exists" }] },
      namespaces, namespaceRoute, { ...currentNamespace, metadata: { name: "default", labels: "invalid" as unknown as Record<string, string> } }, undefined), false);
    assert.equal(await matches({ matchLabels: { team: "blue" } }, nodes,
      { group: "", version: "v1", resource: nodes, name: "node" }, undefined, undefined), true);
    assert.equal(await matches({ matchLabels: { team: "blue" } }, configMaps,
      { group: "", version: "v1", resource: configMaps, name: "app" }, undefined, undefined), false);
    assert.equal(await matches({ matchLabels: { team: "blue" } }, configMaps, podRoute, object, undefined), false);

    await server.controllerStore.create(namespaces, currentNamespace);
    assert.equal(await matches({ matchLabels: { team: "blue" } }, configMaps, podRoute, object, undefined), true);
    assert.equal(await matches({ matchLabels: { team: "red" } }, configMaps, podRoute, object, undefined), false);

    const originalRegistry = access.registry;
    access.registry = { getByPlural: () => undefined } as unknown as ResourceRegistry;
    try {
      assert.equal(await matches({ matchLabels: { team: "blue" } }, configMaps, podRoute, object, undefined), false);
    } finally {
      access.registry = originalRegistry;
    }
  } finally {
    await server.close();
  }
});

test("admission webhook Equivalent matching maps a custom resource to the configured version", async () => {
  const definition = {
    apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata: { name: "widgets.example.com" },
    spec: { group: "example.com", scope: "Namespaced", names: { plural: "widgets", kind: "Widget" }, versions: [
      { name: "v1", served: true, storage: false, schema: { openAPIV3Schema: { type: "object" } } },
      { name: "v2", served: true, storage: true, schema: { openAPIV3Schema: { type: "object" } } },
    ] },
  };
  const [v1, v2] = registry.registerCustomResourceDefinition(definition);
  assert.ok(v1 && v2);
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry });
  const access = server as unknown as AdmissionAccess;
  let calls = 0;
  access.webhookClient.target = async () => ({ url: "https://example.test/review" });
  access.webhookClient.postReview = async (_target, review) => {
    calls += 1;
    return reviewFor(review);
  };
  const configurations = registry.getByPlural("mutatingwebhookconfigurations", "admissionregistration.k8s.io", "v1");
  assert.ok(configurations);
  const webhook = {
    name: "equivalent.example.test", clientConfig: { url: "https://example.test/review" }, admissionReviewVersions: ["v1"],
    sideEffects: "None", failurePolicy: "Fail", matchPolicy: "Equivalent",
    rules: [{ apiGroups: ["example.com"], apiVersions: ["v1"], operations: ["CREATE"], resources: ["widgets"] }],
  };
  const object: KubernetesObject = { apiVersion: "example.com/v2", kind: "Widget",
    metadata: { name: "web", namespace: "default" } };
  try {
    await server.controllerStore.create(configurations, {
      apiVersion: configurations.apiVersion, kind: configurations.kind, metadata: { name: "equivalent" }, webhooks: [webhook],
    });
    const result = await access.runAdmissionWebhooks("mutatingwebhookconfigurations", v2,
      { group: "example.com", version: "v2", resource: v2, namespace: "default", name: "web" },
      "CREATE", object, undefined, user, false, undefined, []);
    assert.equal(result, object);
    assert.equal(calls, 1);
  } finally {
    registry.removeCustomResourceDefinition("widgets.example.com");
    await server.close();
  }
});
