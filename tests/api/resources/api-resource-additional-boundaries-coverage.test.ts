import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { normalizeObject, openApiSchemaAtPath, openApiSemanticEqual, ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";

const registry = new ResourceRegistry();
const podTemplate = {
  metadata: { labels: { app: "worker" } },
  spec: { containers: [{ name: "worker", image: "example/worker" }] },
};

function normalize(group: string, plural: string, kind: string, spec: Record<string, unknown>): KubernetesObject {
  const resource = registry.getByPlural(plural, group, "v1");
  assert.ok(resource);
  return normalizeObject({ apiVersion: `${group}/v1`, kind, metadata: { name: "coverage-case" }, spec }, resource, "team", {
    validateSchema: false,
  });
}

function causes(action: () => unknown): string[] {
  try {
    action();
  } catch (error) {
    assert.ok(error instanceof ApiError);
    return (error.details.causes ?? []).map((cause) => cause.field ?? "");
  }
  assert.fail("Expected resource validation to reject the object");
}

test("workload defaults fill null restart policies and reject zero rolling bounds", () => {
  const cases = [
    ["deployments", "Deployment"],
    ["daemonsets", "DaemonSet"],
    ["statefulsets", "StatefulSet"],
  ] as const;
  for (const [plural, kind] of cases) {
    const normalized = normalize("apps", plural, kind, {
      selector: { matchLabels: { app: "worker" } },
      template: { ...podTemplate, spec: { ...podTemplate.spec, restartPolicy: null } },
    });
    assert.equal((normalized.spec?.template as { spec: { restartPolicy: string } }).spec.restartPolicy, "Always");
  }

  assert.ok(causes(() => normalize("apps", "deployments", "Deployment", {
    selector: { matchLabels: { app: "worker" }, matchExpressions: [{ key: "tier", operator: "In", values: [1] }] },
    template: podTemplate,
    strategy: { type: "RollingUpdate", rollingUpdate: { maxSurge: 0, maxUnavailable: "0%" } },
  })).includes("spec.selector.matchExpressions[0].values"));
  assert.ok(causes(() => normalize("apps", "daemonsets", "DaemonSet", {
    selector: { matchLabels: { app: "worker" } },
    template: podTemplate,
    updateStrategy: { type: "RollingUpdate", rollingUpdate: { maxUnavailable: 0, maxSurge: "0%" } },
  })).includes("spec.updateStrategy.rollingUpdate.maxUnavailable"));
});

test("Job and CronJob defaults preserve nested condition values and report nested failures", () => {
  const job = normalize("batch", "jobs", "Job", {
    podFailurePolicy: { rules: [{ action: "FailJob", onPodConditions: [{ type: "DisruptionTarget", status: null }] }] },
    selector: { matchLabels: { app: "worker" } },
    completions: 1,
    template: { ...podTemplate, spec: { ...podTemplate.spec, restartPolicy: "Never" } },
  });
  const condition = ((((job.spec?.podFailurePolicy as { rules: Array<{ onPodConditions: Array<{ status: string }> }> })
    .rules[0]?.onPodConditions[0]) ?? {}).status);
  assert.equal(condition, "True");

  const invalidJobFields = causes(() => normalize("batch", "jobs", "Job", {
    selector: { matchLabels: "malformed" },
    manualSelector: true,
    completions: "malformed",
    template: { ...podTemplate, spec: { ...podTemplate.spec, restartPolicy: "Never" } },
  }));
  assert.ok(invalidJobFields.includes("spec.completions"));
  assert.ok(invalidJobFields.includes("spec.selector"));

  const cronJobFields = causes(() => normalize("batch", "cronjobs", "CronJob", {
    schedule: "0 * * * *",
    jobTemplate: { spec: {
      backoffLimit: -1,
      template: { ...podTemplate, spec: { ...podTemplate.spec, restartPolicy: "Never" } },
    } },
  }));
  assert.ok(cronJobFields.includes("spec.jobTemplate.spec.backoffLimit"));
});

test("OpenAPI path lookup and semantic equality handle arrays, maps, references, and quantities", () => {
  const pod = registry.getByPlural("pods");
  assert.ok(pod);
  const resource = {
    ...pod,
    schemaName: undefined,
    openApiSchema: {
      type: "object",
      properties: {
        entries: { type: "array", items: { type: "string" } },
        labels: { type: "object", additionalProperties: { type: "string" } },
        quantity: { $ref: "#/definitions/io.k8s.apimachinery.pkg.api.resource.Quantity" },
        metadata: { $ref: "#/definitions/io.k8s.apimachinery.pkg.apis.meta.v1.ObjectMeta" },
      },
    },
  };

  assert.deepEqual(openApiSchemaAtPath(resource, ["entries", "@item"]), { type: "string" });
  assert.deepEqual(openApiSchemaAtPath(resource, ["labels", "k:app"]), { type: "string" });
  assert.equal(openApiSchemaAtPath(resource, ["missing"]), undefined);
  assert.ok(openApiSchemaAtPath(resource, ["metadata", "name"]));
  const encoded = { ...resource, openApiSchema: { type: "object", properties: {
    metadata: { $ref: "#/definitions/io.k8s.apimachinery.pkg.apis.meta.v1.Object%4deta" },
  } } };
  assert.deepEqual(openApiSchemaAtPath(encoded, ["metadata"]), openApiSchemaAtPath(resource, ["metadata"]));
  assert.throws(() => openApiSchemaAtPath({ ...encoded, openApiSchema: { $ref: "#/definitions/bad%" } }, []), URIError);
  assert.equal(openApiSemanticEqual(resource, ["entries"], ["one"], ["one", "two"]), false);
  assert.equal(openApiSemanticEqual(resource, ["labels"], null, {}), true);
  assert.equal(openApiSemanticEqual(resource, ["quantity"], "1Gi", "1024Mi"), true);
  assert.equal(openApiSemanticEqual(resource, ["labels"], { app: "worker" }, { app: "other" }), false);

  const missingReference = { ...resource, openApiSchema: { $ref: "#/definitions/missing.Resource" } };
  assert.equal(openApiSemanticEqual(missingReference, [], { value: 1 }, { value: 2 }), false);
});

test("OpenAPI v3 forward documents use latest paths and tolerate missing forwarded schemas", () => {
  const deployment = registry.getByPlural("deployments", "apps", "v1");
  assert.ok(deployment);
  const forwardRegistry = new ResourceRegistry([]);
  const document = forwardRegistry.openApiV3("apps", "v1", "1.36", [{
    ...deployment,
    schemaName: "missing.forwarded.Deployment",
  }]) as { paths: Record<string, unknown>; components: { schemas: Record<string, unknown> } };
  assert.ok(document.paths["/apis/apps/v1/deployments"]);
  assert.equal(Object.hasOwn(document.components.schemas, "missing.forwarded.Deployment"), false);
  assert.equal(forwardRegistry.openApiV3("missing.example", "v1", "1.36", [deployment]), undefined);
});
