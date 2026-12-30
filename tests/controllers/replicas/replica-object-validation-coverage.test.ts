import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";

const registry = new ResourceRegistry();

function validationFields(group: string, plural: string, kind: string, spec: Record<string, unknown> | undefined): string[] {
  const resource = registry.getByPlural(plural, group, "v1");
  assert.ok(resource, `${group}/${plural} is registered`);
  try {
    normalizeObject({
      apiVersion: group === "" ? "v1" : `${group}/v1`,
      kind,
      metadata: { name: "worker", namespace: "team" },
      spec,
    } as KubernetesObject, resource, "team", { validateSchema: false });
    return [];
  } catch (error) {
    assert.ok(error instanceof ApiError);
    return (error.details.causes ?? []).map((cause) => cause.field ?? "");
  }
}

test("replica object validation covers template, selector, policy, and deadline branches", () => {
  const cases = [
    { plural: "replicationcontrollers", group: "", kind: "ReplicationController", selector: { app: "worker" } },
    { plural: "replicasets", group: "apps", kind: "ReplicaSet", selector: { matchLabels: { app: "worker" } } },
  ];

  for (const item of cases) {
    const validate = (template: unknown, selector: Record<string, unknown> = item.selector) => validationFields(item.group, item.plural, item.kind, {
      selector,
      template,
    });

    assert.ok(validate(undefined).includes("spec.template"));
    assert.ok(validate({ metadata: { labels: { app: "worker" } } }).includes("spec.template.spec.containers"));
    assert.ok(validate({ metadata: { labels: { app: "worker" } }, spec: { containers: [] } })
      .includes("spec.template.spec.containers"));

    const matchingTemplate = {
      metadata: { labels: { app: "worker" } },
      spec: { containers: [{ name: "worker", image: "example/worker" }], restartPolicy: "Always" },
    };
    assert.deepEqual(validate(matchingTemplate), []);
    const emptySelectorTemplate = {
      metadata: {},
      spec: { containers: [{ name: "worker", image: "example/worker" }] },
    };
    assert.ok(validate(emptySelectorTemplate, item.group === "apps" ? { matchLabels: {} } : {})
      .includes("spec.selector"));
    assert.ok(validate({ ...matchingTemplate, metadata: { labels: { app: "other" } } })
      .includes("spec.template.metadata.labels"));

    if (item.group === "apps") {
      assert.deepEqual(validate(matchingTemplate, {
        matchExpressions: [{ key: "app", operator: "In", values: ["worker"] }],
      }), []);
      assert.ok(validate(matchingTemplate, {
        matchExpressions: [{ key: "app", operator: "In", values: ["other"] }],
      }).includes("spec.template.metadata.labels"));
    }

    assert.ok(validate({ ...matchingTemplate, spec: { ...matchingTemplate.spec, restartPolicy: "Never" } })
      .includes("spec.template.spec.restartPolicy"));
    assert.ok(validate({ ...matchingTemplate, spec: { ...matchingTemplate.spec, activeDeadlineSeconds: 5 } })
      .includes("spec.template.spec.activeDeadlineSeconds"));
    assert.deepEqual(validate({ ...matchingTemplate, spec: { ...matchingTemplate.spec, activeDeadlineSeconds: null } }), []);
  }

  for (const item of cases) {
    assert.ok(validationFields(item.group, item.plural, item.kind, undefined).includes("spec.template"));
    assert.ok(validationFields(item.group, item.plural, item.kind, {
      selector: null,
      template: { metadata: {}, spec: { containers: [{ name: "worker", image: "example/worker" }] } },
    }).includes("spec.selector"));
  }

  const replicaSet = (selector: unknown) => validationFields("apps", "replicasets", "ReplicaSet", {
    selector,
    template: {
      metadata: { labels: { app: "worker" } },
      spec: { containers: [{ name: "worker", image: "example/worker" }] },
    },
  });
  assert.ok(replicaSet({ matchExpressions: [null] }).includes("spec.template.metadata.labels"));
  assert.ok(replicaSet({ matchExpressions: [{ key: "app", operator: "In", values: "worker" }] })
    .includes("spec.template.metadata.labels"));
  assert.deepEqual(replicaSet({ matchExpressions: [{ key: "tier", operator: "NotIn", values: ["batch"] }] }), []);
  assert.deepEqual(replicaSet({ matchExpressions: [{ key: "app", operator: "NotIn", values: ["batch"] }] }), []);
  assert.ok(replicaSet({ matchExpressions: [{ key: "app", operator: "NotIn", values: ["worker"] }] })
    .includes("spec.template.metadata.labels"));
  assert.deepEqual(replicaSet({ matchExpressions: [{ key: "app", operator: "Exists" }] }), []);
  assert.ok(replicaSet({ matchExpressions: [{ key: "tier", operator: "Exists" }] })
    .includes("spec.template.metadata.labels"));
  assert.deepEqual(replicaSet({ matchExpressions: [{ key: "tier", operator: "DoesNotExist" }] }), []);
  assert.ok(replicaSet({ matchExpressions: [{ key: "app", operator: "DoesNotExist" }] })
    .includes("spec.template.metadata.labels"));
  assert.ok(replicaSet({ matchExpressions: [{ key: "app", operator: "GreaterThan" }] })
    .includes("spec.template.metadata.labels"));
});
