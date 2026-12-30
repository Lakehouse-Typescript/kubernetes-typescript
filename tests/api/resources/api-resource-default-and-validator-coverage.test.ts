import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";

const registry = new ResourceRegistry();
const template = (restartPolicy?: string) => ({
  metadata: { labels: { app: "worker" } },
  spec: {
    containers: [{ name: "worker", image: "example/worker" }],
    ...(restartPolicy === undefined ? {} : { restartPolicy }),
  },
});

function normalizeWorkload(group: string, plural: string, kind: string, spec: Record<string, unknown>): KubernetesObject {
  const resource = registry.getByPlural(plural, group, "v1");
  assert.ok(resource, `${group}/${plural} is registered`);
  return normalizeObject({ apiVersion: `${group}/v1`, kind, metadata: { name: "workload" }, spec }, resource, "ns", {
    validateSchema: false,
  });
}

function causesFrom(action: () => unknown): string[] {
  try {
    action();
  } catch (error) {
    assert.ok(error instanceof ApiError);
    return (error.details.causes ?? []).map((cause) => cause.field ?? "");
  }
  assert.fail("Workload should be rejected");
}

test("normalized workload validation covers rollout strategy boundaries", () => {
  const selector = { matchLabels: { app: "worker" } };

  assert.ok(causesFrom(() => normalizeWorkload("apps", "deployments", "Deployment", {
    selector, template: template(), strategy: { type: "RollingUpdate", rollingUpdate: { maxSurge: 0, maxUnavailable: 0 } },
  })).includes("spec.strategy.rollingUpdate"));
  assert.doesNotThrow(() => normalizeWorkload("apps", "deployments", "Deployment", {
    selector, template: template(), strategy: { type: "RollingUpdate", rollingUpdate: { maxSurge: 0, maxUnavailable: 1 } },
  }));

  assert.ok(causesFrom(() => normalizeWorkload("apps", "daemonsets", "DaemonSet", {
    selector, template: template(), updateStrategy: { type: "RollingUpdate", rollingUpdate: { maxUnavailable: 0, maxSurge: "0%" } },
  })).includes("spec.updateStrategy.rollingUpdate.maxUnavailable"));
});

test("workload defaulting preserves explicit restart policies", () => {
  for (const [plural, group, kind] of [
    ["deployments", "apps", "Deployment"],
    ["daemonsets", "apps", "DaemonSet"],
    ["statefulsets", "apps", "StatefulSet"],
  ] as const) {
    const resource = registry.getByPlural(plural, group, "v1");
    assert.ok(resource);
    const normalized = normalizeObject({
      apiVersion: "apps/v1",
      kind,
      metadata: { name: "workload" },
      spec: { selector: { matchLabels: { app: "worker" } }, template: template("Always") },
    }, resource, "ns", { validateSchema: false });
    assert.equal(((normalized.spec?.template as { spec: { restartPolicy: string } }).spec).restartPolicy, "Always");
  }
});

test("indexed Job validation checks upper bounds and optional completion counts", () => {
  const upperBounds = causesFrom(() => normalizeWorkload("batch", "jobs", "Job", {
    completionMode: "Indexed", completions: 2_147_483_648, parallelism: 100_001,
    backoffLimitPerIndex: 1, maxFailedIndexes: 2_147_483_649,
    template: { metadata: { labels: { app: "worker" } }, spec: {
      restartPolicy: "Never", containers: [{ name: "worker", image: "example/worker" }],
    } },
  }));
  assert.ok(upperBounds.includes("spec.completions"));
  assert.ok(upperBounds.includes("spec.parallelism"));
  assert.ok(upperBounds.includes("spec.maxFailedIndexes"));

  const optionalCompletions = causesFrom(() => normalizeWorkload("batch", "jobs", "Job", {
    completionMode: "Indexed", parallelism: 1,
    successPolicy: { rules: [{ succeededCount: 1 }] },
    template: { metadata: { labels: { app: "worker" } }, spec: {
      restartPolicy: "Never", containers: [{ name: "worker", image: "example/worker" }],
    } },
  }));
  assert.ok(optionalCompletions.includes("spec.successPolicy.rules[0].succeededCount"));
});
