import { isRecord, type KubernetesObject } from "./types.js";

function defaultScalingRules(value: unknown, direction: "scaleUp" | "scaleDown"): Record<string, unknown> | undefined {
  if (value != null && !isRecord(value)) return undefined;
  const rules = isRecord(value) ? value : {};
  rules.selectPolicy ??= "Max";
  rules.policies ??= direction === "scaleUp"
    ? [{ type: "Pods", value: 4, periodSeconds: 15 }, { type: "Percent", value: 100, periodSeconds: 15 }]
    : [{ type: "Percent", value: 100, periodSeconds: 15 }];
  if (direction === "scaleUp") rules.stabilizationWindowSeconds ??= 0;
  return rules;
}

export function defaultHorizontalPodAutoscaler(object: KubernetesObject): void {
  const spec = object.spec;
  if (!isRecord(spec)) return;
  spec.minReplicas ??= 1;
  if (object.apiVersion !== "autoscaling/v2") return;
  if (spec.metrics == null || (Array.isArray(spec.metrics) && spec.metrics.length === 0)) {
    spec.metrics = [{ type: "Resource", resource: { name: "cpu", target: { type: "Utilization", averageUtilization: 80 } } }];
  }
  if (isRecord(spec.behavior)) {
    for (const direction of ["scaleUp", "scaleDown"] as const) {
      const rules = defaultScalingRules(spec.behavior[direction], direction);
      if (rules !== undefined) spec.behavior[direction] = rules;
    }
  }
}
