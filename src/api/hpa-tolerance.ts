import { parseQuantityRatio } from "../scheduler/quantities.js";
import { hpaToV2 } from "./hpa-version-conversion.js";
import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";

const behaviorAnnotation = "autoscaling.alpha.kubernetes.io/behavior";

function behavior(object: KubernetesObject | undefined): Record<string, unknown> {
  if (object === undefined) return {};
  const spec = object.apiVersion === "autoscaling/v1" ? hpaToV2(object).spec : object.spec;
  return isRecord(spec?.behavior) ? spec.behavior : {};
}

function hasTolerance(object: KubernetesObject | undefined): boolean {
  const rules = behavior(object);
  return ["scaleUp", "scaleDown"].some((direction) =>
    isRecord(rules[direction]) && rules[direction].tolerance != null,
  );
}

function dropTolerances(object: KubernetesObject): void {
  if (object.apiVersion === "autoscaling/v1") {
    const annotations = object.metadata.annotations;
    const raw = annotations?.[behaviorAnnotation];
    if (raw === undefined || annotations === undefined) return;
    let rules: unknown;
    try { rules = JSON.parse(raw) as unknown; } catch { return; }
    if (!isRecord(rules)) return;
    let changed = false;
    for (const direction of ["ScaleUp", "ScaleDown", "scaleUp", "scaleDown"]) {
      const rule = rules[direction];
      if (!isRecord(rule)) continue;
      for (const key of ["Tolerance", "tolerance"]) {
        if (Object.hasOwn(rule, key)) {
          delete rule[key];
          changed = true;
        }
      }
    }
    if (changed) annotations[behaviorAnnotation] = JSON.stringify(rules);
    return;
  }
  const rules = behavior(object);
  for (const direction of ["scaleUp", "scaleDown"]) {
    const rule = rules[direction];
    if (isRecord(rule)) delete rule.tolerance;
  }
}

export function applyHpaToleranceGate(
  object: KubernetesObject,
  previous: KubernetesObject | undefined,
  enabled: boolean,
): StatusCause[] {
  if (!enabled && !hasTolerance(previous)) dropTolerances(object);
  const rules = behavior(object);
  const causes: StatusCause[] = [];
  for (const direction of ["scaleUp", "scaleDown"]) {
    const rule = rules[direction];
    if (isRecord(rule) && rule.tolerance != null && parseQuantityRatio(rule.tolerance) === undefined) {
      causes.push({
        reason: "FieldValueInvalid",
        field: "spec.behavior." + direction + ".tolerance",
        message: "must be a nonnegative quantity",
      });
    }
  }
  return causes;
}
