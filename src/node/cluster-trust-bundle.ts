import { getLabel } from "../api/label-selector-validation.js";
import { isRecord, type KubernetesObject } from "../api/types.js";

export function matchesTrustBundleSelector(bundle: KubernetesObject, selector: unknown): boolean {
  if (!isRecord(selector)) return false;
  const labels = bundle.metadata.labels ?? {};
  if (isRecord(selector.matchLabels)) {
    for (const [key, value] of Object.entries(selector.matchLabels)) if (labels[key] !== value) return false;
  }
  if (Array.isArray(selector.matchExpressions)) {
    for (const expression of selector.matchExpressions) {
      if (!isRecord(expression) || typeof expression.key !== "string") throw new Error("invalid trust bundle label selector");
      const value = getLabel(labels, expression.key);
      const values = Array.isArray(expression.values) ? expression.values : [];
      switch (expression.operator) {
        case "In": if (value === undefined || !values.includes(value)) return false; break;
        case "NotIn": if (value !== undefined && values.includes(value)) return false; break;
        case "Exists": if (value === undefined) return false; break;
        case "DoesNotExist": if (value !== undefined) return false; break;
        default: throw new Error("invalid trust bundle label selector operator");
      }
    }
  }
  return true;
}
