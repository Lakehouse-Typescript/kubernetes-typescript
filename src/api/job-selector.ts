import { labelSelectorMatches } from "./label-selector-validation.js";
import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";

/**
 * Gives a new Job the selector and pod labels that tie its pods to it, unless the user manages the selector. The Job
 * needs its name and UID first. Returns the conflicts with labels that the user set.
 */
export function generateJobSelector(job: KubernetesObject): StatusCause[] {
  const spec = job.spec;
  if (!isRecord(spec) || spec.manualSelector === true || !isRecord(spec.template)) return [];
  const uid = String(job.metadata.uid), name = String(job.metadata.name);
  const generated: Record<string, string> = {
    "batch.kubernetes.io/controller-uid": uid, "batch.kubernetes.io/job-name": name, "controller-uid": uid, "job-name": name,
  };
  const metadata = isRecord(spec.template.metadata) ? spec.template.metadata : {};
  const labels: Record<string, unknown> = { ...generated, ...(isRecord(metadata.labels) ? metadata.labels : {}) };
  spec.template = { ...spec.template, metadata: { ...metadata, labels } };
  const selector = isRecord(spec.selector) ? spec.selector : {};
  const matchLabels: Record<string, unknown> = {
    "batch.kubernetes.io/controller-uid": uid, ...(isRecord(selector.matchLabels) ? selector.matchLabels : {}),
  };
  spec.selector = { ...selector, matchLabels };

  const causes: StatusCause[] = Object.entries(generated).filter(([key, value]) => labels[key] !== value).map(([key, value]) => ({
    reason: "FieldValueInvalid", message: `must be '${value}'`, field: `spec.template.metadata.labels[${key}]`,
  }));
  if (!labelSelectorMatches(spec.selector, labels)) {
    causes.push({ reason: "FieldValueInvalid", message: "`selector` does not match template `labels`", field: "spec.template.metadata.labels" });
  }
  if (!labelSelectorMatches(spec.selector, generated)) {
    causes.push({ reason: "FieldValueInvalid", message: "`selector` not auto-generated", field: "spec.selector" });
  }
  return causes;
}
