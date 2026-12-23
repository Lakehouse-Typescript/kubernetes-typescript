import { sameBuiltinField, sameBuiltinValue } from "../api/go-semantic-equality.js";
import { isRecord, type KubernetesObject, type StatusCause } from "../api/types.js";

type Fields = Record<string, unknown>;

const jobSpecDefinition = "io.k8s.api.batch.v1.JobSpec";

function fields(value: unknown): Fields {
  return isRecord(value) ? value : {};
}

/** A suspended Job may change its pod template until it starts, and again once a suspension has stopped its pods. */
function podTemplateMutable(job: KubernetesObject): boolean {
  const status = fields(job.status);
  const suspended = Array.isArray(status.conditions) && status.conditions.some((condition) =>
    isRecord(condition) && condition.type === "Suspended" && condition.status === "True");
  return fields(job.spec).suspend === true && (status.startTime == null || suspended) && (status.active ?? 0) === 0;
}

function withField(target: Fields, source: Fields, field: string): Fields {
  const { [field]: _replaced, ...rest } = target;
  return source[field] === undefined ? rest : { ...rest, [field]: source[field] };
}

// The old affinity with the new node affinity, unless that is the only difference left between the two.
function withNodeAffinity(oldSpec: Fields, newSpec: Fields): Fields {
  if (!isRecord(oldSpec.affinity) && !isRecord(newSpec.affinity)) return oldSpec;
  const affinity = withField(fields(oldSpec.affinity), fields(newSpec.affinity), "nodeAffinity");
  if (!isRecord(newSpec.affinity) && Object.keys(affinity).length === 0) return withField(oldSpec, {}, "affinity");
  return { ...oldSpec, affinity };
}

function withContainerResources(oldSpec: Fields, newSpec: Fields): Fields {
  let result = oldSpec;
  for (const group of ["containers", "initContainers"]) {
    const previous = oldSpec[group], next = newSpec[group];
    if (!Array.isArray(previous) || !Array.isArray(next) || previous.length !== next.length) continue;
    result = { ...result, [group]: previous.map((container: unknown, index) => {
      const replacement: unknown = next[index];
      return isRecord(container) && isRecord(replacement) && container.name === replacement.name
        ? withField(container, replacement, "resources") : container;
    }) };
  }
  return result;
}

function templateCauses(next: Fields, old: Fields, mutable: boolean): StatusCause[] {
  const immutable = (field: string): StatusCause[] => [{ reason: "FieldValueInvalid", message: "field is immutable", field }];
  if (!mutable) return sameBuiltinField(jobSpecDefinition, "template", next.template, old.template) ? [] : immutable("spec.template");
  // Labels, annotations, node affinity, node selector, tolerations, scheduling gates and container resources may change.
  const newSpec = fields(fields(next.template).spec);
  let oldSpec = withNodeAffinity(fields(fields(old.template).spec), newSpec);
  for (const field of ["nodeSelector", "tolerations", "schedulingGates"]) oldSpec = withField(oldSpec, newSpec, field);
  return sameBuiltinValue("io.k8s.api.core.v1.PodSpec", newSpec, withContainerResources(oldSpec, newSpec))
    ? [] : immutable("spec.template.spec");
}

export function jobUpdateCauses(candidate: KubernetesObject, baseline: KubernetesObject): StatusCause[] {
  const next = fields(candidate.spec), old = fields(baseline.spec);
  const causes: StatusCause[] = [];
  const unchanged = (field: string): boolean => sameBuiltinField(jobSpecDefinition, field, next[field], old[field]);
  for (const field of ["selector", "completionMode", "podFailurePolicy", "backoffLimitPerIndex", "managedBy", "successPolicy"]) {
    if (!unchanged(field)) causes.push({ reason: "FieldValueInvalid", message: "field is immutable", field: "spec." + field });
  }
  if (!unchanged("completions")) {
    if (next.completionMode !== "Indexed") {
      causes.push({ reason: "FieldValueInvalid", message: "field is immutable", field: "spec.completions" });
    } else if (next.completions !== undefined && next.completions !== next.parallelism) {
      causes.push({ reason: "FieldValueInvalid", message: "can only be modified in tandem with spec.parallelism", field: "spec.completions" });
    }
  }
  return [...causes, ...templateCauses(next, old, podTemplateMutable(baseline))];
}
