import { validateLabelSelector } from "./label-selector-validation.js";
import { claimTemplateCauses } from "./stateful-set-claim-templates.js";
import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";
import { validateDnsLabel } from "./validation-names.js";

type Fields = Record<string, unknown>;

function fields(value: unknown): Fields {
  return isRecord(value) ? value : {};
}

function zero(value: unknown): boolean {
  return value === undefined || value === 0 || (typeof value === "string" && /^0+%$/.test(value));
}

function rollingUpdateCauses(rolling: Fields, path: string, capped: readonly string[]): StatusCause[] {
  return capped.filter((name) => typeof rolling[name] === "string" && Number.parseInt(rolling[name], 10) > 100)
    .map((name) => ({ reason: "FieldValueInvalid", message: "must not be greater than 100%", field: `${path}.${name}` }));
}

function daemonSetCauses(spec: Fields): StatusCause[] {
  const strategy = fields(spec.updateStrategy);
  if (strategy.type !== "RollingUpdate") return [];
  const rolling = fields(strategy.rollingUpdate), path = "spec.updateStrategy.rollingUpdate";
  const causes = rollingUpdateCauses(rolling, path, ["maxUnavailable", "maxSurge"]);
  const unavailable = !zero(rolling.maxUnavailable), surge = !zero(rolling.maxSurge);
  if (unavailable && surge) {
    causes.push({ reason: "FieldValueInvalid", message: "may not be set when maxUnavailable is non-zero", field: path + ".maxSurge" });
  } else if (!unavailable && !surge) {
    causes.push({ reason: "FieldValueRequired", message: "cannot be 0 when maxSurge is 0", field: path + ".maxUnavailable" });
  }
  return causes;
}

function deploymentCauses(spec: Fields): StatusCause[] {
  const causes = rollingUpdateCauses(fields(fields(spec.strategy).rollingUpdate), "spec.strategy.rollingUpdate", ["maxUnavailable"]);
  if (typeof spec.progressDeadlineSeconds === "number" && spec.progressDeadlineSeconds <= Number(spec.minReadySeconds ?? 0)) {
    causes.push({ reason: "FieldValueInvalid", message: "must be greater than minReadySeconds", field: "spec.progressDeadlineSeconds" });
  }
  return causes;
}

function replicaCauses(spec: Fields): StatusCause[] {
  return ["replicas", "minReadySeconds"].filter((name) => Number(spec[name] ?? 0) < 0)
    .map((name) => ({ reason: "FieldValueInvalid", message: "must be a non-negative integer", field: "spec." + name }));
}

function statefulSetCreateCauses(object: KubernetesObject, spec: Fields): StatusCause[] {
  const causes: StatusCause[] = [];
  const label = (value: unknown, field: string): void => {
    if (typeof value === "string" && value !== "" && !validateDnsLabel(value)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be a valid DNS label", field });
    }
  };
  label(object.metadata.name, "metadata.name");
  label(spec.serviceName, "spec.serviceName");
  return [...causes, ...claimTemplateCauses(spec.volumeClaimTemplates)];
}

function cronJobCauses(spec: Fields): StatusCause[] {
  const jobSpec = fields(fields(spec.jobTemplate).spec), path = "spec.jobTemplate.spec.";
  const causes: StatusCause[] = [];
  if (jobSpec.selector !== undefined) {
    causes.push({ reason: "FieldValueInvalid", message: "`selector` will be auto-generated", field: path + "selector" });
  }
  if (jobSpec.manualSelector === true) {
    causes.push({ reason: "FieldValueNotSupported", message: "must be false in a CronJob", field: path + "manualSelector" });
  }
  return causes;
}

/** Workload rules beyond the pod template. Some of them only apply when the object is created. */
export function workloadSpecCauses(object: KubernetesObject, creating: boolean): StatusCause[] {
  const spec = fields(object.spec);
  const causes: StatusCause[] = [];
  switch (object.apiVersion + "/" + object.kind) {
    case "v1/ReplicationController": return replicaCauses(spec);
    case "batch/v1/CronJob": return cronJobCauses(spec);
    case "policy/v1/PodDisruptionBudget": break;
    case "apps/v1/ReplicaSet": causes.push(...replicaCauses(spec)); break;
    case "apps/v1/DaemonSet": causes.push(...daemonSetCauses(spec)); break;
    case "apps/v1/Deployment": causes.push(...deploymentCauses(spec)); break;
    case "apps/v1/StatefulSet": if (creating) causes.push(...statefulSetCreateCauses(object, spec)); break;
    default: return [];
  }
  if (isRecord(spec.selector)) validateLabelSelector(spec.selector, "spec.selector", causes);
  // ReplicaSets check this together with their restart policy.
  if (object.kind !== "ReplicaSet" && fields(fields(spec.template).spec).activeDeadlineSeconds !== undefined) {
    causes.push({ reason: "FieldValueForbidden", message: "must not be specified", field: "spec.template.spec.activeDeadlineSeconds" });
  }
  return causes;
}

const workloadsWithStatus = new Set(["v1/ReplicationController", "apps/v1/ReplicaSet", "apps/v1/Deployment", "apps/v1/StatefulSet", "apps/v1/DaemonSet"]);

export function workloadStatusCauses(object: KubernetesObject, previous: KubernetesObject): StatusCause[] {
  if (!workloadsWithStatus.has(object.apiVersion + "/" + object.kind)) return [];
  const status = fields(object.status);
  const causes: StatusCause[] = [];
  const add = (name: string, message: string): void => { causes.push({ reason: "FieldValueInvalid", message, field: "status." + name }); };
  const count = (name: string): number => Number(status[name] ?? 0);
  for (const [name, value] of Object.entries(status)) {
    if (typeof value === "number" && value < 0) add(name, "must be a non-negative integer");
  }
  if (object.kind !== "DaemonSet") {
    for (const name of ["fullyLabeledReplicas", "readyReplicas", "currentReplicas", "updatedReplicas", "availableReplicas"]) {
      if (count(name) > count("replicas")) add(name, "cannot be greater than status.replicas");
    }
    if (count("availableReplicas") > count("readyReplicas")) add("availableReplicas", "cannot be greater than status.readyReplicas");
  }
  const collisions = fields(previous.status).collisionCount;
  if (typeof collisions === "number" && count("collisionCount") < collisions) add("collisionCount", "cannot be decremented");
  return causes;
}
