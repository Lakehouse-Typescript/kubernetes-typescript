import { isRecord, type KubernetesObject } from "./types.js";

type Fields = Record<string, unknown>;
const annotation = {
  metrics: "autoscaling.alpha.kubernetes.io/metrics",
  current: "autoscaling.alpha.kubernetes.io/current-metrics",
  conditions: "autoscaling.alpha.kubernetes.io/conditions",
  behavior: "autoscaling.alpha.kubernetes.io/behavior",
};
const record = (value: unknown): Fields => isRecord(value) ? value : {};
const copy = (value: unknown): unknown => value === undefined ? undefined : structuredClone(value);

function parsed(value: unknown): unknown {
  if (typeof value !== "string") return undefined;
  try { return JSON.parse(value) as unknown; } catch { return undefined; }
}

function metricFromV1(value: unknown, status: boolean): Fields {
  const metric = record(value), type = metric.type;
  const key = type === "ContainerResource" ? "containerResource" : typeof type === "string" ? type.toLowerCase() : "";
  const source = record(metric[key]);
  const result: Fields = { type };
  const values: Fields = {};
  if (type === "Resource" || type === "ContainerResource") {
    values.name = source.name;
    if (type === "ContainerResource") values.container = source.container;
    const utilization = source[status ? "currentAverageUtilization" : "targetAverageUtilization"];
    const average = source[status ? "currentAverageValue" : "targetAverageValue"];
    const target: Fields = {};
    if (!status) target.type = utilization === undefined || utilization === null ? "AverageValue" : "Utilization";
    if (utilization !== undefined && utilization !== null) target.averageUtilization = utilization;
    if (average !== undefined && average !== null) target.averageValue = average;
    values[status ? "current" : "target"] = target;
  } else if (type === "Pods" || type === "Object" || type === "External") {
    values.metric = { name: source.metricName, ...((source.selector ?? source.metricSelector) === undefined ? {} : {
      selector: copy(source.selector ?? source.metricSelector),
    }) };
    const target: Fields = {};
    if (type === "Object") values.describedObject = copy(source.target);
    if (type === "Pods") {
      target.averageValue = source[status ? "currentAverageValue" : "targetAverageValue"] ?? "0";
      if (!status) target.type = "AverageValue";
    } else {
      const valueKey = status ? "currentValue" : "targetValue";
      const averageKey = status ? "currentAverageValue" : "targetAverageValue";
      const value = source[valueKey], average = source[averageKey] ?? (type === "Object" ? source.averageValue : undefined);
      if (type === "Object" && !status) {
        const nonzero = value !== undefined && !/^[-+]?0(?:\.0+)?(?:[a-zA-Z]*)$/.test(String(value));
        if (average === undefined || nonzero) target.value = value ?? "0";
        target.type = average === undefined ? "Value" : "AverageValue";
      } else {
        if (value !== undefined && value !== null) target.value = value;
        if (!status) target.type = value === undefined || value === null ? "AverageValue" : "Value";
      }
      if (average !== undefined && average !== null) target.averageValue = average;
    }
    values[status ? "current" : "target"] = target;
  } else return result;
  result[key] = values;
  return result;
}

function metricToV1(value: unknown, status: boolean): Fields {
  const metric = record(value), type = metric.type;
  const key = type === "ContainerResource" ? "containerResource" : typeof type === "string" ? type.toLowerCase() : "";
  const source = record(metric[key]), target = record(source[status ? "current" : "target"]);
  const values: Fields = {};
  if (type === "Resource" || type === "ContainerResource") {
    values.name = source.name;
    if (type === "ContainerResource") values.container = source.container;
    if (target.averageUtilization !== undefined) values[status ? "currentAverageUtilization" : "targetAverageUtilization"] = target.averageUtilization;
    if (status) values.currentAverageValue = target.averageValue ?? "0";
    else if (target.averageValue !== undefined) values.targetAverageValue = target.averageValue;
  } else if (type === "Pods" || type === "Object" || type === "External") {
    const metricId = record(source.metric);
    values.metricName = metricId.name;
    if (metricId.selector !== undefined) values[type === "External" ? "metricSelector" : "selector"] = copy(metricId.selector);
    if (type === "Object") {
      values.target = copy(source.describedObject);
      values[status ? "currentValue" : "targetValue"] = target.value ?? "0";
      if (target.averageValue !== undefined) values.averageValue = target.averageValue;
    } else if (type === "Pods") {
      values[status ? "currentAverageValue" : "targetAverageValue"] = target.averageValue ?? "0";
    } else {
      if (status) values.currentValue = target.value ?? "0";
      else if (target.value !== undefined) values.targetValue = target.value;
      if (target.averageValue !== undefined) values[status ? "currentAverageValue" : "targetAverageValue"] = target.averageValue;
    }
  } else return { type };
  return { type, [key]: values };
}

function behaviorKeys(value: unknown, toInternal: boolean): unknown {
  if (Array.isArray(value)) return value.map((item) => behaviorKeys(item, toInternal));
  if (!isRecord(value)) return value;
  const result: Fields = {};
  for (const [key, item] of Object.entries(value)) {
    const first = key.charAt(0);
    const converted = toInternal ? first.toUpperCase() + key.slice(1) : first.toLowerCase() + key.slice(1);
    result[converted] = behaviorKeys(item, toInternal);
  }
  return result;
}

function cpuUtilization(metric: unknown, status: boolean): unknown {
  const item = record(metric), resource = record(item.resource);
  if (item.type !== "Resource" || resource.name !== "cpu") return undefined;
  return record(resource[status ? "current" : "target"]).averageUtilization;
}

export function hpaToV2(object: KubernetesObject): KubernetesObject {
  const result = structuredClone(object);
  result.apiVersion = "autoscaling/v2";
  const annotations = { ...result.metadata.annotations };
  const spec = { ...result.spec }, status = { ...result.status };
  const metrics = parsed(annotations[annotation.metrics]);
  const next = Array.isArray(metrics) ? metrics.map((item) => metricFromV1(item, false)) : [];
  const cpu = spec.targetCPUUtilizationPercentage;
  if (cpu !== undefined && cpu !== null) next.push({
    type: "Resource", resource: { name: "cpu", target: { type: "Utilization", averageUtilization: cpu } },
  });
  if (next.length === 0) next.push({
    type: "Resource", resource: { name: "cpu", target: { type: "Utilization", averageUtilization: 80 } },
  });
  delete spec.targetCPUUtilizationPercentage;
  spec.metrics = next;
  const behavior = parsed(annotations[annotation.behavior]);
  if (isRecord(behavior)) spec.behavior = behaviorKeys(behavior, false);
  const current = parsed(annotations[annotation.current]);
  if (Array.isArray(current)) status.currentMetrics = current.map((item) => metricFromV1(item, true));
  else if (status.currentCPUUtilizationPercentage !== undefined && status.currentCPUUtilizationPercentage !== null) {
    status.currentMetrics = [{ type: "Resource", resource: {
      name: "cpu", current: { averageUtilization: status.currentCPUUtilizationPercentage },
    } }];
  }
  delete status.currentCPUUtilizationPercentage;
  const conditions = parsed(annotations[annotation.conditions]);
  if (Array.isArray(conditions)) status.conditions = conditions;
  for (const key of Object.values(annotation)) delete annotations[key];
  if (Object.keys(annotations).length === 0) delete result.metadata.annotations;
  else result.metadata.annotations = annotations;
  result.spec = spec;
  if (object.status !== undefined || Object.keys(status).length > 0) result.status = status;
  return result;
}

export function hpaToV1(object: KubernetesObject): KubernetesObject {
  const result = structuredClone(object);
  result.apiVersion = "autoscaling/v1";
  const annotations = { ...result.metadata.annotations };
  for (const key of Object.values(annotation)) delete annotations[key];
  const spec = { ...result.spec }, status = { ...result.status };
  const metrics = Array.isArray(spec.metrics) ? spec.metrics : [];
  const cpu = metrics.map((metric) => cpuUtilization(metric, false)).find((value) => value !== undefined && value !== null);
  if (cpu !== undefined) spec.targetCPUUtilizationPercentage = cpu;
  const other = metrics.filter((metric) => cpuUtilization(metric, false) === undefined ||
    cpuUtilization(metric, false) === null).map((metric) => metricToV1(metric, false));
  if (other.length > 0) annotations[annotation.metrics] = JSON.stringify(other);
  if (isRecord(spec.behavior)) annotations[annotation.behavior] = JSON.stringify(behaviorKeys(spec.behavior, true));
  const current = Array.isArray(status.currentMetrics) ? status.currentMetrics : [];
  const currentCpu = current.map((metric) => cpuUtilization(metric, true)).filter((value) => value !== undefined && value !== null).at(-1);
  if (currentCpu !== undefined) status.currentCPUUtilizationPercentage = currentCpu;
  if (current.length > 0) annotations[annotation.current] = JSON.stringify(current.map((metric) => metricToV1(metric, true)));
  if (Array.isArray(status.conditions) && status.conditions.length > 0) annotations[annotation.conditions] = JSON.stringify(status.conditions);
  delete spec.metrics;
  delete spec.behavior;
  delete status.currentMetrics;
  delete status.conditions;
  if (Object.keys(annotations).length === 0) delete result.metadata.annotations;
  else result.metadata.annotations = annotations;
  result.spec = spec;
  if (object.status !== undefined || Object.keys(status).length > 0) result.status = status;
  return result;
}
