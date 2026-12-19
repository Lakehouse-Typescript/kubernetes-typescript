import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";
import type { EmulationVersion } from "../config/effective-version.js";
import { parseImageReference } from "./image-reference.js";
import { computePodQosClass, type PodQosOptions } from "./pod-qos.js";

type ObjectRecord = Record<string, unknown>;

export function initializePodStatus(pod: KubernetesObject, qosOptions: PodQosOptions): void {
  const gates = pod.spec?.schedulingGates;
  pod.status = {
    phase: "Pending", qosClass: computePodQosClass(pod, qosOptions),
    ...(Array.isArray(gates) && gates.length > 0 ? { conditions: [{
      type: "PodScheduled", status: "False", reason: "SchedulingGated",
      message: "Scheduling is blocked due to non-empty scheduling gates", lastTransitionTime: new Date().toISOString(),
    }] } : {}),
  };
}

function defaultString(object: ObjectRecord, field: string, value: string): void {
  if (object[field] === undefined || object[field] === null || object[field] === "") object[field] = value;
}

function defaultPointer(object: ObjectRecord, field: string, value: unknown): void {
  if (object[field] === undefined || object[field] === null) object[field] = value;
}

function pullPolicy(image: unknown): string {
  if (typeof image !== "string") return "IfNotPresent";
  const [name = "", digest] = image.split("@", 2);
  const colon = name.lastIndexOf(":");
  const tag = colon > name.lastIndexOf("/") ? name.slice(colon + 1) : digest === undefined ? "latest" : "";
  return tag === "latest" ? "Always" : "IfNotPresent";
}

function defaultHttpAction(value: unknown, h2c: boolean): void {
  if (!isRecord(value) || !isRecord(value.httpGet)) return;
  const action = value.httpGet;
  defaultString(action, "path", "/");
  defaultString(action, "scheme", "HTTP");
  if (h2c) defaultPointer(action, "protocol", "HTTP1");
}

function defaultFieldSelector(value: unknown): void {
  if (isRecord(value)) defaultString(value, "apiVersion", "v1");
}

function defaultContainer(container: ObjectRecord, options: { pod: boolean; h2c: boolean; hostNetwork: boolean }): void {
  defaultString(container, "imagePullPolicy", pullPolicy(container.image));
  defaultString(container, "terminationMessagePath", "/dev/termination-log");
  defaultString(container, "terminationMessagePolicy", "File");
  if (Array.isArray(container.ports)) for (const port of container.ports) {
    if (!isRecord(port)) continue;
    defaultString(port, "protocol", "TCP");
    if (options.pod && options.hostNetwork && (port.hostPort === undefined || port.hostPort === null || port.hostPort === 0) &&
      typeof port.containerPort === "number") port.hostPort = port.containerPort;
  }
  if (Array.isArray(container.env)) for (const env of container.env) {
    if (isRecord(env) && isRecord(env.valueFrom)) defaultFieldSelector(env.valueFrom.fieldRef);
  }
  for (const key of ["livenessProbe", "readinessProbe", "startupProbe"]) {
    const probe = container[key];
    if (!isRecord(probe)) continue;
    for (const [field, value] of Object.entries({ timeoutSeconds: 1, periodSeconds: 10, successThreshold: 1, failureThreshold: 3 })) {
      if (probe[field] === undefined || probe[field] === null || probe[field] === 0) probe[field] = value;
    }
    defaultHttpAction(probe, options.h2c);
  }
  if (isRecord(container.lifecycle)) {
    defaultHttpAction(container.lifecycle.postStart, options.h2c);
    defaultHttpAction(container.lifecycle.preStop, options.h2c);
  }
  if (options.pod && isRecord(container.resources) && isRecord(container.resources.limits)) {
    const requests = isRecord(container.resources.requests) ? container.resources.requests : {};
    for (const [name, quantity] of Object.entries(container.resources.limits)) {
      if (!Object.hasOwn(requests, name)) requests[name] = structuredClone(quantity);
    }
    if (Object.keys(requests).length) container.resources.requests = requests;
  }
}

function defaultVolume(volume: ObjectRecord, imageVolume: boolean): void {
  const sourceKeys = Object.keys(volume).filter((key) => key !== "name" && volume[key] != null);
  if (!sourceKeys.length) volume.emptyDir = {};
  for (const key of ["secret", "configMap", "downwardAPI", "projected"]) {
    const source = volume[key];
    if (isRecord(source)) defaultPointer(source, "defaultMode", 0o644);
  }
  if (isRecord(volume.hostPath)) defaultPointer(volume.hostPath, "type", "");
  if (imageVolume && isRecord(volume.image) && !volume.image.pullPolicy) {
    let policy = "IfNotPresent";
    try {
      const reference = parseImageReference(typeof volume.image.reference === "string" ? volume.image.reference : "");
      if (reference.tag === "latest" || (reference.tag === undefined && reference.digest === undefined)) policy = "Always";
    } catch { /* Invalid references are reported by the node when pulling. */ }
    volume.image.pullPolicy = policy;
  }
  const downward = (items: unknown): void => {
    if (!Array.isArray(items)) return;
    for (const item of items) if (isRecord(item)) defaultFieldSelector(item.fieldRef);
  };
  if (isRecord(volume.downwardAPI)) downward(volume.downwardAPI.items);
  if (isRecord(volume.projected) && Array.isArray(volume.projected.sources)) for (const source of volume.projected.sources) {
    if (!isRecord(source)) continue;
    if (isRecord(source.serviceAccountToken)) defaultPointer(source.serviceAccountToken, "expirationSeconds", 3600);
    if (isRecord(source.downwardAPI)) downward(source.downwardAPI.items);
  }
  if (isRecord(volume.ephemeral) && isRecord(volume.ephemeral.volumeClaimTemplate) && isRecord(volume.ephemeral.volumeClaimTemplate.spec)) {
    defaultPointer(volume.ephemeral.volumeClaimTemplate.spec, "volumeMode", "Filesystem");
  }
}

export function defaultPodSpec(spec: ObjectRecord, options: { pod: boolean; version: EmulationVersion; h2c: boolean; imageVolume?: boolean }): void {
  defaultString(spec, "dnsPolicy", "ClusterFirst");
  defaultString(spec, "restartPolicy", "Always");
  defaultString(spec, "schedulerName", "default-scheduler");
  defaultPointer(spec, "securityContext", {});
  defaultPointer(spec, "terminationGracePeriodSeconds", 30);
  if (options.version === "1.37") {
    if (typeof spec.terminationGracePeriodSeconds === "number" && spec.terminationGracePeriodSeconds < 0 && options.pod) {
      spec.terminationGracePeriodSeconds = 1;
    }
    if (typeof spec.serviceAccountName !== "string" || spec.serviceAccountName === "") {
      if (typeof spec.serviceAccount === "string" && spec.serviceAccount !== "") spec.serviceAccountName = spec.serviceAccount;
    }
    if (typeof spec.serviceAccountName === "string" && spec.serviceAccountName !== "") spec.serviceAccount = spec.serviceAccountName;
  }
  if (options.pod) defaultPointer(spec, "enableServiceLinks", true);
  for (const key of ["containers", "initContainers", "ephemeralContainers"]) {
    const containers = spec[key];
    if (!Array.isArray(containers)) continue;
    for (const container of containers) if (isRecord(container)) {
      defaultContainer(container, { pod: options.pod && key !== "ephemeralContainers", h2c: options.pod && options.h2c,
        hostNetwork: spec.hostNetwork === true && key !== "ephemeralContainers" });
    }
  }
  if (Array.isArray(spec.volumes)) for (const volume of spec.volumes) if (isRecord(volume)) defaultVolume(volume, options.imageVolume !== false);
}

export function defaultPodStatus(object: KubernetesObject, version: EmulationVersion): void {
  if (version !== "1.37" || !isRecord(object.status)) return;
  const status = object.status;
  const hasIP = typeof status.podIP === "string" && status.podIP.length > 0;
  const hasIPs = Array.isArray(status.podIPs) && status.podIPs.length > 0;
  if (hasIP && !hasIPs) status.podIPs = [{ ip: status.podIP }];
  else if (!hasIP && hasIPs && isRecord((status.podIPs as unknown[])[0])) status.podIP = ((status.podIPs as ObjectRecord[])[0]!).ip;
  else if (hasIP && hasIPs && isRecord((status.podIPs as unknown[])[0]) && (status.podIPs as ObjectRecord[])[0]!.ip !== status.podIP) {
    status.podIPs = [{ ip: status.podIP }];
  }
}

export function workloadPodSpec(object: KubernetesObject): { spec: ObjectRecord; path: string } | undefined {
  const spec = isRecord(object.spec) ? object.spec : undefined;
  let podSpec: unknown, path = "spec";
  if (object.apiVersion === "v1" && object.kind === "Pod") {
    podSpec = spec;
  } else if (object.apiVersion === "v1" && object.kind === "PodTemplate") {
    podSpec = isRecord(object.template) ? object.template.spec : undefined;
    path = "template.spec";
  }
  else if ((object.apiVersion === "v1" && object.kind === "ReplicationController") ||
    (object.apiVersion === "apps/v1" && ["Deployment", "ReplicaSet", "DaemonSet", "StatefulSet"].includes(object.kind)) ||
    (object.apiVersion === "batch/v1" && object.kind === "Job")) {
    podSpec = isRecord(spec?.template) ? spec.template.spec : undefined;
    path = "spec.template.spec";
  }
  else if (object.apiVersion === "batch/v1" && object.kind === "CronJob" && isRecord(spec?.jobTemplate) && isRecord(spec.jobTemplate.spec) &&
    isRecord(spec.jobTemplate.spec.template)) {
    podSpec = spec.jobTemplate.spec.template.spec;
    path = "spec.jobTemplate.spec.template.spec";
  }
  return isRecord(podSpec) ? { spec: podSpec, path } : undefined;
}

function visitHttpActions(spec: ObjectRecord, visit: (action: ObjectRecord, path: string) => void, path = ""): void {
  for (const key of ["containers", "initContainers", "ephemeralContainers"]) {
    const containers = spec[key];
    if (!Array.isArray(containers)) continue;
    containers.forEach((container: unknown, index: number) => {
      if (!isRecord(container)) return;
      const prefix = `${path}.${key}[${index}]`;
      for (const probeName of ["livenessProbe", "readinessProbe", "startupProbe"]) {
        const probe = container[probeName];
        if (isRecord(probe) && isRecord(probe.httpGet)) visit(probe.httpGet, `${prefix}.${probeName}.httpGet`);
      }
      if (isRecord(container.lifecycle)) for (const hook of ["postStart", "preStop"]) {
        const handler = container.lifecycle[hook];
        if (isRecord(handler) && isRecord(handler.httpGet)) visit(handler.httpGet, `${prefix}.lifecycle.${hook}.httpGet`);
      }
    });
  }
}

export function dropDisabledPodProbeProtocols(object: KubernetesObject, previous?: KubernetesObject): void {
  const current = workloadPodSpec(object);
  if (current === undefined) return;
  let inUse = false;
  const old = previous === undefined ? undefined : workloadPodSpec(previous);
  if (old !== undefined) visitHttpActions(old.spec, (action) => { if (action.protocol != null) inUse = true; });
  if (!inUse) visitHttpActions(current.spec, (action) => { delete action.protocol; });
}

export function podProbeProtocolCauses(object: KubernetesObject): StatusCause[] {
  const workload = workloadPodSpec(object);
  const causes: StatusCause[] = [];
  if (!workload) return causes;
  visitHttpActions(workload.spec, (action, path) => {
    if (action.protocol == null) return;
    if (action.protocol !== "HTTP1" && action.protocol !== "HTTP2") {
      causes.push({ reason: "FieldValueNotSupported", message: "must be HTTP1 or HTTP2", field: `${path}.protocol` });
    } else if (action.protocol === "HTTP2" && action.scheme !== "HTTP") {
      causes.push({ reason: "FieldValueInvalid", message: "is only supported with HTTP (H2C)", field: `${path}.protocol` });
    } else if (action.protocol === "HTTP2" && typeof action.host === "string" && action.host !== "") {
      causes.push({ reason: "FieldValueInvalid", message: "must be empty when protocol is HTTP2", field: `${path}.host` });
    }
  }, workload.path);
  return causes;
}

export function defaultWorkloadPodSpec(object: KubernetesObject, version: EmulationVersion, h2c: boolean, imageVolume = true): void {
  const workload = workloadPodSpec(object);
  const pod = object.apiVersion === "v1" && object.kind === "Pod";
  if (workload) defaultPodSpec(workload.spec, { pod, version, h2c, imageVolume });
  if (pod) defaultPodStatus(object, version);
}
