import { readFileSync } from "node:fs";
import { ApiError } from "./errors.js";
import { projectPartialMetadata, type ResponseRepresentation } from "./partial-metadata.js";
import type { ResourceDefinition } from "./resources.js";
import { isRecord } from "./types.js";

interface Column {
  name: string;
  type: string;
  description?: string;
  format?: string;
  priority?: number;
}

interface PrinterCatalog {
  name: Column;
  ageDescription: string;
  columns: Record<string, Column[]>;
}

let catalog: PrinterCatalog | undefined;
function printers(): PrinterCatalog {
  catalog ??= JSON.parse(readFileSync(new URL("../../upstream/v1.37/table-columns.json", import.meta.url), "utf8")) as PrinterCatalog;
  return catalog;
}

function printerKey(resource: ResourceDefinition): string {
  return resource.group + "/" + resource.kind;
}

export function supportsTableResponse(resource: ResourceDefinition): boolean {
  return resource.customResourceDefinition !== undefined || printers().columns[printerKey(resource)] !== undefined;
}

export function tableIncludeObject(url: URL): "Metadata" | "Object" | "None" {
  const value = url.searchParams.get("includeObject") || "Metadata";
  if (value !== "Metadata" && value !== "Object" && value !== "None") {
    throw new ApiError("BadRequest", "unrecognized includeObject value: " + value);
  }
  return value;
}

export function humanDuration(timestamp: unknown, now = Date.now()): string {
  if (typeof timestamp !== "string" || timestamp === "" || timestamp.startsWith("0001-01-01")) return "<unknown>";
  const time = Date.parse(timestamp);
  if (!Number.isFinite(time)) return "<unknown>";
  const seconds = Math.trunc((now - time) / 1000);
  if (seconds < -1) return "<invalid>";
  if (seconds < 0) return "0s";
  if (seconds < 120) return seconds + "s";
  const minutes = Math.trunc(seconds / 60);
  if (minutes < 10) return minutes + "m" + (seconds % 60 ? seconds % 60 + "s" : "");
  if (minutes < 180) return minutes + "m";
  const hours = Math.trunc(minutes / 60);
  if (hours < 8) return hours + "h" + (minutes % 60 ? minutes % 60 + "m" : "");
  if (hours < 48) return hours + "h";
  const days = Math.trunc(hours / 24);
  if (days < 8) return days + "d" + (hours % 24 ? hours % 24 + "h" : "");
  if (days < 730) return days + "d";
  if (days < 2920) return Math.trunc(days / 365) + "y" + (days % 365 ? days % 365 + "d" : "");
  return Math.trunc(days / 365) + "y";
}

function entries(value: unknown): Record<string, unknown>[] {
  return Array.isArray(value) ? value.filter(isRecord) : [];
}

function object(value: unknown): Record<string, unknown> {
  return isRecord(value) ? value : {};
}

function labels(value: unknown): string {
  const pairs = Object.entries(object(value)).sort(([a], [b]) => a.localeCompare(b));
  return pairs.length ? pairs.map(([key, entry]) => key + "=" + String(entry)).join(",") : "<none>";
}

function selector(value: unknown): string {
  if (!isRecord(value)) return "<none>";
  const parts = Object.entries(object(value.matchLabels)).map(([key, entry]) => key + "=" + String(entry));
  for (const expression of entries(value.matchExpressions)) {
    const key = String(expression.key ?? "");
    const values = Array.isArray(expression.values) ? [...expression.values].map(String).sort().join(",") : "";
    if (expression.operator === "In") parts.push(key + " in (" + values + ")");
    else if (expression.operator === "NotIn") parts.push(key + " notin (" + values + ")");
    else if (expression.operator === "Exists") parts.push(key);
    else if (expression.operator === "DoesNotExist") parts.push("!" + key);
    else return "<error>";
  }
  return parts.length ? parts.sort().join(",") : "<none>";
}

function containerCells(spec: Record<string, unknown>): string[] {
  const containers = entries(spec.containers);
  return [containers.map((entry) => String(entry.name ?? "")).join(","),
    containers.map((entry) => String(entry.image ?? "")).join(",")];
}

function count(value: unknown): number {
  return typeof value === "number" ? value : 0;
}

function accessModes(value: unknown): string {
  const modes = Array.isArray(value) ? value : [];
  return [["ReadWriteOnce", "RWO"], ["ReadOnlyMany", "ROX"], ["ReadWriteMany", "RWX"], ["ReadWriteOncePod", "RWOP"]]
    .filter(([mode]) => modes.includes(mode)).map(([, label]) => label).join(",");
}

function podCells(pod: Record<string, unknown>, age: string): unknown[] {
  const spec = object(pod.spec);
  const status = object(pod.status);
  const conditions = entries(status.conditions);
  const init = entries(spec.initContainers);
  const initStatuses = entries(status.initContainerStatuses);
  const statuses = entries(status.containerStatuses);
  const restartable = new Set(init.filter((entry) => entry.restartPolicy === "Always").map((entry) => entry.name));
  let reason = String(status.reason || status.phase || "");
  if (conditions.some((entry) => entry.type === "PodScheduled" && entry.reason === "SchedulingGated")) reason = "SchedulingGated";
  let ready = 0;
  let restarts = 0;
  let lastRestart: unknown;
  const recordRestart = (entry: Record<string, unknown>): void => {
    restarts += count(entry.restartCount);
    const finished = object(object(entry.lastState).terminated).finishedAt;
    if (typeof finished === "string" && (typeof lastRestart !== "string" || Date.parse(finished) > Date.parse(lastRestart))) lastRestart = finished;
  };
  let initializing = false;
  for (const [index, entry] of initStatuses.entries()) {
    const state = object(entry.state);
    if (state.terminated !== undefined && count(object(state.terminated).exitCode) === 0) continue;
    if (restartable.has(entry.name) && entry.started === true) {
      if (entry.ready === true) ready++;
      continue;
    }
    const terminated = object(state.terminated);
    const waiting = object(state.waiting);
    if (state.terminated !== undefined) {
      reason = "Init:" + (terminated.reason || (terminated.signal ? "Signal:" + String(terminated.signal) : "ExitCode:" + String(terminated.exitCode)));
    } else if (waiting.reason && waiting.reason !== "PodInitializing") reason = "Init:" + String(waiting.reason);
    else reason = "Init:" + index + "/" + init.length;
    initializing = true;
    break;
  }
  if (!initializing || conditions.some((entry) => entry.type === "Initialized" && entry.status === "True")) {
    for (const entry of initStatuses.filter((item) => restartable.has(item.name))) recordRestart(entry);
    let running = false;
    let errorReason = "";
    for (const entry of [...statuses].reverse()) {
      recordRestart(entry);
      const state = object(entry.state);
      const waiting = object(state.waiting);
      const terminated = object(state.terminated);
      if (waiting.reason) reason = String(waiting.reason);
      else if (state.terminated !== undefined) {
        reason = String(terminated.reason || (terminated.signal ? "Signal:" + String(terminated.signal) : "ExitCode:" + String(terminated.exitCode ?? 0)));
        if (count(terminated.exitCode) !== 0) errorReason = reason;
      } else if (entry.ready === true && state.running !== undefined) {
        running = true;
        ready++;
      }
    }
    if (reason === "Completed") {
      if (running && conditions.some((entry) => entry.type === "Ready" && entry.status === "True")) reason = "Running";
      else if (errorReason) reason = errorReason;
      else if (running) reason = "NotReady";
    }
  } else {
    for (const entry of initStatuses) recordRestart(entry);
  }
  if (object(pod.metadata).deletionTimestamp && status.reason === "NodeLost") reason = "Unknown";
  else if (object(pod.metadata).deletionTimestamp && status.phase !== "Succeeded" && status.phase !== "Failed") reason = "Terminating";
  const restartText = String(restarts) + (restarts && lastRestart ? " (" + humanDuration(lastRestart) + " ago)" : "");
  const gates = entries(spec.readinessGates);
  const trueGates = gates.filter((gate) => conditions.some((entry) => entry.type === gate.conditionType && entry.status === "True")).length;
  const ip = entries(status.podIPs)[0]?.ip;
  return [object(pod.metadata).name, ready + "/" + (entries(spec.containers).length + restartable.size), reason, restartText, age,
    ip || "<none>", spec.nodeName || "<none>", status.nominatedNodeName || "<none>", gates.length ? trueGates + "/" + gates.length : "<none>"];
}

function builtinCells(resource: ResourceDefinition, value: Record<string, unknown>): { cells: unknown[]; conditions?: unknown[] } {
  const meta = object(value.metadata);
  const spec = object(value.spec);
  const status = object(value.status);
  const age = humanDuration(meta.creationTimestamp);
  const name = meta.name ?? "";
  switch (printerKey(resource)) {
    case "/Namespace": return { cells: [name, status.phase ?? "", age] };
    case "/ConfigMap": return { cells: [name, Object.keys(object(value.data)).length + Object.keys(object(value.binaryData)).length, age] };
    case "/Secret": return { cells: [name, value.type ?? "", Object.keys(object(value.data)).length, age] };
    case "/ServiceAccount": return { cells: [name, age] };
    case "apiextensions.k8s.io/CustomResourceDefinition": {
      const names = object(spec.names);
      const versions = entries(spec.versions).filter((version) => version.served === true)
        .map((version) => String(version.name ?? "") + (version.storage === true ? "(storage)" : "")).sort().join(",");
      const established = entries(status.conditions).some((condition) => condition.type === "Established" && condition.status === "True");
      const created = typeof meta.creationTimestamp === "string" ? new Date(meta.creationTimestamp).toISOString().replace(/\.\d{3}Z$/, "Z") : "0001-01-01T00:00:00Z";
      return { cells: [name, spec.scope ?? "", versions, created, spec.group ?? "", names.kind ?? "",
        Array.isArray(names.shortNames) ? names.shortNames.join(",") : "", established] };
    }
    case "/PersistentVolumeClaim": {
      const bound = typeof spec.volumeName === "string" && spec.volumeName !== "";
      return { cells: [name, meta.deletionTimestamp ? "Terminating" : status.phase ?? "", spec.volumeName ?? "",
        bound ? object(status.capacity).storage ?? "0" : "", bound ? accessModes(status.accessModes) : "",
        spec.storageClassName ?? object(meta.annotations)["volume.beta.kubernetes.io/storage-class"] ?? "",
        spec.volumeAttributesClassName ?? "<unset>", age, spec.volumeMode ?? "<unset>"] };
    }
    case "storage.k8s.io/StorageClass":
      return { cells: [name, spec.provisioner ?? value.provisioner ?? "", value.reclaimPolicy ?? "Delete",
        value.volumeBindingMode ?? "Immediate", value.allowVolumeExpansion ?? false, age] };
    case "networking.k8s.io/NetworkPolicy": return { cells: [name, selector(spec.podSelector), age] };
    case "rbac.authorization.k8s.io/RoleBinding":
    case "rbac.authorization.k8s.io/ClusterRoleBinding": {
      const ref = object(value.roleRef);
      const subjects = entries(value.subjects);
      const names = (kind: string) => subjects.filter((subject) => subject.kind === kind).map((subject) =>
        (kind === "ServiceAccount" ? String(subject.namespace ?? "") + "/" : "") + String(subject.name ?? "")).join(", ");
      return { cells: [name, String(ref.kind ?? "") + "/" + String(ref.name ?? ""), age, names("User"), names("Group"), names("ServiceAccount")] };
    }
    case "batch/Job": {
      const conditions = entries(status.conditions);
      const has = (type: string) => conditions.some((condition) => condition.type === type && condition.status === "True");
      const state = has("Complete") ? "Complete" : has("Failed") ? "Failed" : meta.deletionTimestamp ? "Terminating" :
        has("Suspended") ? "Suspended" : has("FailureTarget") ? "FailureTarget" : has("SuccessCriteriaMet") ? "SuccessCriteriaMet" : "Running";
      const completions = spec.completions !== undefined ? count(status.succeeded) + "/" + String(spec.completions) :
        count(status.succeeded) + (count(spec.parallelism) > 1 ? "/1 of " + String(spec.parallelism) : "/1");
      let duration = "";
      if (typeof status.startTime === "string") {
        if (typeof status.completionTime === "string") {
          const elapsed = Date.parse(status.completionTime) - Date.parse(status.startTime);
          if (Number.isFinite(elapsed)) duration = humanDuration(new Date(Date.now() - elapsed).toISOString());
        } else duration = humanDuration(status.startTime);
      }
      const [names, images] = containerCells(object(object(spec.template).spec));
      return { cells: [name, state, completions, duration, age, names, images, selector(spec.selector)] };
    }
    case "batch/CronJob": {
      const job = object(object(spec.jobTemplate).spec);
      const [names, images] = containerCells(object(object(job.template).spec));
      return { cells: [name, spec.schedule ?? "", spec.timeZone ?? "<none>",
        spec.suspend === undefined ? "<unset>" : spec.suspend === true ? "True" : "False",
        entries(status.active).length, status.lastScheduleTime ? humanDuration(status.lastScheduleTime) : "<none>",
        age, names, images, selector(job.selector)] };
    }
    case "/Pod": {
      const cells = podCells(value, age);
      const phase = status.phase;
      if (phase !== "Succeeded" && phase !== "Failed") return { cells };
      return { cells, conditions: [{ type: "Completed", status: "True", reason: phase,
        message: phase === "Succeeded" ? "The pod has completed successfully." : "The pod failed." }] };
    }
    case "/Node": {
      const ready = entries(status.conditions).find((entry) => entry.type === "Ready");
      let state = ready === undefined ? "Unknown" : ready.status === "True" ? "Ready" : "NotReady";
      if (spec.unschedulable === true) state += ",SchedulingDisabled";
      const roles = Object.keys(object(meta.labels)).filter((key) => key.startsWith("node-role.kubernetes.io/"))
        .map((key) => key.slice("node-role.kubernetes.io/".length)).filter(Boolean).sort();
      const legacyRole = object(meta.labels)["kubernetes.io/role"];
      if (typeof legacyRole === "string" && legacyRole && !roles.includes(legacyRole)) roles.push(legacyRole);
      roles.sort();
      const address = (type: string) => entries(status.addresses).find((entry) => entry.type === type)?.address ?? "<none>";
      const info = object(status.nodeInfo);
      const kernel = String(info.kernelVersion || "<unknown>") + (info.architecture ? " (" + String(info.architecture) + ")" : "");
      return { cells: [name, state, roles.join(",") || "<none>", age, info.kubeletVersion ?? "", address("InternalIP"),
        address("ExternalIP"), info.osImage || "<unknown>", kernel, info.containerRuntimeVersion || "<unknown>"] };
    }
    case "/Service": {
      const type = spec.type ?? "ClusterIP";
      const external = Array.isArray(spec.externalIPs) ? spec.externalIPs.map(String) : [];
      const ingress = entries(object(status.loadBalancer).ingress).map((entry) => entry.ip || entry.hostname).filter(Boolean).map(String);
      const externalIP = type === "ExternalName" ? spec.externalName ?? "" : type === "LoadBalancer"
        ? [...ingress, ...external].join(",") || "<pending>" : [...external].join(",") || "<none>";
      const ports = entries(spec.ports).map((port) => String(port.port ?? 0) +
        (count(port.nodePort) ? ":" + String(port.nodePort) : "") + "/" + String(port.protocol ?? "TCP")).join(",");
      return { cells: [name, type, (Array.isArray(spec.clusterIPs) ? spec.clusterIPs[0] : undefined) || "<none>",
        externalIP, ports || "<none>", age, labels(spec.selector)] };
    }
    case "apps/Deployment":
    case "apps/StatefulSet":
    case "apps/ReplicaSet":
    case "apps/DaemonSet": {
      const templateSpec = object(object(spec.template).spec);
      const [names, images] = containerCells(templateSpec);
      const match = selector(spec.selector);
      if (resource.kind === "Deployment") return { cells: [name, count(status.readyReplicas) + "/" + count(spec.replicas ?? 1),
        count(status.updatedReplicas), count(status.availableReplicas), age, names, images, match] };
      if (resource.kind === "StatefulSet") return { cells: [name, count(status.readyReplicas) + "/" + count(spec.replicas ?? 1), age, names, images] };
      if (resource.kind === "ReplicaSet") return { cells: [name, count(spec.replicas ?? 1), count(status.replicas), count(status.readyReplicas), age, names, images, match] };
      return { cells: [name, count(status.desiredNumberScheduled), count(status.currentNumberScheduled), count(status.numberReady),
        count(status.updatedNumberScheduled), count(status.numberAvailable), labels(templateSpec.nodeSelector), age, names, images, match] };
    }
    default: return { cells: [name, age] };
  }
}

function jsonPathValue(value: unknown, path: string): unknown {
  if (!path.startsWith(".")) return undefined;
  const tokens = [...path.matchAll(/\.((?:\\.|[^.[\]])+)|\[(?:(-?\d+)|(\*)|'([^']*)'|"([^"]*)")\]/g)];
  if (tokens.map((token) => token[0]).join("") !== path) return undefined;
  let current = value;
  for (const token of tokens) {
    if (token[3] === "*") {
      current = Array.isArray(current) ? current[0] : Object.values(object(current))[0];
      continue;
    }
    const key = (token[1] ?? token[2] ?? token[4] ?? token[5])!.replace(/\\(.)/g, "$1");
    if (key === "*") current = Array.isArray(current) ? current[0] : Object.values(object(current))[0];
    else if (Array.isArray(current)) {
      const index = Number(key);
      current = current[index < 0 ? current.length + index : index];
    }
    else if (isRecord(current) && Object.hasOwn(current, key)) current = current[key];
    else return undefined;
  }
  return current;
}

function customCell(value: unknown, column: Record<string, unknown>): unknown {
  const result = jsonPathValue(value, String(column.jsonPath ?? ""));
  if (result === undefined || result === null) return null;
  switch (column.type) {
    case "date": return typeof result === "string" ? humanDuration(result) : null;
    case "integer": return typeof result === "number" ? Math.trunc(result) : null;
    case "number": return typeof result === "number" ? result : null;
    case "boolean": return typeof result === "boolean" ? result : null;
    case "string": return typeof result === "string" ? result : JSON.stringify(result);
    default: return null;
  }
}

export function tableResponse(
  value: unknown, resource: ResourceDefinition, representation: ResponseRepresentation,
  includeObject: "Metadata" | "Object" | "None", noHeaders = false,
): unknown {
  if (!isRecord(value) || !isRecord(value.metadata) || (value.kind === "Status" && value.apiVersion === "v1") ||
      representation.version === undefined) return value;
  const custom = resource.customResourceDefinition !== undefined;
  const customColumns = resource.additionalPrinterColumns?.length ? resource.additionalPrinterColumns : [{
    name: "Age", type: "date", description: printers().ageDescription, jsonPath: ".metadata.creationTimestamp",
  }];
  const definitions = custom ? [printers().name, ...customColumns.map((column) => ({
    name: String(column.name ?? ""), type: String(column.type ?? "string"),
    description: String(column.description || "Custom resource definition column (in JSONPath format): " + String(column.jsonPath ?? "")),
    ...(typeof column.format === "string" && column.format ? { format: column.format } : {}),
    ...(typeof column.priority === "number" && column.priority ? { priority: column.priority } : {}),
  }))] : printers().columns[printerKey(resource)] ?? [];
  const isList = value.kind === (resource.listKind ?? resource.kind + "List") && Array.isArray(value.items);
  const items = isList ? (value.items as unknown[]).filter(isRecord) : [value];
  const rows = items.map((item) => {
    const result = custom ? { cells: [object(item.metadata).name ?? "", ...customColumns.map((column) => customCell(item, column))] } :
      builtinCells(resource, item);
    const row: Record<string, unknown> = { cells: result.cells };
    if ("conditions" in result && result.conditions !== undefined) row.conditions = result.conditions;
    if (includeObject === "Object") row.object = item;
    else if (includeObject === "Metadata") row.object = projectPartialMetadata(item, {
      format: "json", version: representation.version, kind: "PartialObjectMetadata",
    });
    else row.object = null;
    return row;
  });
  const metadata = isList ? structuredClone(value.metadata) :
    typeof value.metadata.resourceVersion === "string" ? { resourceVersion: value.metadata.resourceVersion } : {};
  return { apiVersion: "meta.k8s.io/" + representation.version, kind: "Table", metadata,
    columnDefinitions: noHeaders ? null : definitions.map((column) => ({
      name: column.name, type: column.type, format: column.format ?? "", description: column.description!, priority: column.priority ?? 0,
    })), rows };
}
