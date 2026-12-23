import { readFileSync } from "node:fs";
import { ApiError } from "./errors.js";
import { hpaToV2 } from "./hpa-version-conversion.js";
import { validateLabelSelector } from "./label-selector-validation.js";
import { projectPartialMetadata, type ResponseRepresentation } from "./partial-metadata.js";
import { quantityString } from "./quantity-string.js";
import type { ResourceDefinition } from "./resources.js";
import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";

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
  // Kinds whose upstream storage uses a printer from pkg/printers/internalversion (or its own convertor).
  columns: Record<string, Column[]>;
  // Kinds whose upstream storage uses rest.NewDefaultTableConvertor (Name and Created At).
  defaultConvertor: string[];
  defaultColumns: Column[];
}

let catalog: PrinterCatalog | undefined;
function printers(): PrinterCatalog {
  catalog ??= JSON.parse(readFileSync(new URL("../../upstream/v1.37/table-columns.json", import.meta.url), "utf8")) as PrinterCatalog;
  return catalog;
}

function printerKey(resource: ResourceDefinition): string {
  return resource.group + "/" + resource.kind;
}

function builtinColumns(resource: ResourceDefinition): Column[] | undefined {
  const key = printerKey(resource);
  return printers().columns[key] ?? (printers().defaultConvertor.includes(key) ? printers().defaultColumns : undefined);
}

export function supportsTableResponse(resource: ResourceDefinition): boolean {
  return resource.customResourceDefinition !== undefined || builtinColumns(resource) !== undefined;
}

export function tableIncludeObject(url: URL): "Metadata" | "Object" | "None" {
  const value = url.searchParams.get("includeObject") || "Metadata";
  if (value !== "Metadata" && value !== "Object" && value !== "None") {
    throw new ApiError("BadRequest", "unrecognized includeObject value: " + value);
  }
  return value;
}

const zeroTime = Date.parse("0001-01-01T00:00:00Z");

function timestamp(value: unknown): number | undefined {
  const time = typeof value === "string" ? Date.parse(value) : NaN;
  return Number.isFinite(time) && time !== zeroTime ? time : undefined;
}

// duration.HumanDuration from k8s.io/apimachinery.
function formatDuration(milliseconds: number): string {
  const seconds = Math.trunc(milliseconds / 1000);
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

// translateTimestampSince: "<unknown>" for a zero time, otherwise the elapsed time.
export function humanDuration(value: unknown, now = Date.now()): string {
  const time = timestamp(value);
  return time === undefined ? "<unknown>" : formatDuration(now - time);
}

// metav1.Time formatted with time.RFC3339 in UTC, as the default table convertor does.
function createdAt(value: unknown): string {
  const time = typeof value === "string" ? Date.parse(value) : NaN;
  return Number.isFinite(time) ? new Date(time).toISOString().replace(/\.\d{3}Z$/, "Z") : "0001-01-01T00:00:00Z";
}

type Fields = Record<string, unknown>;

function entries(value: unknown): Fields[] {
  return Array.isArray(value) ? value.filter(isRecord) : [];
}

function object(value: unknown): Fields {
  return isRecord(value) ? value : {};
}

function text(value: unknown): string {
  return typeof value === "string" ? value : "";
}

function count(value: unknown): number {
  return typeof value === "number" ? value : 0;
}

function present(value: unknown): boolean {
  return value !== undefined && value !== null;
}

function byteOrder(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

// strings.TrimSpace: unicode.IsSpace differs from String.prototype.trim on U+0085 and U+FEFF.
function trimSpace(value: string): string {
  return value.replace(/^[\t\n\v\f\r \u0085\u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]+|[\t\n\v\f\r \u0085\u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]+$/g, "");
}

// labels.FormatLabels.
function labels(value: unknown): string {
  const pairs = Object.entries(object(value)).sort(([a], [b]) => byteOrder(a, b));
  return pairs.length ? pairs.map(([key, entry]) => key + "=" + String(entry)).join(",") : "<none>";
}

// metav1.LabelSelectorAsSelector(...).String(), or undefined when the selector is invalid.
function selectorString(value: unknown): string | undefined {
  if (!isRecord(value)) return "";
  const invalid: StatusCause[] = [];
  validateLabelSelector(value, "selector", invalid);
  if (invalid.length > 0) return undefined;
  const requirements: Array<[string, string]> = Object.entries(object(value.matchLabels))
    .map(([key, entry]) => [key, key + "=" + String(entry)]);
  for (const expression of entries(value.matchExpressions)) {
    const key = text(expression.key);
    const values = Array.isArray(expression.values) ? [...expression.values].map(String).sort(byteOrder).join(",") : "";
    if (expression.operator === "In") requirements.push([key, key + " in (" + values + ")"]);
    else if (expression.operator === "NotIn") requirements.push([key, key + " notin (" + values + ")"]);
    else if (expression.operator === "Exists") requirements.push([key, key]);
    else requirements.push([key, "!" + key]);
  }
  return requirements.sort(([a], [b]) => byteOrder(a, b)).map(([, requirement]) => requirement).join(",");
}

// metav1.FormatLabelSelector.
function selector(value: unknown): string {
  const result = selectorString(value);
  return result === undefined ? "<error>" : result || "<none>";
}

// The generated protobuf String() of a *metav1.LabelSelector.
function goLabelSelector(value: Fields): string {
  const matchLabels = Object.entries(object(value.matchLabels)).sort(([a], [b]) => byteOrder(a, b))
    .map(([key, entry]) => key + ": " + String(entry) + ",").join("");
  const expressions = entries(value.matchExpressions).map((expression) => "LabelSelectorRequirement{Key:" + text(expression.key) +
    ",Operator:" + text(expression.operator) + ",Values:[" + (Array.isArray(expression.values) ? expression.values.map(String).join(" ") : "") + "],},").join("");
  return "&LabelSelector{MatchLabels:map[string]string{" + matchLabels + "},MatchExpressions:[]LabelSelectorRequirement{" + expressions + "},}";
}

function listWithMore(list: string[], more: boolean, total: number, max: number): string {
  const result = list.join(",");
  if (more) return result + " + " + (total - max) + " more...";
  return result || "<unset>";
}

function containerCells(spec: Fields): string[] {
  const containers = entries(spec.containers);
  return [containers.map((entry) => text(entry.name)).join(","), containers.map((entry) => text(entry.image)).join(",")];
}

function accessModes(value: unknown): string {
  const modes = Array.isArray(value) ? value : [];
  return [["ReadWriteOnce", "RWO"], ["ReadOnlyMany", "ROX"], ["ReadWriteMany", "RWX"], ["ReadWriteOncePod", "RWOP"]]
    .filter(([mode]) => modes.includes(mode)).map(([, label]) => label).join(",");
}

// sets.NewString of each ingress IP (or hostname), sorted and joined; server-side tables are always wide.
function loadBalancerStatus(value: unknown): string {
  const addresses = entries(object(value).ingress).map((entry) => text(entry.ip) || text(entry.hostname)).filter(Boolean);
  return [...new Set(addresses)].sort(byteOrder).join(",");
}

function findCondition(value: unknown, type: string): Fields | undefined {
  return entries(value).find((condition) => condition.type === type);
}

function intOrString(value: unknown): string {
  return typeof value === "number" ? String(value) : text(value);
}

interface PrintedRow {
  cells: unknown[];
  conditions?: unknown[];
}

interface PrintContext {
  resource: ResourceDefinition;
  list: boolean;
  defaultStorageClass: string;
}

type Printer = (value: Fields, meta: Fields, age: string, context: PrintContext) => unknown[] | PrintedRow;

function podCells(pod: Fields, age: string): unknown[] {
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
  const recordRestart = (entry: Fields): void => {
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

// printEvent prints core and events.k8s.io Events from the same internal type.
function eventCells(event: Fields, meta: Fields, context: PrintContext): unknown[] {
  const events = context.resource.group === "events.k8s.io";
  const field = (core: string, eventsV1: string): unknown => event[events ? eventsV1 : core];
  const firstTimestamp = field("firstTimestamp", "deprecatedFirstTimestamp");
  const first = humanDuration(timestamp(firstTimestamp) === undefined ? event.eventTime : firstTimestamp);
  const lastTimestamp = field("lastTimestamp", "deprecatedLastTimestamp");
  let last = timestamp(lastTimestamp) === undefined ? first : humanDuration(lastTimestamp);
  let total = count(field("count", "deprecatedCount"));
  if (isRecord(event.series)) {
    last = humanDuration(event.series.lastObservedTime);
    total = count(event.series.count);
  } else if (total === 0) total = 1;
  const involved = object(field("involvedObject", "regarding"));
  const kind = text(involved.kind).toLowerCase();
  const source = object(field("source", "deprecatedSource"));
  const component = text(source.component) || text(field("reportingComponent", "reportingController"));
  const instance = text(source.host) || text(event.reportingInstance);
  return [last, text(event.type), text(event.reason), text(involved.name) ? kind + "/" + text(involved.name) : kind,
    text(involved.fieldPath), instance ? component + ", " + instance : component, trimSpace(text(field("message", "note"))),
    first, total, text(meta.name)];
}

function joinHostPort(host: string, port: number): string {
  return (host.includes(":") ? "[" + host + "]" : host) + ":" + port;
}

function formatEndpoints(subsets: Fields[]): string {
  if (subsets.length === 0) return "<none>";
  const list: string[] = [];
  const max = 3;
  let more = false;
  let total = 0;
  const add = (addresses: Fields[], port: number | undefined): void => {
    total += addresses.length;
    for (const address of addresses) {
      if (list.length === max) {
        more = true;
        break;
      }
      list.push(port === undefined ? text(address.ip) : joinHostPort(text(address.ip), port));
    }
  };
  for (const subset of subsets) {
    const ports = entries(subset.ports);
    if (ports.length === 0) add(entries(subset.addresses), undefined);
    for (const port of ports) add(entries(subset.addresses), count(port.port));
  }
  return more ? list.join(",") + " + " + (total - max) + " more..." : list.join(",");
}

function firstThree(values: string[]): string {
  return listWithMore(values.slice(0, 3), values.length > 3, values.length, 3);
}

function formatHosts(rules: Fields[]): string {
  const list: string[] = [];
  let more = false;
  for (const rule of rules) {
    if (list.length === 3) more = true;
    if (!more && text(rule.host)) list.push(text(rule.host));
  }
  if (list.length === 0) return "*";
  return more ? list.join(",") + " + " + (rules.length - 3) + " more..." : list.join(",");
}

function quantityPointer(value: unknown): string {
  return present(value) ? quantityString(value) : "<nil>";
}

function percent(value: unknown): string | undefined {
  return typeof value === "number" ? value + "%" : undefined;
}

// formatHPAMetrics over autoscaling/v2 metric specs and statuses.
function formatHpaMetrics(specs: Fields[], statuses: Fields[]): string {
  if (specs.length === 0) return "<none>";
  const list = specs.map((spec, index) => {
    const status = statuses[index];
    const metric = (key: string): { target: Fields; current: Fields | undefined; name: string } => {
      const source = object(spec[key]);
      const reported = status !== undefined && isRecord(status[key]) ? object(status[key].current) : undefined;
      return { target: object(source.target), current: reported, name: text(source.name) };
    };
    switch (spec.type) {
      case "External":
      case "Object": {
        const { target, current } = metric(spec.type === "External" ? "external" : "object");
        if (present(target.averageValue)) {
          const value = current !== undefined && present(current.averageValue) ? quantityString(current.averageValue) : "<unknown>";
          return value + "/" + quantityString(target.averageValue) + " (avg)";
        }
        return (current === undefined ? "<unknown>" : quantityPointer(current.value)) + "/" + quantityPointer(target.value);
      }
      case "Pods": {
        const { target, current } = metric("pods");
        return (current === undefined ? "<unknown>" : quantityPointer(current.averageValue)) + "/" + quantityPointer(target.averageValue);
      }
      case "Resource":
      case "ContainerResource": {
        const { target, current, name } = metric(spec.type === "Resource" ? "resource" : "containerResource");
        if (present(target.averageValue)) {
          return name + ": " + (current === undefined ? "<unknown>" : quantityPointer(current.averageValue)) + "/" + quantityString(target.averageValue);
        }
        return name + ": " + ((current === undefined ? undefined : percent(current.averageUtilization)) ?? "<unknown>") +
          "/" + (percent(target.averageUtilization) ?? "<auto>");
      }
      default:
        return "<unknown type>";
    }
  });
  return list.length > 2 ? list.slice(0, 2).join(", ") + " + " + (list.length - 2) + " more..." : list.join(", ");
}

function paramRef(value: unknown): string {
  if (!isRecord(value)) return "<unset>";
  if (text(value.name)) return (text(value.namespace) || "*") + "/" + text(value.name);
  return isRecord(value.selector) ? goLabelSelector(value.selector) : "<unset>";
}

function paramKind(value: unknown): string {
  return isRecord(value) ? text(value.apiVersion) + "/" + text(value.kind) : "<unset>";
}

function resourceClaimState(meta: Fields, status: Fields): string {
  const deleted = present(meta.deletionTimestamp);
  const states = deleted ? ["deleted"] : [];
  if (!present(status.allocation)) {
    if (!deleted) states.push("pending");
  } else {
    states.push("allocated");
    if (entries(status.reservedFor).length > 0) states.push("reserved");
  }
  return states.join(",");
}

function resourcePoolStatusCells(value: Fields, meta: Fields): unknown[] {
  let state = "Pending";
  let pools = 0;
  let totals = ["-", "-", "-", "-", "-"];
  let completed = "<none>";
  if (isRecord(value.status)) {
    const status = value.status;
    let failed = false;
    for (const condition of entries(status.conditions)) {
      if (condition.type === "Complete" && condition.status === "True") {
        state = "Complete";
        completed = humanDuration(condition.lastTransitionTime);
        break;
      }
      if (condition.type === "Failed" && condition.status === "True") {
        state = "Failed";
        failed = true;
        break;
      }
    }
    pools = count(status.poolCount);
    const items = entries(status.pools);
    if (state === "Complete" && pools > items.length) state = "Complete (" + items.length + "/" + pools + " pools)";
    if (!failed) {
      const sum = (field: string): string => String(items.reduce((total, pool) => total + count(pool[field]), 0));
      totals = [sum("totalDevices"), sum("availableDevices"), sum("allocatedDevices"), sum("unavailableDevices"),
        String(items.filter((pool) => present(pool.validationError)).length)];
    }
  }
  return [text(meta.name), text(object(value.spec).driver), ...totals, pools, state, completed];
}

// resolveEvictionStatusConditions for lifecycle.k8s.io Evictions and EvictionRequests.
function evictionStatus(status: Fields): string {
  let result = count(status.observedGeneration) > 0 ? "Progressing" : "Pending";
  const failed = findCondition(status.conditions, "Failed");
  const evicted = findCondition(status.conditions, "TargetEvicted");
  if (failed?.status === "True") result = "Failed (" + text(failed.reason) + ")";
  if (evicted?.status === "True") result = "TargetEvicted (" + text(evicted.reason) + ")";
  return result;
}

function evictionTarget(spec: Fields): string[] {
  const pod = object(spec.target).pod;
  return isRecord(pod) ? [text(pod.name), "Pod"] : ["<unset>", "<unset>"];
}

function evictionCells(value: Fields, meta: Fields, age: string): unknown[] {
  const spec = object(value.spec);
  const status = object(value.status);
  const targets = entries(status.targetResponders);
  let handled = 0;
  let active: Fields | undefined;
  let processed: Fields | undefined;
  for (const responder of targets) {
    if (responder.state === "Canceled" || responder.state === "Interrupted" || responder.state === "Completed") {
      handled++;
      processed = responder;
    } else if (responder.state === "Active") {
      handled++;
      active = responder;
    }
  }
  active ??= processed;
  let expected = "<unknown>";
  let responderStatus = "<unset>";
  let heartbeat = "<unset>";
  let message = "<unset>";
  const responder = active === undefined ? undefined : entries(status.responders).find((entry) => entry.name === active.name);
  if (active !== undefined && responder !== undefined) {
    responderStatus = text(active.state);
    if (active.state === "Active") {
      if (present(responder.startTime)) {
        responderStatus = "Started (" + humanDuration(responder.startTime) + " ago)";
        if (present(responder.expectedCompletionTime)) {
          const finish = timestamp(responder.expectedCompletionTime);
          const remaining = (finish ?? zeroTime) - Date.now();
          expected = remaining > 0 ? "in " + formatDuration(remaining) : humanDuration(responder.expectedCompletionTime) + " ago";
        }
      }
    } else if (active.state === "Completed") {
      if (present(responder.completionTime)) responderStatus = "Completed (" + humanDuration(responder.completionTime) + " ago)";
      expected = "-";
    } else if (active.state === "Canceled" || active.state === "Interrupted") expected = "-";
    if (present(responder.heartbeatTime)) heartbeat = humanDuration(responder.heartbeatTime) + " ago";
    if (trimSpace(text(responder.message))) message = trimSpace(text(responder.message));
  }
  const requesters = entries(status.requesters);
  const current = requesters.filter((requester) => requester.intent !== "Withdrawn").map((requester) => text(requester.name)).sort(byteOrder);
  const requested = current.length > 0 ? listWithMore(current.slice(0, 1), current.length > 1, current.length, 1)
    : requesters.length > 0 ? "<withdrawn>" : "<none>";
  return [text(meta.name), ...evictionTarget(spec), evictionStatus(status),
    (active === undefined ? "<unset>" : text(active.name)) + " (" + handled + "/" + targets.length + ")",
    responderStatus, expected, requested, age, heartbeat, message];
}

function podGroupPolicy(spec: Fields): string {
  return isRecord(object(spec.schedulingPolicy).gang) ? "Gang" : "Basic";
}

function workloadName(spec: Fields): string {
  return isRecord(spec.workloadRef) ? text(spec.workloadRef.workloadName) : "<none>";
}

const printerFunctions: Record<string, Printer> = {
  "/Namespace": (value, meta, age) => [text(meta.name), text(object(value.status).phase), age],
  "/ConfigMap": (value, meta, age) => [text(meta.name), Object.keys(object(value.data)).length + Object.keys(object(value.binaryData)).length, age],
  "/Secret": (value, meta, age) => [text(meta.name), text(value.type), Object.keys(object(value.data)).length, age],
  "/ServiceAccount": (_value, meta, age) => [text(meta.name), age],
  "/Event": (value, meta, _age, context) => eventCells(value, meta, context),
  "events.k8s.io/Event": (value, meta, _age, context) => eventCells(value, meta, context),
  "/Endpoints": (value, meta, age) => [text(meta.name), formatEndpoints(entries(value.subsets)), age],
  "discovery.k8s.io/EndpointSlice": (value, meta, age) => [text(meta.name), text(value.addressType),
    firstThree(entries(value.ports).map((port) => typeof port.port === "number" ? String(port.port) : typeof port.name === "string" ? port.name : "*")),
    firstThree(entries(value.endpoints).flatMap((endpoint) => Array.isArray(endpoint.addresses) ? endpoint.addresses.map(String) : [])), age],
  "/PodTemplate": (value, meta) => {
    const template = object(value.template);
    return [text(meta.name), ...containerCells(object(template.spec)), labels(object(template.metadata).labels)];
  },
  "/ReplicationController": (value, meta, age) => {
    const spec = object(value.spec);
    const status = object(value.status);
    const template = object(spec.template);
    return [text(meta.name), count(spec.replicas ?? 1), count(status.replicas), count(status.readyReplicas), age,
      ...containerCells(object(template.spec)), labels(spec.selector)];
  },
  "/ResourceQuota": (value, meta, age) => {
    const status = object(value.status);
    const hard = object(status.hard);
    const used = object(status.used);
    const requests: string[] = [];
    const limits: string[] = [];
    for (const resource of Object.keys(hard).sort(byteOrder)) {
      (resource.startsWith("limits.") ? limits : requests).push(resource + ": " + quantityString(used[resource]) + "/" + quantityString(hard[resource]));
    }
    return [text(meta.name), requests.join(", "), limits.join(", "), age];
  },
  "/ComponentStatus": (value, meta) => {
    const healthy = findCondition(value.conditions, "Healthy");
    return [text(meta.name), healthy === undefined ? "Unknown" : healthy.status === "True" ? "Healthy" : "Unhealthy",
      text(healthy?.message), text(healthy?.error)];
  },
  "/PersistentVolume": (value, meta, age) => {
    const spec = object(value.spec);
    const status = object(value.status);
    const claim = isRecord(spec.claimRef) ? text(spec.claimRef.namespace) + "/" + text(spec.claimRef.name) : "";
    const annotations = object(meta.annotations);
    const storageClass = Object.hasOwn(annotations, "volume.beta.kubernetes.io/storage-class")
      ? text(annotations["volume.beta.kubernetes.io/storage-class"]) : text(spec.storageClassName);
    return [text(meta.name), quantityString(object(spec.capacity).storage), accessModes(spec.accessModes), text(spec.persistentVolumeReclaimPolicy),
      present(meta.deletionTimestamp) ? "Terminating" : text(status.phase), claim, storageClass,
      typeof spec.volumeAttributesClassName === "string" ? spec.volumeAttributesClassName : "<unset>", text(status.reason), age,
      typeof spec.volumeMode === "string" ? spec.volumeMode : "<unset>"];
  },
  "/PersistentVolumeClaim": (value, meta, age) => {
    const spec = object(value.spec);
    const status = object(value.status);
    const bound = text(spec.volumeName) !== "";
    const annotations = object(meta.annotations);
    const storageClass = Object.hasOwn(annotations, "volume.beta.kubernetes.io/storage-class")
      ? text(annotations["volume.beta.kubernetes.io/storage-class"]) : text(spec.storageClassName);
    return [text(meta.name), present(meta.deletionTimestamp) ? "Terminating" : text(status.phase), text(spec.volumeName),
      bound ? quantityString(object(status.capacity).storage) : "", bound ? accessModes(status.accessModes) : "", storageClass,
      typeof spec.volumeAttributesClassName === "string" ? spec.volumeAttributesClassName : "<unset>", age,
      typeof spec.volumeMode === "string" ? spec.volumeMode : "<unset>"];
  },
  "/Pod": (value, _meta, age) => {
    const cells = podCells(value, age);
    const phase = object(value.status).phase;
    if (phase !== "Succeeded" && phase !== "Failed") return { cells };
    return { cells, conditions: [{ type: "Completed", status: "True", reason: phase,
      message: phase === "Succeeded" ? "The pod has completed successfully." : "The pod failed." }] };
  },
  "/Node": (value, meta, age) => {
    const spec = object(value.spec);
    const status = object(value.status);
    const ready = entries(status.conditions).findLast((entry) => entry.type === "Ready");
    let state = ready === undefined ? "Unknown" : ready.status === "True" ? "Ready" : "NotReady";
    if (spec.unschedulable === true) state += ",SchedulingDisabled";
    const roles = new Set<string>();
    for (const [key, entry] of Object.entries(object(meta.labels))) {
      if (key.startsWith("node-role.kubernetes.io/")) {
        if (key.length > "node-role.kubernetes.io/".length) roles.add(key.slice("node-role.kubernetes.io/".length));
      } else if (key === "kubernetes.io/role" && text(entry)) roles.add(text(entry));
    }
    const address = (type: string) => text(entries(status.addresses).find((entry) => entry.type === type)?.address) || "<none>";
    const info = object(status.nodeInfo);
    const kernel = (text(info.kernelVersion) || "<unknown>") + (text(info.architecture) ? " (" + text(info.architecture) + ")" : "");
    return [text(meta.name), state, [...roles].sort(byteOrder).join(",") || "<none>", age, text(info.kubeletVersion), address("InternalIP"),
      address("ExternalIP"), text(info.osImage) || "<unknown>", kernel, text(info.containerRuntimeVersion) || "<unknown>"];
  },
  "/Service": (value, meta, age) => {
    const spec = object(value.spec);
    const type = spec.type ?? "ClusterIP";
    const external = Array.isArray(spec.externalIPs) ? spec.externalIPs.map(String) : [];
    let externalIP = "<unknown>";
    if (type === "ClusterIP" || type === "NodePort") externalIP = external.join(",") || "<none>";
    else if (type === "ExternalName") externalIP = text(spec.externalName);
    else if (type === "LoadBalancer") {
      const balancers = loadBalancerStatus(object(value.status).loadBalancer);
      externalIP = external.length ? [...(balancers ? balancers.split(",") : []), ...external].join(",") : balancers || "<pending>";
    }
    const ports = entries(spec.ports).map((port) => String(port.port ?? 0) +
      (count(port.nodePort) > 0 ? ":" + String(port.nodePort) : "") + "/" + String(port.protocol ?? "TCP")).join(",");
    return [text(meta.name), type, (Array.isArray(spec.clusterIPs) ? spec.clusterIPs[0] : undefined) || "<none>",
      externalIP, ports || "<none>", age, labels(spec.selector)];
  },
  "admissionregistration.k8s.io/MutatingWebhookConfiguration": (value, meta, age) => [text(meta.name), entries(value.webhooks).length, age],
  "admissionregistration.k8s.io/ValidatingWebhookConfiguration": (value, meta, age) => [text(meta.name), entries(value.webhooks).length, age],
  "admissionregistration.k8s.io/ValidatingAdmissionPolicy": (value, meta, age) => {
    const spec = object(value.spec);
    return [text(meta.name), entries(spec.validations).length, paramKind(spec.paramKind), age];
  },
  "admissionregistration.k8s.io/MutatingAdmissionPolicy": (value, meta, age) => {
    const spec = object(value.spec);
    return [text(meta.name), entries(spec.mutations).length, paramKind(spec.paramKind), age];
  },
  "admissionregistration.k8s.io/ValidatingAdmissionPolicyBinding": (value, meta, age) =>
    [text(meta.name), text(object(value.spec).policyName), paramRef(object(value.spec).paramRef), age],
  "admissionregistration.k8s.io/MutatingAdmissionPolicyBinding": (value, meta, age) =>
    [text(meta.name), text(object(value.spec).policyName), paramRef(object(value.spec).paramRef), age],
  "apiextensions.k8s.io/CustomResourceDefinition": (value, meta) => {
    const spec = object(value.spec);
    const names = object(spec.names);
    const versions = entries(spec.versions).filter((version) => version.served === true)
      .map((version) => text(version.name) + (version.storage === true ? "(storage)" : "")).sort().join(",");
    const established = entries(object(value.status).conditions).some((condition) => condition.type === "Established" && condition.status === "True");
    return [text(meta.name), spec.scope ?? "", versions, createdAt(meta.creationTimestamp), spec.group ?? "", names.kind ?? "",
      Array.isArray(names.shortNames) ? names.shortNames.join(",") : "", established];
  },
  "apiregistration.k8s.io/APIService": (value, meta, age) => {
    const service = object(value.spec).service;
    const available = findCondition(object(value.status).conditions, "Available");
    let status = "Unknown";
    if (available !== undefined) {
      status = available.status === "True" || !text(available.reason) ? text(available.status) : text(available.status) + " (" + text(available.reason) + ")";
    }
    return [text(meta.name), isRecord(service) ? text(service.namespace) + "/" + text(service.name) : "Local", status, age];
  },
  "apps/ControllerRevision": (value, meta, age) => {
    const owner = entries(meta.ownerReferences).find((reference) => reference.controller === true);
    let controller = "<none>";
    if (owner !== undefined) {
      const apiVersion = text(owner.apiVersion);
      const group = apiVersion.includes("/") ? apiVersion.slice(0, apiVersion.indexOf("/")) : "";
      const groupKind = text(owner.kind) + (group ? "." + group : "");
      controller = groupKind ? groupKind.toLowerCase() + "/" + text(owner.name) : text(owner.name);
    }
    return [text(meta.name), controller, count(value.revision), age];
  },
  "autoscaling/HorizontalPodAutoscaler": (value, meta, age, context) => {
    const hpa = context.resource.version === "v1" ? hpaToV2(value as KubernetesObject) : value;
    const spec = object(hpa.spec);
    const target = object(spec.scaleTargetRef);
    return [text(meta.name), text(target.kind) + "/" + text(target.name),
      formatHpaMetrics(entries(spec.metrics), entries(object(hpa.status).currentMetrics)),
      typeof spec.minReplicas === "number" ? String(spec.minReplicas) : "<unset>", count(spec.maxReplicas),
      count(object(hpa.status).currentReplicas), age];
  },
  "certificates.k8s.io/CertificateSigningRequest": (value, meta, age) => {
    const spec = object(value.spec);
    const status = object(value.status);
    const types = new Set(entries(status.conditions).map((condition) => condition.type));
    let state = types.has("Denied") ? "Denied" : types.has("Approved") ? "Approved" : "Pending";
    if (types.has("Failed")) state += ",Failed";
    if (text(status.certificate)) state += ",Issued";
    return [text(meta.name), age, text(spec.signerName) || "<none>", text(spec.username),
      typeof spec.expirationSeconds === "number" ? formatDuration(spec.expirationSeconds * 1000) : "<none>", state];
  },
  "certificates.k8s.io/ClusterTrustBundle": (value, meta) => [text(meta.name), text(object(value.spec).signerName) || "<none>"],
  "certificates.k8s.io/PodCertificateRequest": (value, meta) => {
    const spec = object(value.spec);
    let state = "Pending";
    for (const condition of entries(object(value.status).conditions)) {
      if (condition.type === "Issued" || condition.type === "Denied" || condition.type === "Failed") state = condition.type;
    }
    return [text(meta.name), text(spec.podName), text(spec.serviceAccountName), text(spec.nodeName), text(spec.signerName), state,
      labels(spec.unverifiedUserAnnotations)];
  },
  "coordination.k8s.io/Lease": (value, meta, age) => [text(meta.name), text(object(value.spec).holderIdentity), age],
  "coordination.k8s.io/LeaseCandidate": (value, meta, age) => {
    const spec = object(value.spec);
    return [text(meta.name), text(spec.leaseName), text(spec.binaryVersion), text(spec.emulationVersion), age];
  },
  "flowcontrol.apiserver.k8s.io/FlowSchema": (value, meta, age) => {
    const spec = object(value.spec);
    const dangling = findCondition(object(value.status).conditions, "Dangling");
    return [text(meta.name), text(object(spec.priorityLevelConfiguration).name), count(spec.matchingPrecedence),
      isRecord(spec.distinguisherMethod) ? text(spec.distinguisherMethod.type) : "<none>", age,
      dangling === undefined ? "?" : text(dangling.status)];
  },
  "flowcontrol.apiserver.k8s.io/PriorityLevelConfiguration": (value, meta, age) => {
    const spec = object(value.spec);
    const cells: unknown[] = ["<none>", "<none>", "<none>", "<none>"];
    if (isRecord(spec.limited)) {
      cells[0] = count(spec.limited.nominalConcurrencyShares);
      const queuing = object(spec.limited.limitResponse).queuing;
      if (isRecord(queuing)) cells.splice(1, 3, count(queuing.queues), count(queuing.handSize), count(queuing.queueLengthLimit));
    }
    return [text(meta.name), text(spec.type), ...cells, age];
  },
  "internal.apiserver.k8s.io/StorageVersion": (value, meta, age) => {
    const status = object(value.status);
    return [text(meta.name), typeof status.commonEncodingVersion === "string" ? status.commonEncodingVersion : "<unset>",
      firstThree(entries(status.storageVersions).map((version) => text(version.apiServerID) + "=" + text(version.encodingVersion))), age];
  },
  "lifecycle.k8s.io/EvictionRequest": (value, meta, age) => {
    const spec = object(value.spec);
    return [text(meta.name), ...evictionTarget(spec), evictionStatus(object(value.status)), text(spec.requester), text(spec.intent), age];
  },
  "lifecycle.k8s.io/Eviction": (value, meta, age) => evictionCells(value, meta, age),
  "networking.k8s.io/Ingress": (value, meta, age) => {
    const spec = object(value.spec);
    return [text(meta.name), typeof spec.ingressClassName === "string" ? spec.ingressClassName : "<none>", formatHosts(entries(spec.rules)),
      loadBalancerStatus(object(value.status).loadBalancer), entries(spec.tls).length ? "80, 443" : "80", age];
  },
  "networking.k8s.io/IngressClass": (value, meta, age) => {
    const spec = object(value.spec);
    const parameters = spec.parameters;
    const name = text(meta.name) + (object(meta.annotations)["ingressclass.kubernetes.io/is-default-class"] === "true" ? " (default)" : "");
    return [name, text(spec.controller), isRecord(parameters) ? text(parameters.kind) +
      (typeof parameters.apiGroup === "string" ? "." + parameters.apiGroup : "") + "/" + text(parameters.name) : "<none>", age];
  },
  "networking.k8s.io/IPAddress": (value, meta, age) => {
    const parent = object(value.spec).parentRef;
    let reference = "<none>";
    if (isRecord(parent)) {
      reference = (text(parent.resource) + (text(parent.group) ? "." + text(parent.group) : "")).toLowerCase() +
        (text(parent.namespace) ? "/" + text(parent.namespace) : "") + "/" + text(parent.name);
    }
    return [text(meta.name), reference, age];
  },
  "networking.k8s.io/NetworkPolicy": (value, meta, age) => [text(meta.name), selector(object(value.spec).podSelector), age],
  "networking.k8s.io/ServiceCIDR": (value, meta, age) => {
    const cidrs = object(value.spec).cidrs;
    return [text(meta.name), Array.isArray(cidrs) ? cidrs.map(String).join(",") : "", age];
  },
  "node.k8s.io/RuntimeClass": (value, meta, age) => [text(meta.name), text(value.handler), age],
  "policy/PodDisruptionBudget": (value, meta, age) => {
    const spec = object(value.spec);
    return [text(meta.name), present(spec.minAvailable) ? intOrString(spec.minAvailable) : "N/A",
      present(spec.maxUnavailable) ? intOrString(spec.maxUnavailable) : "N/A", count(object(value.status).disruptionsAllowed), age];
  },
  "resource.k8s.io/DeviceClass": (_value, meta, age) => [text(meta.name), age],
  "resource.k8s.io/DeviceTaintRule": (value, meta, age) => {
    const taint = object(object(value.spec).taint);
    return [text(meta.name), text(taint.key), text(taint.value), text(taint.effect),
      present(taint.timeAdded) ? humanDuration(taint.timeAdded) : "", age];
  },
  "resource.k8s.io/ResourceClaim": (value, meta, age) => [text(meta.name), resourceClaimState(meta, object(value.status)), age],
  "resource.k8s.io/ResourceClaimTemplate": (_value, meta, age) => [text(meta.name), age],
  "resource.k8s.io/ResourcePoolStatusRequest": (value, meta) => resourcePoolStatusCells(value, meta),
  "resource.k8s.io/ResourceSlice": (value, meta, age) => {
    const spec = object(value.spec);
    return [text(meta.name), text(spec.nodeName), text(spec.driver), text(object(spec.pool).name), age];
  },
  "scheduling.k8s.io/CompositePodGroup": (value, meta, age) => {
    const spec = object(value.spec);
    return [text(meta.name), podGroupPolicy(spec), workloadName(spec), age];
  },
  "scheduling.k8s.io/PodGroup": (value, meta, age) => {
    const spec = object(value.spec);
    const conditions = new Map(entries(object(value.status).conditions).map((condition) => [condition.type, condition]));
    let status = "Pending";
    const scheduled = conditions.get("PodGroupInitiallyScheduled");
    if (scheduled !== undefined) status = scheduled.status === "True" ? "Scheduled" : "Unschedulable";
    const disruption = conditions.get("DisruptionTarget");
    if (disruption !== undefined) status = text(disruption.reason);
    return [text(meta.name), podGroupPolicy(spec), workloadName(spec), status, age];
  },
  "scheduling.k8s.io/PriorityClass": (value, meta, age) => [text(meta.name), count(value.value), value.globalDefault === true, age,
    text(value.preemptionPolicy)],
  "scheduling.k8s.io/Workload": (_value, meta, age) => [text(meta.name), age],
  "storage.k8s.io/CSIDriver": (value, meta, age) => {
    const spec = object(value.spec);
    const modes = Array.isArray(spec.volumeLifecycleModes) ? spec.volumeLifecycleModes.map(String).join(",") : "";
    // Empty lists do not survive the protobuf round trip through storage, so they print as unset.
    const tokens = entries(spec.tokenRequests);
    return [text(meta.name), spec.attachRequired !== false, spec.podInfoOnMount === true, spec.storageCapacity === true,
      tokens.length ? tokens.map((token) => text(token.audience)).join(",") : "<unset>", spec.requiresRepublish === true,
      modes || "<none>", age];
  },
  "storage.k8s.io/CSINode": (value, meta, age) => [text(meta.name), entries(object(value.spec).drivers).length, age],
  "storage.k8s.io/StorageClass": (value, meta, age, context) => [
    text(meta.name) + (context.defaultStorageClass !== "" && meta.name === context.defaultStorageClass ? " (default)" : ""),
    text(value.provisioner), text(value.reclaimPolicy) || "Delete",
    text(value.volumeBindingMode) || "Immediate", value.allowVolumeExpansion === true, age],
  "storage.k8s.io/VolumeAttachment": (value, meta, age) => {
    const spec = object(value.spec);
    return [text(meta.name), text(spec.attacher), text(object(spec.source).persistentVolumeName), text(spec.nodeName),
      object(value.status).attached === true, age];
  },
  "storage.k8s.io/VolumeAttributesClass": (value, meta, age) => [text(meta.name), text(value.driverName), age],
  "storagemigration.k8s.io/StorageVersionMigration": (value, meta) => {
    const resource = object(object(value.spec).resource);
    let status = "Unknown";
    for (const condition of entries(object(value.status).conditions)) {
      if (condition.status === "True" && (condition.type === "Running" || condition.type === "Failed" || condition.type === "Succeeded")) {
        status = condition.type;
      }
    }
    return [text(meta.name), text(resource.resource) + (text(resource.group) ? "." + text(resource.group) : ""), status];
  },
  "rbac.authorization.k8s.io/RoleBinding": roleBindingCells,
  "rbac.authorization.k8s.io/ClusterRoleBinding": roleBindingCells,
  "batch/Job": (value, meta, age) => {
    const spec = object(value.spec);
    const status = object(value.status);
    const conditions = entries(status.conditions);
    const has = (type: string) => conditions.some((condition) => condition.type === type && condition.status === "True");
    const state = has("Complete") ? "Complete" : has("Failed") ? "Failed" : present(meta.deletionTimestamp) ? "Terminating" :
      has("Suspended") ? "Suspended" : has("FailureTarget") ? "FailureTarget" : has("SuccessCriteriaMet") ? "SuccessCriteriaMet" : "Running";
    const completions = present(spec.completions) ? count(status.succeeded) + "/" + String(spec.completions) :
      count(status.succeeded) + (count(spec.parallelism) > 1 ? "/1 of " + String(spec.parallelism) : "/1");
    let duration = "";
    if (present(status.startTime)) {
      duration = present(status.completionTime)
        ? formatDuration((timestamp(status.completionTime) ?? zeroTime) - (timestamp(status.startTime) ?? zeroTime))
        : humanDuration(status.startTime);
    }
    return [text(meta.name), state, completions, duration, age, ...containerCells(object(object(spec.template).spec)), selector(spec.selector)];
  },
  "batch/CronJob": (value, meta, age) => {
    const spec = object(value.spec);
    const status = object(value.status);
    const job = object(object(spec.jobTemplate).spec);
    return [text(meta.name), text(spec.schedule), typeof spec.timeZone === "string" ? spec.timeZone : "<none>",
      typeof spec.suspend !== "boolean" ? "<unset>" : spec.suspend ? "True" : "False",
      entries(status.active).length, present(status.lastScheduleTime) ? humanDuration(status.lastScheduleTime) : "<none>",
      age, ...containerCells(object(object(job.template).spec)), selector(job.selector)];
  },
  "apps/Deployment": (value, meta, age) => {
    const spec = object(value.spec);
    const status = object(value.status);
    return [text(meta.name), count(status.readyReplicas) + "/" + count(spec.replicas ?? 1), count(status.updatedReplicas),
      count(status.availableReplicas), age, ...containerCells(object(object(spec.template).spec)), selectorString(spec.selector) ?? "<invalid>"];
  },
  "apps/StatefulSet": (value, meta, age) => {
    const spec = object(value.spec);
    return [text(meta.name), count(object(value.status).readyReplicas) + "/" + count(spec.replicas ?? 1), age,
      ...containerCells(object(object(spec.template).spec))];
  },
  "apps/ReplicaSet": (value, meta, age) => {
    const spec = object(value.spec);
    const status = object(value.status);
    return [text(meta.name), count(spec.replicas ?? 1), count(status.replicas), count(status.readyReplicas), age,
      ...containerCells(object(object(spec.template).spec)), selector(spec.selector)];
  },
  "apps/DaemonSet": (value, meta, age) => {
    const spec = object(value.spec);
    const status = object(value.status);
    const template = object(object(spec.template).spec);
    return [text(meta.name), count(status.desiredNumberScheduled), count(status.currentNumberScheduled), count(status.numberReady),
      count(status.updatedNumberScheduled), count(status.numberAvailable), labels(template.nodeSelector), age,
      ...containerCells(template), selector(spec.selector)];
  },
};

function roleBindingCells(value: Fields, meta: Fields, age: string): unknown[] {
  const ref = object(value.roleRef);
  const subjects = entries(value.subjects);
  const names = (kind: string) => subjects.filter((subject) => subject.kind === kind).map((subject) =>
    (kind === "ServiceAccount" ? text(subject.namespace) + "/" : "") + text(subject.name)).join(", ");
  return [text(meta.name), text(ref.kind) + "/" + text(ref.name), age, names("User"), names("Group"), names("ServiceAccount")];
}

// getEffectiveDefaultStorageClass: the newest default-annotated class, then the alphabetically first name.
function effectiveDefaultStorageClass(items: Fields[]): string {
  let selected: { name: string; created: number } | undefined;
  for (const item of items) {
    const meta = object(item.metadata);
    const annotations = object(meta.annotations);
    if (annotations["storageclass.kubernetes.io/is-default-class"] !== "true" &&
        annotations["storageclass.beta.kubernetes.io/is-default-class"] !== "true") continue;
    const candidate = { name: text(meta.name), created: timestamp(meta.creationTimestamp) ?? zeroTime };
    if (selected === undefined || candidate.created > selected.created ||
        candidate.created === selected.created && candidate.name < selected.name) selected = candidate;
  }
  return selected?.name ?? "";
}

function builtinRows(resource: ResourceDefinition, items: Fields[], list: boolean): Array<{ item: Fields; row: PrintedRow }> {
  const key = printerKey(resource);
  const ordered = list && key === "flowcontrol.apiserver.k8s.io/FlowSchema" ? [...items].sort((a, b) => {
    const left = count(object(a.spec).matchingPrecedence);
    const right = count(object(b.spec).matchingPrecedence);
    return left !== right ? left - right : byteOrder(text(object(a.metadata).name), text(object(b.metadata).name));
  }) : items;
  const context: PrintContext = { resource, list,
    defaultStorageClass: list && key === "storage.k8s.io/StorageClass" ? effectiveDefaultStorageClass(items) : "" };
  // Kinds without a printer use rest.NewDefaultTableConvertor: the name and the RFC 3339 creation time.
  const printer = printerFunctions[key] ?? ((_value: Fields, meta: Fields) => [text(meta.name), createdAt(meta.creationTimestamp)]);
  return ordered.map((item) => {
    const meta = object(item.metadata);
    const result = printer(item, meta, humanDuration(meta.creationTimestamp), context);
    return { item, row: Array.isArray(result) ? { cells: result } : result };
  });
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
  }))] : builtinColumns(resource) ?? printers().defaultColumns;
  const isList = value.kind === (resource.listKind ?? resource.kind + "List") && Array.isArray(value.items);
  const items = isList ? (value.items as unknown[]).filter(isRecord) : [value];
  const printed = custom ? items.map((item) => ({ item, row: {
    cells: [object(item.metadata).name ?? "", ...customColumns.map((column) => customCell(item, column))],
  } as PrintedRow })) : builtinRows(resource, items, isList);
  const rows = printed.map(({ item, row: result }) => {
    const row: Record<string, unknown> = { cells: result.cells };
    if (result.conditions !== undefined) row.conditions = result.conditions;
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
