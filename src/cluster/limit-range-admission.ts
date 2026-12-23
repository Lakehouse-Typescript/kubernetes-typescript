import { AdmissionReadBatch } from "./admission-read-batch.js";
import { record } from "../api/json.js";
import { ApiError } from "../api/errors.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject, StatusCause } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";
import { formatExactResourceQuantity, parseQuantityRatio, parseResourceQuantity, resourceQuantityScale } from "../scheduler/quantities.js";

type RecordValue = Record<string, unknown>;


function limitRangesResource(registry: ResourceRegistry): ResourceDefinition | undefined {
  return registry.getByPlural("limitranges");
}

function quantityText(value: unknown, resource?: string): string {
  if (typeof value === "bigint" && resource !== undefined) {
    const scale = resource === "cpu" ? resourceQuantityScale / 1_000n : resourceQuantityScale;
    return formatExactResourceQuantity(value * scale);
  }
  return typeof value === "string" || typeof value === "number" ? String(value) : "<invalid>";
}

function addResourceMaps(target: Map<string, bigint>, source: Map<string, bigint>): void {
  for (const [resource, amount] of source) target.set(resource, (target.get(resource) ?? 0n) + amount);
}

function maxResourceMaps(target: Map<string, bigint>, source: Map<string, bigint>): void {
  for (const [resource, amount] of source) {
    if (amount > (target.get(resource) ?? 0n)) target.set(resource, amount);
  }
}

function containerResources(container: unknown, field: "requests" | "limits"): Map<string, bigint> {
  const values = record(record(record(container)?.resources)?.[field]) ?? {};
  const result = new Map<string, bigint>();
  for (const [resource, value] of Object.entries(values)) {
    const amount = parseResourceQuantity(value, resource);
    if (amount !== undefined) result.set(resource, amount);
  }
  return result;
}

function podResources(pod: KubernetesObject, field: "requests" | "limits"): Map<string, bigint> {
  const spec = record(pod.spec) ?? {};
  const aggregate = new Map<string, bigint>();
  for (const container of Array.isArray(spec.containers) ? spec.containers : []) {
    addResourceMaps(aggregate, containerResources(container, field));
  }
  const restartableInit = new Map<string, bigint>();
  const initMaximum = new Map<string, bigint>();
  for (const container of Array.isArray(spec.initContainers) ? spec.initContainers : []) {
    const values = containerResources(container, field);
    const containerSpec = record(container);
    let initValues: Map<string, bigint>;
    if (containerSpec?.restartPolicy === "Always") {
      addResourceMaps(aggregate, values);
      addResourceMaps(restartableInit, values);
      initValues = new Map(restartableInit);
    } else {
      initValues = new Map(restartableInit);
      addResourceMaps(initValues, values);
    }
    maxResourceMaps(initMaximum, initValues);
  }
  maxResourceMaps(aggregate, initMaximum);
  const podLevel = record(record(spec.resources)?.[field]);
  if (podLevel !== undefined) {
    for (const [resource, value] of Object.entries(podLevel)) {
      if (resource !== "cpu" && resource !== "memory") continue;
      const amount = parseResourceQuantity(value, resource);
      if (amount !== undefined) aggregate.set(resource, amount);
    }
  }
  return aggregate;
}

function pathForResourceList(base: string, resource: string): string {
  return `${base}.${resource}`;
}

function resourceValue(value: unknown, resource: string): bigint | undefined {
  return typeof value === "bigint" ? value : parseResourceQuantity(value, resource);
}

function validateConstraintSet(
  causes: StatusCause[],
  limitType: string,
  resource: string,
  minimum: unknown,
  maximum: unknown,
  ratio: unknown,
  requests: RecordValue,
  limits: RecordValue,
  requestPath: string,
  limitPath: string,
): void {
  if (minimum !== undefined) {
    const min = parseResourceQuantity(minimum, resource);
    const requestValue = resourceValue(requests[resource], resource);
    const limitValue = resourceValue(limits[resource], resource);
    if (requests[resource] === undefined) {
      causes.push({ reason: "FieldValueForbidden", message: `minimum ${resource} usage per ${limitType} is ${quantityText(minimum)}. No request is specified`, field: pathForResourceList(requestPath, resource) });
    } else if (min !== undefined && requestValue !== undefined && requestValue < min) {
      causes.push({ reason: "FieldValueForbidden", message: `minimum ${resource} usage per ${limitType} is ${quantityText(minimum)}, but request is ${quantityText(requests[resource], resource)}`, field: pathForResourceList(requestPath, resource) });
    }
    if (limits[resource] !== undefined && min !== undefined && limitValue !== undefined && limitValue < min) {
      causes.push({ reason: "FieldValueForbidden", message: `minimum ${resource} usage per ${limitType} is ${quantityText(minimum)}, but limit is ${quantityText(limits[resource], resource)}`, field: pathForResourceList(limitPath, resource) });
    }
  }
  if (maximum !== undefined) {
    const max = parseResourceQuantity(maximum, resource);
    const requestValue = resourceValue(requests[resource], resource);
    const limitValue = resourceValue(limits[resource], resource);
    if (limits[resource] === undefined) {
      causes.push({ reason: "FieldValueForbidden", message: `maximum ${resource} usage per ${limitType} is ${quantityText(maximum)}. No limit is specified`, field: pathForResourceList(limitPath, resource) });
    } else if (max !== undefined && limitValue !== undefined && limitValue > max) {
      causes.push({ reason: "FieldValueForbidden", message: `maximum ${resource} usage per ${limitType} is ${quantityText(maximum)}, but limit is ${quantityText(limits[resource], resource)}`, field: pathForResourceList(limitPath, resource) });
    }
    if (requests[resource] !== undefined && max !== undefined && requestValue !== undefined && requestValue > max) {
      causes.push({ reason: "FieldValueForbidden", message: `maximum ${resource} usage per ${limitType} is ${quantityText(maximum)}, but request is ${quantityText(requests[resource], resource)}`, field: pathForResourceList(requestPath, resource) });
    }
  }
  if (ratio !== undefined) {
    const maxRatio = parseQuantityRatio(ratio);
    const requestValue = resourceValue(requests[resource], resource);
    const limitValue = resourceValue(limits[resource], resource);
    if (requests[resource] === undefined || requestValue === undefined || requestValue === 0n) {
      causes.push({ reason: "FieldValueForbidden", message: `${resource} max limit to request ratio per ${limitType} is ${quantityText(ratio)}, but no request is specified or request is 0`, field: pathForResourceList(requestPath, resource) });
    } else if (limits[resource] === undefined || limitValue === undefined || limitValue === 0n) {
      causes.push({ reason: "FieldValueForbidden", message: `${resource} max limit to request ratio per ${limitType} is ${quantityText(ratio)}, but no limit is specified or limit is 0`, field: pathForResourceList(limitPath, resource) });
    } else if (
      maxRatio !== undefined &&
      limitValue * maxRatio.denominator > requestValue * maxRatio.numerator
    ) {
      const observed = Number(limitValue) / Number(requestValue);
      causes.push({ reason: "FieldValueForbidden", message: `${resource} max limit to request ratio per ${limitType} is ${quantityText(ratio)}, but provided ratio is ${observed}`, field: pathForResourceList(limitPath, resource) });
    }
  }
}

function resourceMap(item: RecordValue, field: string): RecordValue {
  return record(item[field]) ?? {};
}

function appendLimitRangeCauses(
  causes: StatusCause[],
  item: RecordValue,
  kind: string,
  object: KubernetesObject,
): void {
  const limitType = typeof item.type === "string" ? item.type : "";
  if (limitType === "Container") {
    const spec = record(object.spec) ?? {};
    const containerGroups = [
      { field: "containers", values: Array.isArray(spec.containers) ? spec.containers : [] },
      { field: "initContainers", values: Array.isArray(spec.initContainers) ? spec.initContainers : [] },
    ];
    for (const group of containerGroups) {
      group.values.forEach((container, index) => {
        const resources = record(record(container)?.resources) ?? {};
        const requests = record(resources.requests) ?? {};
        const limits = record(resources.limits) ?? {};
        const requestPath = `spec.${group.field}[${index}].resources.requests`;
        const limitPath = `spec.${group.field}[${index}].resources.limits`;
        const names = new Set([
          ...Object.keys(resourceMap(item, "min")),
          ...Object.keys(resourceMap(item, "max")),
          ...Object.keys(resourceMap(item, "maxLimitRequestRatio")),
        ]);
        for (const resource of names) {
          validateConstraintSet(
            causes,
            limitType,
            resource,
            resourceMap(item, "min")[resource],
            resourceMap(item, "max")[resource],
            resourceMap(item, "maxLimitRequestRatio")[resource],
            requests,
            limits,
            requestPath,
            limitPath,
          );
        }
      });
    }
    return;
  }

  if (limitType === "Pod" && kind === "Pod") {
    const requests = Object.fromEntries(podResources(object, "requests"));
    const limits = Object.fromEntries(podResources(object, "limits"));
    const names = new Set([
      ...Object.keys(resourceMap(item, "min")),
      ...Object.keys(resourceMap(item, "max")),
      ...Object.keys(resourceMap(item, "maxLimitRequestRatio")),
    ]);
    for (const resource of names) {
      validateConstraintSet(
        causes,
        limitType,
        resource,
        resourceMap(item, "min")[resource],
        resourceMap(item, "max")[resource],
        resourceMap(item, "maxLimitRequestRatio")[resource],
        requests,
        limits,
        "spec.resources.requests",
        "spec.resources.limits",
      );
    }
    return;
  }

  if (limitType === "PersistentVolumeClaim" && kind === "PersistentVolumeClaim") {
    const requests = record(record(record(object.spec)?.resources)?.requests) ?? {};
    const names = new Set([...Object.keys(resourceMap(item, "min")), ...Object.keys(resourceMap(item, "max"))]);
    for (const resource of names) {
      const min = resourceMap(item, "min")[resource];
      const max = resourceMap(item, "max")[resource];
      const requested = requests[resource];
      const requestedValue = parseResourceQuantity(requested, resource);
      const minimumValue = parseResourceQuantity(min, resource);
      const maximumValue = parseResourceQuantity(max, resource);
      const field = `spec.resources.requests.${resource}`;
      if (min !== undefined) {
        if (requested === undefined) {
          causes.push({ reason: "FieldValueForbidden", message: `minimum ${resource} usage per ${limitType} is ${quantityText(min)}. No request is specified`, field });
        } else if (minimumValue !== undefined && requestedValue !== undefined && requestedValue < minimumValue) {
          causes.push({ reason: "FieldValueForbidden", message: `minimum ${resource} usage per ${limitType} is ${quantityText(min)}, but request is ${quantityText(requested)}`, field });
        }
      }
      if (max !== undefined) {
        if (requested === undefined) {
          causes.push({ reason: "FieldValueForbidden", message: `maximum ${resource} usage per ${limitType} is ${quantityText(max)}. No request is specified`, field });
        } else if (maximumValue !== undefined && requestedValue !== undefined && requestedValue > maximumValue) {
          causes.push({ reason: "FieldValueForbidden", message: `maximum ${resource} usage per ${limitType} is ${quantityText(max)}, but request is ${quantityText(requested)}`, field });
        }
      }
    }
  }
}

export class LimitRangeAdmission {
  private readonly reads = new AdmissionReadBatch<KubernetesObject[]>();

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
  ) {}

  // Container resources only change through the resize subresource after creation.
  async mutateForUpdate(
    resource: ResourceDefinition,
    object: KubernetesObject,
    previous: KubernetesObject,
    subresource?: string,
  ): Promise<void> {
    if (subresource !== "resize" || previous.metadata.deletionTimestamp !== undefined) return;
    const annotations = object.metadata.annotations;
    await this.mutateForCreate(resource, { ...object, metadata: { ...object.metadata, annotations: { ...annotations } } });
  }

  async mutateForCreate(resource: ResourceDefinition, object: KubernetesObject): Promise<void> {
    if (resource.kind !== "Pod") return;
    const namespace = object.metadata.namespace;
    const rangesResource = limitRangesResource(this.registry);
    if (typeof namespace !== "string" || namespace === "" || rangesResource === undefined) return;
    const ranges = await this.reads.read(namespace, async () => (await this.store.list(rangesResource, namespace)).items);
    const spec = record(object.spec);
    if (spec === undefined) return;
    const containers = [
      ...(Array.isArray(spec.containers) ? spec.containers : []),
      ...(Array.isArray(spec.initContainers) ? spec.initContainers : []),
    ];
    const annotations: string[] = [];
    for (const limitRange of ranges) {
      const rangeSpec = record(limitRange.spec) ?? {};
      const items = Array.isArray(rangeSpec.limits) ? rangeSpec.limits : [];
      const defaults: RecordValue = { requests: {}, limits: {} };
      for (const rawItem of items) {
        const item = record(rawItem);
        if (item?.type !== "Container") continue;
        Object.assign(defaults.requests as RecordValue, resourceMap(item, "defaultRequest"));
        Object.assign(defaults.limits as RecordValue, resourceMap(item, "default"));
      }
      const defaultRequests = defaults.requests as RecordValue;
      const defaultLimits = defaults.limits as RecordValue;
      for (const container of containers) {
        const containerRecord = record(container);
        if (containerRecord === undefined) continue;
        const resources = record(containerRecord.resources) ?? {};
        const requests = record(resources.requests) ?? {};
        const limits = record(resources.limits) ?? {};
        const requestChanges: string[] = [];
        const limitChanges: string[] = [];
        for (const [resourceName, value] of Object.entries(defaultLimits)) {
          if (Object.hasOwn(limits, resourceName)) continue;
          limits[resourceName] = structuredClone(value);
          limitChanges.push(resourceName);
        }
        for (const [resourceName, value] of Object.entries(defaultRequests)) {
          if (Object.hasOwn(requests, resourceName)) continue;
          requests[resourceName] = structuredClone(value);
          requestChanges.push(resourceName);
        }
        const containerName = typeof containerRecord.name === "string" ? containerRecord.name : "";
        const prefix = (Array.isArray(spec.initContainers) ? spec.initContainers : []).includes(container)
          ? `init container ${containerName}`
          : `container ${containerName}`;
        if (requestChanges.length > 0) {
          annotations.push(`${requestChanges.sort().join(", ")} request for ${prefix}`);
        }
        if (limitChanges.length > 0) {
          annotations.push(`${limitChanges.sort().join(", ")} limit for ${prefix}`);
        }
        if (Object.keys(requests).length > 0) resources.requests = requests;
        if (Object.keys(limits).length > 0) resources.limits = limits;
        if (Object.keys(resources).length > 0) containerRecord.resources = resources;
      }
    }
    if (annotations.length > 0) {
      object.metadata.annotations ??= {};
      object.metadata.annotations["kubernetes.io/limit-ranger"] = `LimitRanger plugin set: ${annotations.join("; ")}`;
    }
  }

  async validateWrite(
    resource: ResourceDefinition,
    object: KubernetesObject,
    previous: KubernetesObject | undefined,
    operation: "create" | "update",
    subresource?: string,
  ): Promise<void> {
    if (resource.kind !== "Pod" && resource.kind !== "PersistentVolumeClaim") return;
    if (operation === "update" && resource.kind === "Pod" && subresource !== "resize") return;
    if (previous?.metadata.deletionTimestamp !== undefined) return;
    const namespace = object.metadata.namespace;
    const rangesResource = limitRangesResource(this.registry);
    if (typeof namespace !== "string" || namespace === "" || rangesResource === undefined) return;
    const ranges = await this.reads.read(namespace, async () => (await this.store.list(rangesResource, namespace)).items);
    const causes: StatusCause[] = [];
    for (const limitRange of ranges) {
      const rangeSpec = record(limitRange.spec) ?? {};
      const items = Array.isArray(rangeSpec.limits) ? rangeSpec.limits : [];
      for (const rawItem of items) {
        const item = record(rawItem);
        if (item === undefined) continue;
        appendLimitRangeCauses(causes, item, resource.kind, object);
      }
    }
    if (causes.length === 0) return;
    const name = typeof object.metadata.name === "string" ? object.metadata.name : undefined;
    const message = causes.map((cause) => cause.message).filter((value): value is string => value !== undefined).join("; ");
    throw new ApiError("Forbidden", message, { name, kind: resource.kind, causes });
  }
}
