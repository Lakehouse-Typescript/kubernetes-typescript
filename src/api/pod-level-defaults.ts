import { parseQuantityRatio, type QuantityRatio } from "../scheduler/quantities.js";
import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";
import type { ResourceDefinition } from "./resources.js";

type Quantity = QuantityRatio & { binary: boolean };
type Quantities = Map<string, Quantity>;

function supported(name: string): boolean {
  return name === "cpu" || name === "memory" || name.startsWith("hugepages-");
}

function gcd(a: bigint, b: bigint): bigint {
  while (b !== 0n) [a, b] = [b, a % b];
  return a;
}

function add(a: Quantity, b: Quantity): Quantity {
  const numerator = a.numerator * b.denominator + b.numerator * a.denominator;
  const denominator = a.denominator * b.denominator;
  const divisor = gcd(numerator, denominator);
  return { numerator: numerator / divisor, denominator: denominator / divisor, binary: a.binary };
}

function greater(a: Quantity, b: Quantity): boolean {
  return a.numerator * b.denominator > b.numerator * a.denominator;
}

function combine(target: Quantities, source: Quantities, maximum = false): void {
  for (const [name, value] of source) {
    const old = target.get(name);
    if (old === undefined) target.set(name, value);
    else if (maximum) { if (greater(value, old)) target.set(name, value); }
    else target.set(name, add(old, value));
  }
}

function containerQuantities(container: unknown, field: "requests" | "limits"): Quantities {
  const result: Quantities = new Map();
  const resources = isRecord(container) && isRecord(container.resources) ? container.resources : undefined;
  const values = isRecord(resources?.[field]) ? resources[field] : undefined;
  for (const [name, raw] of Object.entries(values ?? {})) {
    const quantity = parseQuantityRatio(raw);
    if (supported(name) && quantity) result.set(name, { ...quantity, binary: typeof raw === "string" && /[KMGTPE]i$/.test(raw) });
  }
  return result;
}

function aggregate(spec: Record<string, unknown>, field: "requests" | "limits"): Quantities {
  const regular: Quantities = new Map(), sidecars: Quantities = new Map(), initMax: Quantities = new Map();
  for (const container of Array.isArray(spec.containers) ? spec.containers : []) combine(regular, containerQuantities(container, field));
  for (const container of Array.isArray(spec.initContainers) ? spec.initContainers : []) {
    const values = containerQuantities(container, field);
    if (isRecord(container) && container.restartPolicy === "Always") {
      combine(sidecars, values);
      combine(initMax, sidecars, true);
    } else {
      const stage = new Map(sidecars);
      combine(stage, values);
      combine(initMax, stage, true);
    }
  }
  combine(regular, sidecars);
  combine(regular, initMax, true);
  return regular;
}

function format(quantity: Quantity): string {
  const { numerator, denominator } = quantity;
  if (quantity.binary && numerator % denominator === 0n) {
    const integer = numerator / denominator;
    for (const [suffix, factor] of [["Ei", 1n << 60n], ["Pi", 1n << 50n], ["Ti", 1n << 40n],
      ["Gi", 1n << 30n], ["Mi", 1n << 20n], ["Ki", 1n << 10n]] as const) {
      if (integer !== 0n && integer % factor === 0n) return `${integer / factor}${suffix}`;
    }
  }
  for (const [suffix, factor] of [["E", 10n ** 18n], ["P", 10n ** 15n], ["T", 10n ** 12n],
    ["G", 10n ** 9n], ["M", 10n ** 6n], ["k", 1000n], ["", 1n]] as const) {
    if (numerator !== 0n && numerator % (denominator * factor) === 0n) return `${numerator / (denominator * factor)}${suffix}`;
  }
  for (const [suffix, factor] of [["m", 1000n], ["u", 1_000_000n], ["n", 1_000_000_000n]] as const) {
    if (numerator * factor % denominator === 0n) return `${numerator * factor / denominator}${suffix}`;
  }
  return `${(numerator * 1_000_000_000n + denominator - 1n) / denominator}n`;
}

export function podLevelDefaultsEnabled(resource: ResourceDefinition): boolean {
  return resource.podLevelResources !== false;
}

export function fixedPodLevelDefaults(resource: ResourceDefinition): boolean {
  return resource.podLevelResourcesFixDefaulting ?? resource.schemaVersion !== "1.36";
}

export function defaultPodLevelResources(pod: KubernetesObject, fixed: boolean): void {
  const spec = isRecord(pod.spec) ? pod.spec : undefined;
  const resources = isRecord(spec?.resources) ? spec.resources : undefined;
  if (!spec || !resources) return;
  const requests = isRecord(resources.requests) ? resources.requests : {};
  const limits = isRecord(resources.limits) ? resources.limits : {};
  if (!Object.keys(requests).length && !Object.keys(limits).length) return;
  const containerLimits = aggregate(spec, "limits");
  for (const [name, value] of containerLimits) {
    if (name.startsWith("hugepages-") && !Object.hasOwn(requests, name) && !Object.hasOwn(limits, name)) limits[name] = format(value);
  }
  if (fixed || Object.keys(limits).length) {
    for (const [name, value] of aggregate(spec, "requests")) {
      if ((name === "cpu" || name === "memory") && !Object.hasOwn(requests, name)) requests[name] = format(value);
    }
    for (const [name, value] of Object.entries(limits)) if (supported(name) && !Object.hasOwn(requests, name)) requests[name] = structuredClone(value);
  }
  if (fixed) {
    const containers = [...(Array.isArray(spec.containers) ? spec.containers : []), ...(Array.isArray(spec.initContainers) ? spec.initContainers : [])];
    for (const [name, request] of Object.entries(requests)) {
      if (!supported(name) || Object.hasOwn(limits, name) || !containers.length ||
        !containers.every((container) => isRecord(container) && isRecord(container.resources) &&
          isRecord(container.resources.limits) && Object.hasOwn(container.resources.limits, name))) continue;
      const aggregateLimit = containerLimits.get(name), requested = parseQuantityRatio(request);
      if (!aggregateLimit || !requested) continue;
      limits[name] = greater({ ...requested, binary: typeof request === "string" && /[KMGTPE]i$/.test(request) }, aggregateLimit)
        ? structuredClone(request) : format(aggregateLimit);
    }
  }
  if (Object.keys(requests).length) resources.requests = requests;
  if (Object.keys(limits).length) resources.limits = limits;
}

export function podLevelResourceCauses(pod: KubernetesObject): StatusCause[] {
  const spec = isRecord(pod.spec) ? pod.spec : undefined;
  const resources = isRecord(spec?.resources) ? spec.resources : undefined;
  if (!spec || !resources) return [];
  const causes: StatusCause[] = [];
  const addCause = (reason: string, message: string, field: string): void => { causes.push({ reason, message, field }); };
  if (isRecord(spec.os) && spec.os.name === "windows") {
    addCause("FieldValueForbidden", "may not be set for a windows pod", "spec.resources");
    return causes;
  }
  if (resources.claims != null) addCause("FieldValueForbidden", "claims may not be set for resources at pod-level", "spec.resources.claims");
  const requests = isRecord(resources.requests) ? resources.requests : {};
  const limits = isRecord(resources.limits) ? resources.limits : {};
  const hasCompute = [requests, limits].some((values) => Object.hasOwn(values, "cpu") || Object.hasOwn(values, "memory"));
  for (const [field, values] of [["requests", requests], ["limits", limits]] as const) {
    for (const [name, raw] of Object.entries(values)) {
      const path = `spec.resources.${field}[${name}]`;
      const quantity = parseQuantityRatio(raw);
      if (!supported(name)) { addCause("FieldValueNotSupported", "must be cpu, memory, or a hugepages resource", path); continue; }
      if (!quantity) { addCause("FieldValueInvalid", "must be a non-negative resource quantity", path); continue; }
      if (name.startsWith("hugepages-")) {
        const page = parseQuantityRatio(name.slice("hugepages-".length));
        if (!page || page.numerator === 0n || quantity.numerator * page.denominator % (quantity.denominator * page.numerator) !== 0n) {
          addCause("FieldValueInvalid", "must be a multiple of the page size", path);
        }
        if (!hasCompute) addCause("FieldValueForbidden", "hugepages require cpu or memory", "spec.resources");
      }
      if (field !== "requests") continue;
      const limit = parseQuantityRatio(limits[name]);
      if (limit && (quantity.numerator * limit.denominator > limit.numerator * quantity.denominator ||
        (name.startsWith("hugepages-") && quantity.numerator * limit.denominator !== limit.numerator * quantity.denominator))) {
        addCause("FieldValueInvalid", name.startsWith("hugepages-") ? "must equal the limit" : "must be less than or equal to the limit", path);
      } else if (name.startsWith("hugepages-") && !Object.hasOwn(limits, name)) {
        addCause("FieldValueRequired", "limit must be set for non-overcommittable resources", `spec.resources.limits[${name}]`);
      }
    }
  }
  for (const [name, total] of aggregate(spec, "requests")) {
    const request = parseQuantityRatio(requests[name]);
    if (request && greater(total, { ...request, binary: false })) {
      addCause("FieldValueInvalid", "must be greater than or equal to aggregate container requests", `spec.resources.requests[${name}]`);
    }
  }
  for (const [name, total] of aggregate(spec, "limits")) {
    const limit = parseQuantityRatio(limits[name]);
    if (name.startsWith("hugepages-") && limit && greater(total, { ...limit, binary: false })) {
      addCause("FieldValueInvalid", "must be greater than or equal to aggregate container limits", `spec.resources.limits[${name}]`);
    }
  }
  for (const [index, container] of (Array.isArray(spec.containers) ? spec.containers : []).entries()) {
    for (const [name, limit] of containerQuantities(container, "limits")) {
      const podLimit = parseQuantityRatio(limits[name]);
      if (podLimit && greater(limit, { ...podLimit, binary: false })) {
        addCause("FieldValueInvalid", "must be less than or equal to the pod limit", `spec.containers[${index}].resources.limits[${name}]`);
      }
    }
  }
  return causes;
}
