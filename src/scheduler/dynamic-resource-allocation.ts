import { getLabel } from "../api/label-selector-validation.js";
import { record } from "../api/json.js";
import { randomUUID } from "node:crypto";
import type { ParseResult } from "@marcbachmann/cel-js";
import { kubernetesCELEnvironment } from "../server/kubernetes-cel-environment.js";
import { parseKubernetesExpression } from "../server/kubernetes-cel-expression.js";
import { ApiError } from "../api/errors.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore, StoreTransactionOperation } from "../storage/object-store.js";
import { KubernetesSemver } from "../api/kubernetes-semver.js";
import { KubernetesQuantity } from "../server/kubernetes-quantity-cel.js";
import { selectorInteger } from "./node-scoring.js";
import { parseQuantityRatio, parseResourceQuantity } from "./quantities.js";

type RecordValue = Record<string, unknown>;

interface CounterQuantity {
  numerator: bigint;
  denominator: bigint;
}

interface DeviceCounterConsumption {
  counterSet: string;
  counters: Map<string, CounterQuantity>;
}

// Amounts by counterKey or capacityKey.
type AmountUsage = Map<string, CounterQuantity>;

interface AllocatableDeviceCapacity {
  value: CounterQuantity;
  requestPolicy?: RecordValue;
}

// Bounds the search per node, because the choice between many equal devices grows exponentially.
const maxAllocationSteps = 100_000;
// AllocationResultsMaxSize and ResourceClaimReservedForMaxSize of the API.
const maxAllocationResults = 32;
const maxReservations = 256;
const bindingTimeoutSeconds = 600;

// Where the devices of a slice can be used. Neither field is set for all nodes.
interface DevicePlacement {
  nodeName?: string;
  nodeSelector?: unknown;
}

const deviceCelEnvironment = kubernetesCELEnvironment();
const deviceCelExpressions = new Map<string, ParseResult>();

interface AllocatableDevice {
  id: string;
  driver: string;
  pool: string;
  name: string;
  object: RecordValue;
  placement: DevicePlacement;
  // Position in the order in which devices are tried.
  order: number;
  selectorResults: Map<string, boolean>;
  celObject?: RecordValue;
  taints: RecordValue[];
  consumesCounters: DeviceCounterConsumption[];
  capacities: Map<string, AllocatableDeviceCapacity>;
}

export interface DynamicResourceAllocationState {
  claimsByKey: Map<string, KubernetesObject>;
  deviceClassesByName: Map<string, KubernetesObject>;
  deviceClassesByExtendedResourceName: Map<string, KubernetesObject>;
  devices: AllocatableDevice[];
  devicesById: Map<string, AllocatableDevice>;
  // Pools that are being updated or are invalid. "All" cannot be answered while one covers the node.
  incompletePools: DevicePlacement[];
  sharedCountersByPool: Map<string, Map<string, Map<string, CounterQuantity>>>;
}

export interface DynamicResourceClaimPlan {
  claim: KubernetesObject;
  allocation?: RecordValue;
  nodeName: string;
  generatedExtendedResourceClaim?: true;
  requestMappings?: RecordValue[];
}


function array(value: unknown): unknown[] {
  return Array.isArray(value) ? value : [];
}

function objectName(object: KubernetesObject): string | undefined {
  return typeof object.metadata.name === "string" ? object.metadata.name : undefined;
}

function objectNamespace(object: KubernetesObject): string {
  return typeof object.metadata.namespace === "string" ? object.metadata.namespace : "default";
}

function objectKey(namespace: string, name: string): string {
  return namespace + "/" + name;
}

function greatestCommonDivisor(left: bigint, right: bigint): bigint {
  let a = left < 0n ? -left : left;
  let b = right < 0n ? -right : right;
  while (b !== 0n) [a, b] = [b, a % b];
  return a === 0n ? 1n : a;
}

function normalizeCounterQuantity(numerator: bigint, denominator: bigint): CounterQuantity {
  const divisor = greatestCommonDivisor(numerator, denominator);
  return { numerator: numerator / divisor, denominator: denominator / divisor };
}

function counterQuantity(value: unknown): CounterQuantity | undefined {
  if (typeof value !== "string" && typeof value !== "number") return undefined;
  const ratio = parseQuantityRatio(value);
  if (ratio === undefined) return undefined;
  return normalizeCounterQuantity(ratio.numerator, ratio.denominator);
}

function addCounterQuantities(left: CounterQuantity | undefined, right: CounterQuantity): CounterQuantity {
  if (left === undefined) return right;
  return normalizeCounterQuantity(
    left.numerator * right.denominator + right.numerator * left.denominator,
    left.denominator * right.denominator,
  );
}

function counterQuantityExceeds(left: CounterQuantity, right: CounterQuantity): boolean {
  return left.numerator * right.denominator > right.numerator * left.denominator;
}

function compareCounterQuantities(left: CounterQuantity, right: CounterQuantity): number {
  const difference = left.numerator * right.denominator - right.numerator * left.denominator;
  return difference < 0n ? -1 : difference > 0n ? 1 : 0;
}

function subtractCounterQuantities(left: CounterQuantity, right: CounterQuantity): CounterQuantity {
  return normalizeCounterQuantity(
    left.numerator * right.denominator - right.numerator * left.denominator,
    left.denominator * right.denominator,
  );
}

function multiplyCounterQuantity(value: CounterQuantity, multiplier: bigint): CounterQuantity {
  return normalizeCounterQuantity(value.numerator * multiplier, value.denominator);
}

function ceilCounterQuantityRatio(value: CounterQuantity, divisor: CounterQuantity): bigint | undefined {
  if (divisor.numerator <= 0n) return undefined;
  const numerator = value.numerator * divisor.denominator;
  const denominator = value.denominator * divisor.numerator;
  if (numerator <= 0n) return 0n;
  return (numerator + denominator - 1n) / denominator;
}

function counterQuantityString(value: CounterQuantity): string | undefined {
  const negative = value.numerator < 0n;
  let denominator = value.denominator;
  let twos = 0;
  let fives = 0;
  while (denominator % 2n === 0n) {
    denominator /= 2n;
    twos++;
  }
  while (denominator % 5n === 0n) {
    denominator /= 5n;
    fives++;
  }
  if (denominator !== 1n) return undefined;
  const scale = Math.max(twos, fives);
  const scaled = (negative ? -value.numerator : value.numerator) * (10n ** BigInt(scale)) / value.denominator;
  const digits = scaled.toString().padStart(scale + 1, "0");
  if (scale === 0) return (negative ? "-" : "") + digits;
  const whole = digits.slice(0, -scale);
  const fraction = digits.slice(-scale).replace(/0+$/, "");
  return (negative ? "-" : "") + whole + (fraction.length === 0 ? "" : "." + fraction);
}

const implicitDeviceClassResourcePrefix = "deviceclass.resource.kubernetes.io/";
const claimProtectionFinalizer = "resource.kubernetes.io/delete-protection";
const extendedResourceClaimAnnotation = "resource.kubernetes.io/extended-resource-claim";

function isDraExtendedResourceName(name: string): boolean {
  if (name.startsWith(implicitDeviceClassResourcePrefix)) {
    return name.length > implicitDeviceClassResourcePrefix.length;
  }
  const separator = name.indexOf("/");
  if (separator <= 0 || separator === name.length - 1) return false;
  const domain = name.slice(0, separator);
  return domain !== "kubernetes.io" && !domain.endsWith(".kubernetes.io");
}

function stringMap(value: unknown): Record<string, string> {
  const source = record(value) ?? {};
  return Object.fromEntries(Object.entries(source).filter((entry): entry is [string, string] =>
    typeof entry[1] === "string"));
}

function labelsFor(object: KubernetesObject): Record<string, string> {
  return stringMap(object.metadata.labels);
}

function selectorExpressionMatches(rawExpression: unknown, values: Record<string, string>): boolean {
  const expression = record(rawExpression);
  if (expression === undefined || typeof expression.key !== "string" || typeof expression.operator !== "string") return false;
  const actual = getLabel(values, expression.key);
  const expected = array(expression.values).filter((value): value is string => typeof value === "string");
  switch (expression.operator) {
    case "In": return actual !== undefined && expected.includes(actual);
    case "NotIn": return actual === undefined || !expected.includes(actual);
    case "Exists": return actual !== undefined;
    case "DoesNotExist": return actual === undefined;
    case "Gt":
    case "Lt": {
      const left = selectorInteger(actual), right = expected.length === 1 ? selectorInteger(expected[0]) : undefined;
      return left !== undefined && right !== undefined && (expression.operator === "Gt" ? left > right : left < right);
    }
    default: return false;
  }
}

function nodeSelectorTermMatches(rawTerm: unknown, node: KubernetesObject): boolean {
  const term = record(rawTerm);
  if (term === undefined) return false;
  const expressions = array(term.matchExpressions);
  const fields = array(term.matchFields);
  if (expressions.length === 0 && fields.length === 0) return false;
  const labels = labelsFor(node);
  const name = objectName(node);
  return expressions.every((expression) => selectorExpressionMatches(expression, labels)) &&
    fields.every((rawField) => {
      const field = record(rawField);
      if (field?.key !== "metadata.name" || name === undefined) return false;
      return selectorExpressionMatches({ ...field, key: "metadata.name" }, { "metadata.name": name });
    });
}

function nodeSelectorMatches(selector: unknown, node: KubernetesObject): boolean {
  if (selector === undefined || selector === null) return true;
  const terms = record(selector)?.nodeSelectorTerms;
  return Array.isArray(terms) && terms.some((term) => nodeSelectorTermMatches(term, node));
}

function celExpression(expression: string): ParseResult {
  let parsed = deviceCelExpressions.get(expression);
  if (parsed !== undefined) {
    deviceCelExpressions.delete(expression);
    deviceCelExpressions.set(expression, parsed);
    return parsed;
  }
  if (expression.length > 8_192) throw new Error("device selector exceeds the expression size limit");
  parsed = parseKubernetesExpression(deviceCelEnvironment, expression);
  deviceCelExpressions.set(expression, parsed);
  if (deviceCelExpressions.size > 512) {
    const oldest = deviceCelExpressions.keys().next().value;
    if (oldest !== undefined) deviceCelExpressions.delete(oldest);
  }
  return parsed;
}

function parsed<T>(value: T | undefined, kind: string): T {
  if (value === undefined) throw new Error("invalid device " + kind);
  return value;
}

function attributeValue(raw: unknown): unknown {
  const attribute = record(raw) ?? {};
  const semver = (value: unknown): unknown =>
    parsed(typeof value === "string" ? KubernetesSemver.parse(value) : undefined, "version");
  const integer = (value: unknown): unknown => typeof value === "number" ? BigInt(value) : value;
  if (attribute.string !== undefined) return attribute.string;
  if (attribute.int !== undefined) return integer(attribute.int);
  if (attribute.bool !== undefined) return attribute.bool;
  if (attribute.version !== undefined) return semver(attribute.version);
  if (Array.isArray(attribute.strings)) return attribute.strings;
  if (Array.isArray(attribute.ints)) return attribute.ints.map(integer);
  if (Array.isArray(attribute.bools)) return attribute.bools;
  if (Array.isArray(attribute.versions)) return attribute.versions.map(semver);
  throw new Error("unsupported device attribute");
}

function capacityValue(raw: unknown): unknown {
  const value = record(raw)?.value;
  return parsed(KubernetesQuantity.parse(typeof value === "number" ? String(value) : typeof value === "string" ? value : ""), "capacity");
}

// Names without a domain belong to the driver. An unknown domain gives an empty
// map, so an expression can test for its attributes.
function qualifiedValues(value: unknown, driver: string, convert: (raw: unknown) => unknown): Map<string, Map<string, unknown>> {
  const result = new Map<string, Map<string, unknown>>();
  for (const [qualifiedName, raw] of Object.entries(record(value) ?? {})) {
    const separator = qualifiedName.indexOf("/");
    const domain = separator < 0 ? driver : qualifiedName.slice(0, separator);
    let group = result.get(domain);
    if (group === undefined) { group = new Map(); result.set(domain, group); }
    group.set(qualifiedName.slice(separator + 1), convert(raw));
  }
  const empty = new Map<string, unknown>();
  result.get = (domain) => Map.prototype.get.call(result, domain) as Map<string, unknown> | undefined ?? empty;
  return result;
}

function deviceCelObject(device: AllocatableDevice): RecordValue {
  return device.celObject ??= {
    driver: device.driver,
    attributes: qualifiedValues(device.object.attributes, device.driver, attributeValue),
    capacity: qualifiedValues(device.object.capacity, device.driver, capacityValue),
    allowMultipleAllocations: device.object.allowMultipleAllocations === true,
  };
}

// An expression that fails for a device rejects the node, as upstream does.
class DeviceSelectorError extends Error {}

function celSelectorsMatch(rawSelectors: unknown, device: AllocatableDevice): boolean {
  for (const rawSelector of array(rawSelectors)) {
    const expression = record(record(rawSelector)?.cel)?.expression;
    if (typeof expression !== "string") return false;
    let matches = device.selectorResults.get(expression);
    if (matches === undefined) {
      try {
        const result: unknown = celExpression(expression)({ device: deviceCelObject(device) });
        if (typeof result !== "boolean") throw new Error("the expression did not return a bool");
        matches = result;
      } catch (error) {
        throw new DeviceSelectorError("device selector failed for " + device.id, { cause: error });
      }
      if (device.selectorResults.size >= 64) device.selectorResults.clear();
      device.selectorResults.set(expression, matches);
    }
    if (!matches) return false;
  }
  return true;
}

// Undefined when neither a node nor all nodes can use the devices.
function devicePlacement(sliceSpec: RecordValue, device: RecordValue | undefined): DevicePlacement | undefined {
  const source = sliceSpec.perDeviceNodeSelection === true ? device : sliceSpec;
  if (typeof source?.nodeName === "string") return { nodeName: source.nodeName };
  if (source?.nodeSelector !== undefined && source.nodeSelector !== null) return { nodeSelector: source.nodeSelector };
  return source?.allNodes === true ? {} : undefined;
}

function placementMatches(placement: DevicePlacement, node: KubernetesObject): boolean {
  return placement.nodeName === undefined ? nodeSelectorMatches(placement.nodeSelector, node) : placement.nodeName === objectName(node);
}

interface NodeDevices {
  local: Map<string, AllocatableDevice[]>;
  shared: AllocatableDevice[];
  byNode: WeakMap<KubernetesObject, AllocatableDevice[]>;
}

const nodeDevices = new WeakMap<AllocatableDevice[], NodeDevices>();

function devicesForNode(devices: AllocatableDevice[], node: KubernetesObject): AllocatableDevice[] {
  let index = nodeDevices.get(devices);
  if (index === undefined) {
    index = { local: new Map(), shared: [], byNode: new WeakMap() };
    for (const device of devices) {
      const name = device.placement.nodeName;
      if (name === undefined) { index.shared.push(device); continue; }
      const group = index.local.get(name);
      if (group === undefined) index.local.set(name, [device]);
      else group.push(device);
    }
    nodeDevices.set(devices, index);
  }
  let result = index.byNode.get(node);
  if (result === undefined) {
    const local = index.local.get(objectName(node) ?? "") ?? [];
    const shared = index.shared.filter((device) => placementMatches(device.placement, node));
    result = shared.length === 0 ? local : [...local, ...shared].sort((left, right) => left.order - right.order);
    index.byNode.set(node, result);
  }
  return result;
}

function deviceTaintRuleMatches(
  selector: RecordValue | undefined,
  driver: string,
  pool: string,
  device: string,
): boolean {
  if (selector === undefined) return false;
  return (selector.driver === undefined || selector.driver === driver) &&
    (selector.pool === undefined || selector.pool === pool) &&
    (selector.device === undefined || selector.device === device);
}

function parseDeviceCounterConsumptions(raw: unknown): DeviceCounterConsumption[] | undefined {
  if (raw !== undefined && !Array.isArray(raw)) return undefined;
  const result: DeviceCounterConsumption[] = [];
  for (const rawConsumption of array(raw)) {
    const consumption = record(rawConsumption);
    const counterSet = consumption?.counterSet;
    const counters = record(consumption?.counters);
    if (typeof counterSet !== "string" || counters === undefined) return undefined;
    const parsedCounters = new Map<string, CounterQuantity>();
    for (const [name, rawCounter] of Object.entries(counters)) {
      const value = counterQuantity(record(rawCounter)?.value);
      if (value === undefined) return undefined;
      parsedCounters.set(name, value);
    }
    result.push({ counterSet, counters: parsedCounters });
  }
  return result;
}

function parseDeviceCapacities(raw: unknown): Map<string, AllocatableDeviceCapacity> | undefined {
  if (raw === undefined) return new Map();
  const capacities = record(raw);
  if (capacities === undefined) return undefined;
  const result = new Map<string, AllocatableDeviceCapacity>();
  for (const [name, rawCapacity] of Object.entries(capacities)) {
    const capacity = record(rawCapacity);
    const value = counterQuantity(capacity?.value);
    if (name.length === 0 || value === undefined || value.numerator < 0n) return undefined;
    const requestPolicy = record(capacity?.requestPolicy);
    if (capacity?.requestPolicy !== undefined && requestPolicy === undefined ||
      requestPolicy?.validValues !== undefined && !Array.isArray(requestPolicy.validValues) ||
      requestPolicy?.validRange !== undefined && record(requestPolicy.validRange) === undefined ||
      requestPolicy?.default !== undefined && counterQuantity(requestPolicy.default) === undefined ||
      array(requestPolicy?.validValues).length > 0 && requestPolicy?.validRange !== undefined) return undefined;
    result.set(name, {
      value,
      ...(requestPolicy === undefined ? {} : { requestPolicy }),
    });
  }
  return result;
}

function allocatableDevices(
  slices: KubernetesObject[],
  deviceTaintRules: KubernetesObject[],
): {
  devices: AllocatableDevice[];
  incompletePools: DevicePlacement[];
  sharedCountersByPool: Map<string, Map<string, Map<string, CounterQuantity>>>;
} {
  const rules = deviceTaintRules.flatMap((rule) => {
    const spec = record(rule.spec);
    const selector = record(spec?.deviceSelector);
    const taint = record(spec?.taint);
    return rule.metadata.deletionTimestamp === undefined && selector !== undefined && taint !== undefined
      ? [{ selector, taint }]
      : [];
  });
  interface PoolSlice { object: KubernetesObject; spec: RecordValue; pool: RecordValue; driver: string; name: string }
  const slicesByPool = new Map<string, PoolSlice[]>();
  for (const object of slices) {
    const spec = record(object.spec);
    const pool = record(spec?.pool);
    const driver = spec?.driver;
    const poolName = pool?.name;
    const generation = pool?.generation;
    if (spec === undefined || pool === undefined || typeof driver !== "string" || typeof poolName !== "string" ||
      typeof generation !== "number" || !Number.isInteger(generation)) continue;
    const key = driver + "/" + poolName;
    const current = slicesByPool.get(key) ?? [];
    const highestGeneration = current[0]?.pool.generation;
    if (typeof highestGeneration === "number" && generation < highestGeneration) continue;
    if (typeof highestGeneration === "number" && generation > highestGeneration) current.length = 0;
    current.push({ object, spec, pool, driver, name: poolName });
    slicesByPool.set(key, current);
  }

  const result: AllocatableDevice[] = [];
  const incompletePools: DevicePlacement[] = [];
  const skipPool = (poolSlices: PoolSlice[]): void => {
    for (const { spec } of poolSlices) {
      for (const device of spec.perDeviceNodeSelection === true ? array(spec.devices).map(record) : [undefined]) {
        const placement = devicePlacement(spec, device);
        if (placement !== undefined) incompletePools.push(placement);
      }
    }
  };
  const sharedCountersByPool = new Map<string, Map<string, Map<string, CounterQuantity>>>();
  const seenDevices = new Set<string>();
  const byName = (left: string, right: string): number => left < right ? -1 : left > right ? 1 : 0;
  // Devices keep the order in which the driver lists them.
  for (const [poolKey, poolSlices] of [...slicesByPool].sort(([left], [right]) => byName(left, right))) {
    poolSlices.sort((left, right) => byName(objectName(left.object) ?? "", objectName(right.object) ?? ""));
    const expectedCount = poolSlices[0]?.pool.resourceSliceCount;
    if (typeof expectedCount !== "number" || !Number.isInteger(expectedCount) || expectedCount !== poolSlices.length ||
      poolSlices.some((slice) => slice.pool.resourceSliceCount !== expectedCount)) {
      skipPool(poolSlices);
      continue;
    }
    const counterSets = new Map<string, Map<string, CounterQuantity>>();
    let invalidPool = false;
    for (const slice of poolSlices) {
      const sharedCounters = array(slice.spec.sharedCounters);
      const sliceDevices = array(slice.spec.devices);
      if (sharedCounters.length > 0 && sliceDevices.length > 0) {
        invalidPool = true;
        break;
      }
      for (const rawCounterSet of sharedCounters) {
        const counterSet = record(rawCounterSet);
        const counterSetName = counterSet?.name;
        const counters = record(counterSet?.counters);
        if (typeof counterSetName !== "string" || counters === undefined || counterSets.has(counterSetName)) {
          invalidPool = true;
          break;
        }
        const parsedCounters = new Map<string, CounterQuantity>();
        for (const [name, rawCounter] of Object.entries(counters)) {
          const value = counterQuantity(record(rawCounter)?.value);
          if (value === undefined) {
            invalidPool = true;
            break;
          }
          parsedCounters.set(name, value);
        }
        if (invalidPool) break;
        counterSets.set(counterSetName, parsedCounters);
      }
      if (invalidPool) break;
    }
    if (invalidPool) {
      skipPool(poolSlices);
      continue;
    }
    sharedCountersByPool.set(poolKey, counterSets);
    const first = poolSlices[0];
    if (first === undefined) continue;
    const { driver, name: pool } = first;
    for (const slice of poolSlices) {
      for (const rawDevice of array(slice.spec.devices)) {
        const device = record(rawDevice);
        const name = device?.name;
        const consumesCounters = device === undefined ? undefined : parseDeviceCounterConsumptions(device.consumesCounters);
        const capacities = device === undefined ? undefined : parseDeviceCapacities(device.capacity);
        if (device === undefined || typeof name !== "string" || consumesCounters === undefined || capacities === undefined ||
          device.allowMultipleAllocations !== true && [...capacities.values()].some((capacity) => capacity.requestPolicy !== undefined) ||
          consumesCounters.some((consumption) => {
            const available = counterSets.get(consumption.counterSet);
            return available === undefined || [...consumption.counters.keys()].some((counterName) => !available.has(counterName));
          })) continue;
        const id = driver + "/" + pool + "/" + name;
        const placement = devicePlacement(slice.spec, device);
        if (seenDevices.has(id) || placement === undefined) continue;
        seenDevices.add(id);
        const taints = [
          ...array(device.taints).map(record).filter((taint): taint is RecordValue => taint !== undefined),
          ...rules.filter((rule) => deviceTaintRuleMatches(rule.selector, driver, pool, name)).map((rule) => rule.taint),
        ];
        result.push({
          id,
          driver,
          pool,
          name,
          object: device,
          placement,
          order: result.length,
          selectorResults: new Map(),
          taints,
          consumesCounters,
          capacities,
        });
      }
    }
  }
  return { devices: result, incompletePools, sharedCountersByPool };
}

function requestCapacityRequests(request: RecordValue): RecordValue | undefined {
  if (request.capacity === undefined) return {};
  const capacity = record(request.capacity);
  if (capacity === undefined || capacity.requests !== undefined && record(capacity.requests) === undefined) return undefined;
  return record(capacity.requests) ?? {};
}

function applyCapacityRequestPolicy(
  capacity: AllocatableDeviceCapacity,
  requested: CounterQuantity,
  isDefault: boolean,
): CounterQuantity | undefined {
  const policy = capacity.requestPolicy;
  if (policy === undefined) return requested;
  const validValues = array(policy.validValues);
  if (validValues.length > 0) {
    const values = validValues.map(counterQuantity);
    if (values.some((value) => value === undefined)) return undefined;
    const parsedValues = values as CounterQuantity[];
    if (isDefault) {
      return parsedValues.find((value) => compareCounterQuantities(value, requested) === 0);
    }
    return parsedValues.reduce<CounterQuantity | undefined>((selected, value) =>
      compareCounterQuantities(value, requested) >= 0 &&
        (selected === undefined || compareCounterQuantities(value, selected) < 0) ? value : selected, undefined);
  }

  const validRange = record(policy.validRange);
  if (validRange === undefined) return requested;
  const minimum = counterQuantity(validRange.min);
  const maximum = validRange.max === undefined ? undefined : counterQuantity(validRange.max);
  const step = validRange.step === undefined ? undefined : counterQuantity(validRange.step);
  if (minimum === undefined || minimum.numerator < 0n ||
    validRange.max !== undefined && maximum === undefined ||
    validRange.step !== undefined && (step === undefined || step.numerator <= 0n) ||
    maximum !== undefined && counterQuantityExceeds(minimum, maximum)) return undefined;

  let rounded = compareCounterQuantities(requested, minimum) < 0 ? minimum : requested;
  if (step !== undefined) {
    const distance = subtractCounterQuantities(rounded, minimum);
    const steps = ceilCounterQuantityRatio(distance, step);
    if (steps === undefined) return undefined;
    rounded = addCounterQuantities(minimum, multiplyCounterQuantity(step, steps));
  }
  if (maximum !== undefined && counterQuantityExceeds(rounded, maximum)) return undefined;
  if (isDefault && compareCounterQuantities(rounded, requested) !== 0) return undefined;
  return rounded;
}

function capacityConsumptionForRequest(
  device: AllocatableDevice,
  request: RecordValue,
): Map<string, CounterQuantity> | undefined {
  const requestedCapacities = requestCapacityRequests(request);
  if (requestedCapacities === undefined) return undefined;
  for (const [name, rawRequest] of Object.entries(requestedCapacities)) {
    const capacity = device.capacities.get(name);
    const amount = counterQuantity(rawRequest);
    if (capacity === undefined || amount === undefined || amount.numerator < 0n) return undefined;
    if (device.object.allowMultipleAllocations !== true && counterQuantityExceeds(amount, capacity.value)) return undefined;
  }

  if (device.object.allowMultipleAllocations !== true) return new Map();

  const result = new Map<string, CounterQuantity>();
  for (const [name, capacity] of device.capacities) {
    const explicit = Object.prototype.hasOwnProperty.call(requestedCapacities, name);
    if (!explicit && capacity.requestPolicy !== undefined &&
      (array(capacity.requestPolicy.validValues).length > 0 || capacity.requestPolicy.validRange !== undefined) &&
      capacity.requestPolicy.default === undefined) return undefined;
    const rawRequest = explicit ? requestedCapacities[name] : capacity.requestPolicy?.default;
    const requested = rawRequest === undefined ? capacity.value : counterQuantity(rawRequest);
    if (requested === undefined || requested.numerator < 0n) return undefined;
    const consumed = applyCapacityRequestPolicy(capacity, requested, !explicit && rawRequest !== undefined);
    if (consumed === undefined || consumed.numerator < 0n || counterQuantityExceeds(consumed, capacity.value)) return undefined;
    result.set(name, consumed);
  }
  return result;
}

/** What allocated claims use. A search changes it in place and takes the changes back. */
interface AllocationUsage {
  // Devices of allocations that do not share them.
  devices: Set<string>;
  // Devices whose counters are part of the counter amounts.
  counted: Set<string>;
  counters: AmountUsage;
  capacities: AmountUsage;
}

function amountKey(...parts: string[]): string {
  return parts.join("\n");
}

function addAmount(usage: AmountUsage, key: string, amount: CounterQuantity): void {
  usage.set(key, addCounterQuantities(usage.get(key), amount));
}

// Only records: devices that are gone or used beyond their capacity must not block other devices.
function recordAllocation(devicesById: Map<string, AllocatableDevice>, usage: AllocationUsage, allocation: RecordValue): void {
  for (const rawResult of array(record(allocation.devices)?.results)) {
    const result = record(rawResult);
    if (result === undefined || result.adminAccess === true || typeof result.driver !== "string" ||
      typeof result.pool !== "string" || typeof result.device !== "string") continue;
    const id = result.driver + "/" + result.pool + "/" + result.device;
    const device = devicesById.get(id);
    const shared = device?.object.allowMultipleAllocations === true && typeof result.shareID === "string" && result.shareID !== "";
    if (!shared) usage.devices.add(id);
    if (device === undefined) continue;
    if (!usage.counted.has(id)) {
      usage.counted.add(id);
      for (const { counterSet, counters } of device.consumesCounters) {
        for (const [name, amount] of counters) addAmount(usage.counters, amountKey(device.driver, device.pool, counterSet, name), amount);
      }
    }
    if (!shared) continue;
    const consumed = record(result.consumedCapacity);
    for (const [name, capacity] of device.capacities) {
      addAmount(usage.capacities, amountKey(id, name), counterQuantity(consumed?.[name]) ?? capacity.value);
    }
  }
}

/** The claims of a snapshot. It keeps their device usage up to date while claims are assumed. */
class ClaimMap extends Map<string, KubernetesObject> {
  private usage: AllocationUsage | undefined;
  private devicesById: Map<string, AllocatableDevice> | undefined;

  override set(key: string, claim: KubernetesObject): this {
    const usage = this.usage;
    if (usage !== undefined && this.devicesById !== undefined) {
      const previous = claimAllocation(this.get(key)), next = claimAllocation(claim);
      if (previous === undefined) {
        if (next !== undefined) recordAllocation(this.devicesById, usage, next);
      } else if (JSON.stringify(previous) !== JSON.stringify(next)) this.usage = undefined;
    }
    return super.set(key, claim);
  }

  override delete(key: string): boolean {
    if (claimAllocation(this.get(key)) !== undefined) this.usage = undefined;
    return super.delete(key);
  }

  override clear(): void {
    this.usage = undefined;
    super.clear();
  }

  usageOf(devicesById: Map<string, AllocatableDevice>): AllocationUsage {
    if (this.usage === undefined || this.devicesById !== devicesById) {
      this.usage = usageOfClaims(this, devicesById);
      this.devicesById = devicesById;
    }
    return this.usage;
  }
}

function claimAllocation(claim: KubernetesObject | undefined): RecordValue | undefined {
  return record(record(claim?.status)?.allocation);
}

function usageOfClaims(
  claims: Map<string, KubernetesObject>, devicesById: Map<string, AllocatableDevice>, except?: string,
): AllocationUsage {
  const usage: AllocationUsage = { devices: new Set(), counted: new Set(), counters: new Map(), capacities: new Map() };
  for (const [key, claim] of claims) {
    const allocation = key === except ? undefined : claimAllocation(claim);
    if (allocation !== undefined) recordAllocation(devicesById, usage, allocation);
  }
  return usage;
}

/** A copy whose claims can be changed without an effect on the original. */
export function copyAllocationState(state: DynamicResourceAllocationState): DynamicResourceAllocationState {
  const claimsByKey = new ClaimMap();
  for (const [key, claim] of state.claimsByKey) claimsByKey.set(key, claim);
  return { ...state, claimsByKey };
}

function requestAlternatives(rawRequest: unknown): Array<{ requestName: string; request: RecordValue }> {
  const request = record(rawRequest);
  const name = request?.name;
  if (request === undefined || typeof name !== "string") return [];
  const exactly = record(request.exactly);
  if (exactly !== undefined) return [{ requestName: name, request: exactly }];
  return array(request.firstAvailable).flatMap((rawAlternative) => {
    const alternative = record(rawAlternative);
    if (alternative === undefined || typeof alternative.name !== "string") return [];
    return [{ requestName: name + "/" + alternative.name, request: alternative }];
  });
}

function requestCount(request: RecordValue): number | undefined {
  const mode = request.allocationMode ?? "ExactCount";
  if (mode === "All") return -1;
  if (mode !== "ExactCount") return undefined;
  const count = request.count ?? 1;
  return typeof count === "number" && Number.isSafeInteger(count) && count > 0 ? count : undefined;
}

function deviceTaintsTolerated(taints: RecordValue[], rawTolerations: unknown): boolean {
  const tolerations = array(rawTolerations).map(record)
    .filter((toleration): toleration is RecordValue => toleration !== undefined);
  return taints.every((taint) => {
    const effect = taint.effect;
    if (effect !== "NoSchedule" && effect !== "NoExecute") return true;
    const key = typeof taint.key === "string" ? taint.key : "";
    const value = typeof taint.value === "string" ? taint.value : "";
    return tolerations.some((toleration) => {
      if (typeof toleration.effect === "string" && toleration.effect !== "" && toleration.effect !== effect) return false;
      const tolerationKey = typeof toleration.key === "string" ? toleration.key : "";
      const operator = toleration.operator ?? "Equal";
      if (operator === "Exists") return tolerationKey === "" || tolerationKey === key;
      return operator === "Equal" && tolerationKey === key &&
        (typeof toleration.value === "string" ? toleration.value : "") === value;
    });
  });
}

interface MatchAttributeConstraint {
  requestNames: Set<string>;
  attributeName: string;
  distinct: boolean;
  // The values of the devices chosen so far.
  values: string[];
}

function matchAttributeConstraints(rawConstraints: unknown): MatchAttributeConstraint[] | undefined {
  const result: MatchAttributeConstraint[] = [];
  for (const rawConstraint of array(rawConstraints)) {
    const constraint = record(rawConstraint);
    const matchAttribute = constraint?.matchAttribute;
    const distinctAttribute = constraint?.distinctAttribute;
    const requests = constraint?.requests;
    const distinct = distinctAttribute !== undefined;
    const attributeName = distinct ? distinctAttribute : matchAttribute;
    if (constraint === undefined || typeof attributeName !== "string" || !attributeName.includes("/") ||
      distinct && matchAttribute !== undefined || !distinct && typeof matchAttribute !== "string" ||
      requests !== undefined && !Array.isArray(requests)) return undefined;
    const requestNames = new Set<string>();
    for (const requestName of array(requests)) {
      if (typeof requestName !== "string") return undefined;
      requestNames.add(requestName);
    }
    result.push({ requestNames, attributeName, distinct, values: [] });
  }
  return result;
}

function constraintApplies(constraint: MatchAttributeConstraint, requestName: string): boolean {
  if (constraint.requestNames.size === 0) return true;
  const baseRequestName = requestName.split("/", 1)[0] ?? requestName;
  return constraint.requestNames.has(requestName) || constraint.requestNames.has(baseRequestName);
}

function matchAttributeValue(device: AllocatableDevice, attributeName: string): string | undefined {
  const attributes = record(device.object.attributes) ?? {};
  const separator = attributeName.lastIndexOf("/");
  if (separator <= 0 || separator === attributeName.length - 1) return undefined;
  const domain = attributeName.slice(0, separator);
  const shortName = attributeName.slice(separator + 1);
  const attribute = record(attributes[attributeName]) ?? (domain === device.driver ? record(attributes[shortName]) : undefined);
  if (attribute === undefined) return undefined;
  for (const key of ["string", "int", "bool", "version"]) {
    const value = attribute[key];
    if (value !== undefined) return key + ":" + JSON.stringify(value);
  }
  return undefined;
}

interface ChosenDevice {
  device: AllocatableDevice;
  requestName: string;
  request: RecordValue;
  consumed: Map<string, CounterQuantity>;
}

interface ClaimSearch {
  claim: KubernetesObject;
  constraints: MatchAttributeConstraint[];
  devices: Set<string>;
  chosen: ChosenDevice[];
}

interface DeviceChoice {
  claim: ClaimSearch;
  requestName: string;
  request: RecordValue;
  classSelectors: unknown;
}

/** Chooses the devices of a node one at a time and goes back when a later request cannot be met. */
class DeviceSearch {
  private readonly undo: Array<() => void> = [];
  private readonly devices: AllocatableDevice[];
  private readonly incomplete: boolean;
  private steps = maxAllocationSteps;

  constructor(
    private readonly state: DynamicResourceAllocationState,
    node: KubernetesObject,
    private readonly usage: AllocationUsage,
    private readonly requests: Array<{ claim: ClaimSearch; request: unknown }>,
  ) {
    this.devices = devicesForNode(state.devices, node);
    this.incomplete = state.incompletePools.some((placement) => placementMatches(placement, node));
  }

  /** Restores the usage. The chosen devices stay in the claims. */
  run(): boolean {
    try {
      const found = this.allocate(0);
      const chosen = found ? this.requests.map(({ claim }) => [...claim.chosen]) : [];
      this.back(0);
      this.requests.forEach(({ claim }, index) => { claim.chosen = chosen[index] ?? []; });
      return found;
    } catch (error) {
      this.back(0);
      // The selector may work for the devices of other nodes.
      if (error instanceof DeviceSelectorError) return false;
      throw error;
    }
  }

  private back(length: number): void {
    while (this.undo.length > length) this.undo.pop()?.();
  }

  private allocate(index: number): boolean {
    const entry = this.requests[index];
    if (entry === undefined) return true;
    for (const { requestName, request } of requestAlternatives(entry.request)) {
      const deviceClass = this.state.deviceClassesByName.get(String(request.deviceClassName));
      const count = requestCount(request);
      if (deviceClass === undefined || count === undefined) continue;
      const choice: DeviceChoice = {
        claim: entry.claim, requestName, request, classSelectors: record(deviceClass.spec)?.selectors,
      };
      const all = count === -1;
      if (all && this.incomplete) continue;
      const devices = all ? this.devices.filter((device) => this.selected(choice, device))
        : count === 1 ? this.devices : this.devices.filter((device) => this.maySelect(choice, device));
      const needed = all ? devices.length : count;
      if (needed === 0 || entry.claim.chosen.length + needed > maxAllocationResults) continue;
      if (this.choose(index, choice, devices, 0, needed)) return true;
    }
    return false;
  }

  private choose(index: number, choice: DeviceChoice, devices: AllocatableDevice[], start: number, count: number): boolean {
    if (count === 0) return this.allocate(index + 1);
    for (let position = start; position <= devices.length - count; position++) {
      if (--this.steps < 0) return false;
      const device = devices[position], length = this.undo.length;
      if (device === undefined || !this.free(choice, device) || !this.selected(choice, device)) continue;
      if (this.take(choice, device) && this.choose(index, choice, devices, position + 1, count - 1)) return true;
      this.back(length);
    }
    return false;
  }

  private selected(choice: DeviceChoice, device: AllocatableDevice): boolean {
    return celSelectorsMatch(choice.classSelectors, device) && celSelectorsMatch(choice.request.selectors, device);
  }

  // Selector errors only count for devices that the search gets to.
  private maySelect(choice: DeviceChoice, device: AllocatableDevice): boolean {
    if (!this.free(choice, device)) return false;
    try {
      return this.selected(choice, device);
    } catch (error) {
      if (error instanceof DeviceSelectorError) return true;
      throw error;
    }
  }

  private free({ claim, request }: DeviceChoice, device: AllocatableDevice): boolean {
    if (!deviceTaintsTolerated(device.taints, request.tolerations)) return false;
    if (device.object.allowMultipleAllocations === true) return true;
    return !claim.devices.has(device.id) && (request.adminAccess === true || !this.usage.devices.has(device.id));
  }

  private take({ claim, requestName, request }: DeviceChoice, device: AllocatableDevice): boolean {
    const consumed = capacityConsumptionForRequest(device, request);
    if (consumed === undefined) return false;
    for (const constraint of claim.constraints) {
      if (!constraintApplies(constraint, requestName)) continue;
      const value = matchAttributeValue(device, constraint.attributeName);
      if (value === undefined || constraint.values.length > 0 && constraint.values.includes(value) === constraint.distinct) return false;
      constraint.values.push(value);
      this.undo.push(() => constraint.values.pop());
    }
    // Admin access ignores the allocations of a device and does not count as one.
    if (request.adminAccess !== true && !this.use(device, consumed)) return false;
    this.add(claim.devices, device.id);
    claim.chosen.push({ device, requestName, request, consumed });
    this.undo.push(() => claim.chosen.pop());
    return true;
  }

  private use(device: AllocatableDevice, consumed: Map<string, CounterQuantity>): boolean {
    if (!this.usage.counted.has(device.id)) {
      const available = this.state.sharedCountersByPool.get(device.driver + "/" + device.pool);
      for (const { counterSet, counters } of device.consumesCounters) {
        for (const [name, amount] of counters) {
          const limit = available?.get(counterSet)?.get(name);
          if (limit === undefined ||
            !this.addWithin(this.usage.counters, amountKey(device.driver, device.pool, counterSet, name), amount, limit)) return false;
        }
      }
      this.add(this.usage.counted, device.id);
    }
    if (device.object.allowMultipleAllocations !== true) {
      this.add(this.usage.devices, device.id);
      return true;
    }
    for (const [name, amount] of consumed) {
      const limit = device.capacities.get(name)?.value;
      if (limit === undefined || !this.addWithin(this.usage.capacities, amountKey(device.id, name), amount, limit)) return false;
    }
    return true;
  }

  private add(set: Set<string>, value: string): void {
    if (set.has(value)) return;
    set.add(value);
    this.undo.push(() => set.delete(value));
  }

  private addWithin(usage: AmountUsage, key: string, amount: CounterQuantity, limit: CounterQuantity): boolean {
    const previous = usage.get(key), total = addCounterQuantities(previous, amount);
    if (counterQuantityExceeds(total, limit)) return false;
    usage.set(key, total);
    this.undo.push(() => { if (previous === undefined) usage.delete(key); else usage.set(key, previous); });
    return true;
  }
}

function consumedCapacity(consumed: Map<string, CounterQuantity>): RecordValue {
  return Object.fromEntries([...consumed].flatMap(([name, amount]) => {
    const quantity = counterQuantityString(amount);
    return quantity === undefined ? [] : [[name, quantity]];
  }));
}

function allocationResult({ device, requestName, request, consumed }: ChosenDevice): RecordValue {
  const { bindingConditions, bindingFailureConditions } = device.object;
  return {
    request: requestName,
    driver: device.driver,
    pool: device.pool,
    device: device.name,
    ...(request.adminAccess === true ? { adminAccess: true } : {}),
    ...(device.object.allowMultipleAllocations === true ? {
      shareID: randomUUID(),
      ...(consumed.size === 0 ? {} : { consumedCapacity: consumedCapacity(consumed) }),
    } : {}),
    ...(array(request.tolerations).length === 0 ? {} : { tolerations: structuredClone(request.tolerations) }),
    ...(array(bindingConditions).length === 0 ? {} : { bindingConditions: structuredClone(bindingConditions) }),
    ...(array(bindingFailureConditions).length === 0 ? {} : { bindingFailureConditions: structuredClone(bindingFailureConditions) }),
  };
}

// The parameters for the drivers: those of the used classes first, then those of the claim.
function allocationConfig({ claim, chosen }: ClaimSearch, state: DynamicResourceAllocationState): RecordValue[] {
  const devices = record(record(claim.spec)?.devices);
  const names = new Set(chosen.map(({ requestName }) => requestName));
  const result: RecordValue[] = [];
  for (const rawRequest of array(devices?.requests)) {
    const used = requestAlternatives(rawRequest).find(({ requestName }) => names.has(requestName));
    if (used === undefined) continue;
    for (const config of array(record(state.deviceClassesByName.get(String(used.request.deviceClassName))?.spec)?.config)) {
      result.push({ ...structuredClone(record(config)), source: "FromClass" });
    }
  }
  for (const rawConfig of array(devices?.config)) {
    const requests = array(record(rawConfig)?.requests);
    if (requests.length > 0 && !requests.some((name) => typeof name === "string" && (!name.includes("/") || names.has(name)))) continue;
    result.push({ ...structuredClone(record(rawConfig)), source: "FromClaim" });
  }
  return result;
}

function nodeNameSelector(name: string): RecordValue {
  return { nodeSelectorTerms: [{ matchFields: [{ key: "metadata.name", operator: "In", values: [name] }] }] };
}

// Undefined when every node can use the devices.
function allocationNodeSelector(chosen: ChosenDevice[], nodeName: string): RecordValue | undefined {
  const term: { matchExpressions: unknown[]; matchFields: unknown[] } = { matchExpressions: [], matchFields: [] };
  for (const { device } of chosen) {
    if (device.placement.nodeName !== undefined || device.object.bindsToNode === true) return nodeNameSelector(nodeName);
    const selected = record(array(record(device.placement.nodeSelector)?.nodeSelectorTerms)[0]);
    for (const key of ["matchExpressions", "matchFields"] as const) {
      for (const requirement of array(selected?.[key])) {
        if (!term[key].some((other) => JSON.stringify(other) === JSON.stringify(requirement))) term[key].push(structuredClone(requirement));
      }
    }
  }
  const requirements = Object.entries(term).filter(([, entries]) => entries.length > 0);
  return requirements.length === 0 ? undefined : { nodeSelectorTerms: [Object.fromEntries(requirements)] };
}

function claimReferenceName(pod: KubernetesObject, reference: RecordValue): string | undefined {
  if (typeof reference.resourceClaimName === "string") return reference.resourceClaimName;
  if (typeof reference.name !== "string") return undefined;
  const statuses = array(record(pod.status)?.resourceClaimStatuses).map(record);
  const status = statuses.find((entry) => entry?.name === reference.name);
  return typeof status?.resourceClaimName === "string" ? status.resourceClaimName : undefined;
}

interface PlannedClaim {
  claim: KubernetesObject;
  search?: ClaimSearch;
  generatedExtendedResourceClaim?: true;
  requestMappings?: RecordValue[];
}

// Undefined when the claim cannot be allocated on any node.
function claimSearch(claim: KubernetesObject, state: DynamicResourceAllocationState): ClaimSearch | undefined {
  const devices = record(record(claim.spec)?.devices);
  const constraints = matchAttributeConstraints(devices?.constraints);
  if (constraints === undefined || array(devices?.requests).some((request) => {
    const alternatives = requestAlternatives(request);
    return alternatives.length === 0 || alternatives.some((alternative) =>
      !state.deviceClassesByName.has(String(alternative.request.deviceClassName)));
  })) return undefined;
  return { claim, constraints, devices: new Set(), chosen: [] };
}

// A deleted claim stays until its devices are free. The resource claim controller removes the finalizer.
function protectClaim(claim: KubernetesObject): void {
  const finalizers = claim.metadata.finalizers ?? [];
  if (!finalizers.includes(claimProtectionFinalizer)) claim.metadata.finalizers = [...finalizers, claimProtectionFinalizer];
}

function claimReservations(claim: KubernetesObject): RecordValue[] {
  return array(record(claim.status)?.reservedFor).map(record)
    .filter((reservation): reservation is RecordValue => reservation !== undefined);
}

function bindingDeadline(claim: KubernetesObject): number {
  const allocated = Date.parse(String(claimAllocation(claim)?.allocationTimestamp));
  return Number.isNaN(allocated) ? Infinity : allocated + bindingTimeoutSeconds * 1_000;
}

// Devices with binding conditions, such as devices of a fabric, can be used after the driver has attached them.
function bindingState(claim: KubernetesObject): "ready" | "waiting" | "failed" {
  const statuses = array(record(claim.status)?.devices).map(record);
  let ready = true;
  for (const rawResult of array(record(claimAllocation(claim)?.devices)?.results)) {
    const result = record(rawResult), wanted = array(result?.bindingConditions);
    if (wanted.length === 0) continue;
    const status = statuses.find((entry) => entry?.driver === result?.driver && entry?.pool === result?.pool &&
      entry?.device === result?.device && entry?.shareID === result?.shareID);
    const conditions = array(status?.conditions).map(record);
    const met = (type: unknown): boolean => conditions.some((condition) => condition?.type === type && condition?.status === "True");
    if (array(result?.bindingFailureConditions).some(met)) return "failed";
    if (!wanted.every(met)) ready = false;
  }
  return ready ? "ready" : bindingDeadline(claim) < Date.now() ? "failed" : "waiting";
}

function podContainers(pod: KubernetesObject): Array<{ container: RecordValue; index: number; init: boolean }> {
  const spec = record(pod.spec) ?? {};
  const initContainers = array(spec.initContainers).map(record)
    .filter((container): container is RecordValue => container !== undefined);
  const containers = array(spec.containers).map(record)
    .filter((container): container is RecordValue => container !== undefined);
  return [
    ...initContainers.map((container, index) => ({ container, index, init: true })),
    ...containers.map((container, index) => ({ container, index: initContainers.length + index, init: false })),
  ];
}

function containerResourceRequests(container: RecordValue): RecordValue {
  return record(record(container.resources)?.requests) ?? {};
}

function containerResourceQuantity(container: RecordValue, resourceName: string): bigint {
  return parseResourceQuantity(containerResourceRequests(container)[resourceName], resourceName) ?? 0n;
}

function requestForExtendedResourceContainer(
  container: RecordValue,
  containerIndex: number,
  resourceName: string,
  deviceClassName: string,
  reusableRequests: Array<RecordValue | undefined>,
): { request?: RecordValue; mappings: RecordValue[] } {
  const count = containerResourceQuantity(container, resourceName);
  const mappings: RecordValue[] = [];
  if (count <= 0n) return { mappings };
  const containerName = container.name;
  if (typeof containerName !== "string") return { mappings };
  let reused = 0n;
  for (const request of reusableRequests) {
    const exactly = record(request?.exactly);
    const requestName = request?.name;
    const requestCount = exactly?.count;
    if (exactly === undefined || typeof requestName !== "string" ||
      typeof requestCount !== "number" || !Number.isSafeInteger(requestCount) || requestCount <= 0) continue;
    reused += BigInt(requestCount);
    mappings.push({ containerName, resourceName, requestName });
    if (reused >= count) return { mappings };
  }
  const requests = containerResourceRequests(container);
  const requestIndex = Object.keys(requests).sort().indexOf(resourceName);
  if (requestIndex < 0) return { mappings: [] };
  const ownCount = count - reused;
  if (ownCount > BigInt(Number.MAX_SAFE_INTEGER)) return { mappings: [] };
  const requestName = `container-${containerIndex}-request-${requestIndex}`;
  const request: RecordValue = {
    name: requestName,
    exactly: {
      deviceClassName,
      allocationMode: "ExactCount",
      count: Number(ownCount),
    },
  };
  mappings.push({ containerName, resourceName, requestName });
  return { request, mappings };
}

function extendedResourceClaimRequests(
  pod: KubernetesObject,
  extendedClasses: Map<string, KubernetesObject>,
): { requests: RecordValue[]; mappings: RecordValue[] } {
  const containers = podContainers(pod);
  const longLivedIndices = containers.flatMap(({ container, index, init }) =>
    !init || container.restartPolicy === "Always" ? [index] : []);
  const shortLivedInitIndices = containers.flatMap(({ container, index, init }) =>
    init && container.restartPolicy !== "Always" ? [index] : []);
  const requests: RecordValue[] = [];
  const mappings: RecordValue[] = [];
  const resources = [...extendedClasses.keys()].sort();

  for (const resourceName of resources) {
    const deviceClass = extendedClasses.get(resourceName);
    const deviceClassName = deviceClass === undefined ? undefined : objectName(deviceClass);
    if (deviceClassName === undefined) continue;
    const longLivedRequests: Array<RecordValue | undefined> = new Array(containers.length);
    const longLivedMappings: RecordValue[] = [];
    for (const index of longLivedIndices) {
      const entry = containers[index];
      if (entry === undefined) continue;
      const result = requestForExtendedResourceContainer(entry.container, index, resourceName, deviceClassName, []);
      longLivedRequests[index] = result.request;
      longLivedMappings.push(...result.mappings);
    }

    let maxShortLivedRequest: RecordValue | undefined;
    const shortLivedRequestNames = new Set<string>();
    const shortLivedMappings: RecordValue[] = [];
    for (const index of shortLivedInitIndices) {
      const entry = containers[index];
      if (entry === undefined) continue;
      const result = requestForExtendedResourceContainer(
        entry.container,
        index,
        resourceName,
        deviceClassName,
        longLivedRequests.slice(index),
      );
      if (result.request !== undefined) {
        shortLivedRequestNames.add(String(result.request.name));
        const candidateCount = record(result.request.exactly)?.count;
        const selectedCount = record(maxShortLivedRequest?.exactly)?.count;
        if (typeof candidateCount === "number" &&
          (typeof selectedCount !== "number" || candidateCount > selectedCount)) {
          maxShortLivedRequest = result.request;
        }
      }
      shortLivedMappings.push(...result.mappings);
    }

    if (maxShortLivedRequest !== undefined && shortLivedRequestNames.size > 1) {
      const selectedName = String(maxShortLivedRequest.name);
      for (const mapping of shortLivedMappings) {
        if (shortLivedRequestNames.has(String(mapping.requestName))) mapping.requestName = selectedName;
      }
    }
    if (maxShortLivedRequest !== undefined) requests.push(maxShortLivedRequest);
    for (const request of longLivedRequests) {
      if (request !== undefined) requests.push(request);
    }
    mappings.push(...longLivedMappings, ...shortLivedMappings);
  }

  requests.sort((left, right) => String(left.name).localeCompare(String(right.name)));
  return { requests, mappings };
}

// The newest class provides a name that several classes claim, then the first by name.
function extendedResourceClasses(deviceClasses: Map<string, KubernetesObject>): Map<string, KubernetesObject> {
  const result = new Map<string, KubernetesObject>();
  const created = (deviceClass: KubernetesObject): number => Date.parse(String(deviceClass.metadata.creationTimestamp)) || 0;
  for (const [name, deviceClass] of [...deviceClasses].sort(([left], [right]) => left < right ? -1 : 1)) {
    result.set(implicitDeviceClassResourcePrefix + name, deviceClass);
    const resourceName = record(deviceClass.spec)?.extendedResourceName;
    if (typeof resourceName !== "string" || !isDraExtendedResourceName(resourceName)) continue;
    const current = result.get(resourceName);
    if (current === undefined || created(deviceClass) > created(current)) result.set(resourceName, deviceClass);
  }
  return result;
}

function nodeExtendedResourceClasses(
  pod: KubernetesObject,
  node: KubernetesObject,
  state: DynamicResourceAllocationState,
): Map<string, KubernetesObject> {
  const requestedNames = new Set<string>();
  for (const { container } of podContainers(pod)) {
    for (const [resourceName, rawQuantity] of Object.entries(containerResourceRequests(container))) {
      if (!isDraExtendedResourceName(resourceName) || (parseResourceQuantity(rawQuantity, resourceName) ?? 0n) <= 0n) continue;
      requestedNames.add(resourceName);
    }
  }
  const nodeStatus = record(node.status) ?? {};
  const allocatable = record(nodeStatus.allocatable) ?? record(nodeStatus.capacity) ?? {};
  const result = new Map<string, KubernetesObject>();
  for (const resourceName of requestedNames) {
    const deviceClass = state.deviceClassesByExtendedResourceName.get(resourceName);
    if (deviceClass === undefined) continue;
    const advertised = parseResourceQuantity(allocatable[resourceName], resourceName) ?? 0n;
    if (advertised > 0n) continue;
    result.set(resourceName, deviceClass);
  }
  return result;
}

function generatedClaimOwnerMatches(claim: KubernetesObject, pod: KubernetesObject): boolean {
  const uid = pod.metadata.uid;
  const name = objectName(pod);
  if (typeof uid !== "string" || name === undefined) return false;
  const annotations = record(claim.metadata.annotations) ?? {};
  if (annotations[extendedResourceClaimAnnotation] !== "true") return false;
  return array(claim.metadata.ownerReferences).map(record).some((owner) =>
    owner?.kind === "Pod" && owner.name === name && owner.uid === uid && owner.controller === true);
}

export class DynamicResourceAllocator {
  private readonly claimResource: ResourceDefinition | undefined;

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
  ) {
    this.claimResource = registry.getByPlural("resourceclaims", "resource.k8s.io", "v1");
  }

  watchedResources(): ResourceDefinition[] {
    return this.stateResources().filter((resource): resource is ResourceDefinition => resource !== undefined);
  }

  async listState(): Promise<DynamicResourceAllocationState> {
    const [claims, classes, slices, taintRules] = await Promise.all(this.stateResources().map(async (resource) =>
      resource === undefined ? [] : (await this.store.list(resource)).items));
    return this.stateFrom(claims ?? [], classes ?? [], slices ?? [], taintRules ?? []);
  }

  /** The claims, device classes, slices and taint rules, in the order stateFrom takes them. */
  stateResources(): Array<ResourceDefinition | undefined> {
    return [this.claimResource, ...["deviceclasses", "resourceslices", "devicetaintrules"]
      .map((plural) => this.registry.getByPlural(plural, "resource.k8s.io", "v1"))];
  }

  stateFrom(
    claims: Iterable<KubernetesObject>, classes: KubernetesObject[], slices: KubernetesObject[], taintRules: KubernetesObject[],
  ): DynamicResourceAllocationState {
    const deviceClassesByName = new Map<string, KubernetesObject>();
    for (const deviceClass of classes) {
      const name = objectName(deviceClass);
      if (name !== undefined && deviceClass.metadata.deletionTimestamp === undefined) {
        deviceClassesByName.set(name, deviceClass);
      }
    }
    const deviceClassesByExtendedResourceName = extendedResourceClasses(deviceClassesByName);
    const allocatable = allocatableDevices(slices, taintRules);
    const claimsByKey = new ClaimMap();
    for (const claim of claims) {
      const name = objectName(claim);
      if (name !== undefined) claimsByKey.set(objectKey(objectNamespace(claim), name), claim);
    }
    return {
      claimsByKey,
      deviceClassesByName,
      deviceClassesByExtendedResourceName,
      devices: allocatable.devices,
      devicesById: new Map(allocatable.devices.map((device) => [device.id, device])),
      incompletePools: allocatable.incompletePools,
      sharedCountersByPool: allocatable.sharedCountersByPool,
    };
  }

  planForNode(
    pod: KubernetesObject,
    node: KubernetesObject,
    state: DynamicResourceAllocationState,
  ): DynamicResourceClaimPlan[] | undefined {
    const references = array(record(pod.spec)?.resourceClaims).map(record)
      .filter((reference): reference is RecordValue => reference !== undefined);
    if (references.length === 0 && state.deviceClassesByExtendedResourceName.size === 0) return [];
    const extendedClasses = state.deviceClassesByExtendedResourceName.size === 0
      ? new Map<string, KubernetesObject>() : nodeExtendedResourceClasses(pod, node, state);
    if (references.length === 0 && extendedClasses.size === 0) return [];
    const claimResource = this.claimResource;
    if (claimResource === undefined) return undefined;
    const namespace = objectNamespace(pod);
    const nodeName = objectName(node);
    if (nodeName === undefined) return undefined;

    const entries: PlannedClaim[] = [];
    const podUid = pod.metadata.uid;
    const seenClaims = new Set<string>();
    for (const reference of references) {
      const claimName = claimReferenceName(pod, reference);
      if (claimName === undefined) return undefined;
      const key = objectKey(namespace, claimName);
      if (seenClaims.has(key)) continue;
      seenClaims.add(key);
      const claim = state.claimsByKey.get(key);
      if (claim === undefined || claim.metadata.deletionTimestamp !== undefined) return undefined;
      const allocation = claimAllocation(claim), reservations = claimReservations(claim);
      if (reservations.length >= maxReservations && !reservations.some((reservation) => reservation.uid === podUid)) return undefined;
      if (allocation !== undefined) {
        if (!nodeSelectorMatches(allocation.nodeSelector, node) || bindingState(claim) === "failed") return undefined;
        entries.push({ claim });
        continue;
      }
      const search = claimSearch(claim, state);
      if (search === undefined) return undefined;
      entries.push({ claim, search });
    }

    if (extendedClasses.size > 0) {
      const generated = extendedResourceClaimRequests(pod, extendedClasses);
      if (generated.requests.length > 0) {
        if (generated.mappings.length === 0) return undefined;
        const claim: KubernetesObject = {
          apiVersion: claimResource.apiVersion,
          kind: claimResource.kind,
          metadata: {
            name: "<extended-resources>",
            namespace,
            uid: "extended-resources/" + String(pod.metadata.uid ?? "pending"),
          },
          spec: { devices: { requests: generated.requests } },
        };
        const search = claimSearch(claim, state);
        if (search === undefined) return undefined;
        entries.push({ claim, search, generatedExtendedResourceClaim: true, requestMappings: generated.mappings });
      }
    }

    const requests = entries.flatMap(({ search }) => search === undefined ? [] :
      array(record(record(search.claim.spec)?.devices)?.requests).map((request) => ({ claim: search, request })));
    if (requests.length > 0) {
      // An allocation for extended resources from an earlier attempt is replaced.
      const ownName = record(record(pod.status)?.extendedResourceClaimStatus)?.resourceClaimName;
      const ownKey = typeof ownName === "string" ? objectKey(namespace, ownName) : undefined;
      const usage = state.claimsByKey instanceof ClaimMap && (ownKey === undefined || !state.claimsByKey.has(ownKey))
        ? state.claimsByKey.usageOf(state.devicesById) : usageOfClaims(state.claimsByKey, state.devicesById, ownKey);
      if (!new DeviceSearch(state, node, usage, requests).run()) return undefined;
    }
    return entries.map(({ search, ...plan }) => {
      if (search === undefined) return { ...plan, nodeName };
      const config = allocationConfig(search, state), nodeSelector = allocationNodeSelector(search.chosen, nodeName);
      return {
        ...plan,
        nodeName,
        allocation: {
          devices: { results: search.chosen.map(allocationResult), ...(config.length === 0 ? {} : { config }) },
          ...(nodeSelector === undefined ? {} : { nodeSelector }),
        },
      };
    });
  }

  /** Whether the drivers have prepared the reserved devices as far as binding needs it. */
  readyToBind(plans: DynamicResourceClaimPlan[], state: DynamicResourceAllocationState): { ready: boolean; seconds: number } {
    let seconds = bindingTimeoutSeconds;
    let ready = true;
    for (const { claim, generatedExtendedResourceClaim } of plans) {
      // Extended resources get a new claim for each attempt, which could never become ready.
      if (generatedExtendedResourceClaim === true) continue;
      const current = state.claimsByKey.get(objectKey(objectNamespace(claim), objectName(claim) ?? ""));
      if (current === undefined || bindingState(current) === "ready") continue;
      ready = false;
      seconds = Math.min(seconds, Math.max(1, Math.ceil((bindingDeadline(current) - Date.now()) / 1_000)));
    }
    return { ready, seconds };
  }

  /** Gives back the claims that a Pod reserved before its binding failed. Their allocation stays, as upstream. */
  async release(pod: KubernetesObject, plans: DynamicResourceClaimPlan[], state: DynamicResourceAllocationState): Promise<void> {
    for (const { claim, generatedExtendedResourceClaim } of plans) {
      if (generatedExtendedResourceClaim === true) await this.cleanupStaleExtendedResourceClaim(pod, state);
      else await this.updateClaimStatus(claim, state, (status, reservations) => {
        const remaining = reservations.filter((reservation) => reservation.uid !== pod.metadata.uid);
        return remaining.length === reservations.length ? undefined : { ...status, reservedFor: remaining };
      });
    }
  }

  /**
   * Drops the allocation of one claim that keeps the Pod off a node and that no other Pod uses.
   * Otherwise a Pod whose binding failed could only ever run on the node of that attempt.
   */
  async deallocateUnavailable(pod: KubernetesObject, state: DynamicResourceAllocationState, nodes: KubernetesObject[]): Promise<boolean> {
    for (const rawReference of array(record(pod.spec)?.resourceClaims)) {
      const name = claimReferenceName(pod, record(rawReference) ?? {});
      const claim = name === undefined ? undefined : state.claimsByKey.get(objectKey(objectNamespace(pod), name));
      const allocation = claimAllocation(claim);
      if (claim === undefined || allocation === undefined || bindingState(claim) !== "failed" &&
        nodes.every((node) => nodeSelectorMatches(allocation.nodeSelector, node))) continue;
      if (await this.updateClaimStatus(claim, state, (status, reservations) => {
        if (status.allocation === undefined || reservations.some((reservation) => reservation.uid !== pod.metadata.uid)) return undefined;
        const rest = { ...status };
        for (const key of ["allocation", "reservedFor", "devices"]) delete rest[key];
        return rest;
      })) return true;
    }
    return false;
  }

  private async updateClaimStatus(
    claim: KubernetesObject, state: DynamicResourceAllocationState,
    change: (status: RecordValue, reservations: RecordValue[]) => RecordValue | undefined,
  ): Promise<boolean> {
    const claimResource = this.claimResource, name = objectName(claim), namespace = objectNamespace(claim);
    if (claimResource === undefined || name === undefined) return false;
    for (let attempt = 0; ; attempt++) {
      const latest = await this.store.get(claimResource, namespace, name);
      if (latest === undefined || latest.metadata.uid !== claim.metadata.uid) return false;
      const status = change(record(latest.status) ?? {}, claimReservations(latest));
      if (status === undefined) return false;
      try {
        const saved = await this.store.update(claimResource, { ...latest, status }, latest.metadata.resourceVersion);
        state.claimsByKey.set(objectKey(namespace, name), saved);
        return true;
      } catch (error) {
        if (attempt >= 4 || !(error instanceof ApiError) || error.reason !== "Conflict") throw error;
      }
    }
  }

  async cleanupStaleExtendedResourceClaim(
    pod: KubernetesObject,
    state: DynamicResourceAllocationState,
  ): Promise<boolean> {
    const claimResource = this.claimResource;
    const podResource = this.registry.getByPlural("pods", "", "v1");
    const podName = objectName(pod);
    const podUid = pod.metadata.uid;
    if (claimResource === undefined || podResource === undefined || podName === undefined ||
      typeof podUid !== "string" || podUid === "") return false;
    const generatedClaims = [...state.claimsByKey.entries()].filter(([, claim]) => generatedClaimOwnerMatches(claim, pod));
    if (generatedClaims.length === 0) return false;

    const deletedClaimNames = new Set<string>();
    for (const [key, claim] of generatedClaims) {
      const claimName = objectName(claim);
      if (claimName === undefined) continue;
      const namespace = objectNamespace(claim);
      const latest = await this.store.get(claimResource, namespace, claimName);
      if (latest !== undefined && generatedClaimOwnerMatches(latest, pod)) {
        await this.store.delete(claimResource, namespace, claimName, latest.metadata.resourceVersion);
        deletedClaimNames.add(claimName);
      } else if (latest === undefined) {
        deletedClaimNames.add(claimName);
      }
      state.claimsByKey.delete(key);
    }
    if (deletedClaimNames.size === 0) return false;

    const latestPod = await this.store.get(podResource, objectNamespace(pod), podName);
    if (latestPod !== undefined && latestPod.metadata.uid === podUid) {
      const status = record(latestPod.status) ?? {};
      const extendedStatus = record(status.extendedResourceClaimStatus);
      if (typeof extendedStatus?.resourceClaimName === "string" &&
        deletedClaimNames.has(extendedStatus.resourceClaimName)) {
        const updated = structuredClone(latestPod);
        const nextStatus = { ...status };
        delete nextStatus.extendedResourceClaimStatus;
        updated.status = nextStatus;
        await this.store.update(podResource, updated, latestPod.metadata.resourceVersion);
      }
    }
    return true;
  }

  async reserve(
    pod: KubernetesObject,
    plans: DynamicResourceClaimPlan[],
    state: DynamicResourceAllocationState,
  ): Promise<void> {
    if (plans.length === 0) return;
    const claimResource = this.claimResource;
    const nodeResource = this.registry.getByPlural("nodes", "", "v1");
    const podResource = this.registry.getByPlural("pods", "", "v1");
    const podName = objectName(pod);
    const podUid = pod.metadata.uid;
    if (claimResource === undefined || nodeResource === undefined || podName === undefined ||
      typeof podUid !== "string" || podUid === "") throw new Error("Pod and ResourceClaim identity is required for DRA allocation");
    const operations: StoreTransactionOperation[] = [];
    const updatedClaims: Array<{ key: string; operationIndex: number }> = [];
    const generatedPlans = plans.filter((plan) => plan.generatedExtendedResourceClaim === true);
    const now = new Date().toISOString().replace(/\.\d{3}Z$/, "Z");
    if (generatedPlans.length > 1) throw new Error("a Pod can have only one generated extended ResourceClaim");

    for (const plan of plans) {
      if (plan.generatedExtendedResourceClaim === true) continue;
      const claimName = objectName(plan.claim);
      if (claimName === undefined) throw new Error("ResourceClaim name is required for DRA allocation");
      const latest = await this.store.get(claimResource, objectNamespace(plan.claim), claimName);
      if (latest === undefined) throw new ApiError("Conflict", `ResourceClaim ${claimName} disappeared during scheduling`);
      if (latest.metadata.deletionTimestamp !== undefined) {
        throw new ApiError("Conflict", `ResourceClaim ${claimName} got deleted in the meantime`);
      }
      const node = await this.store.get(nodeResource, undefined, plan.nodeName);
      if (node === undefined) throw new ApiError("Conflict", `Node ${plan.nodeName} disappeared during DRA allocation`);
      const status = record(latest.status) ?? {};
      const existingAllocation = record(status.allocation);
      if (existingAllocation !== undefined && !nodeSelectorMatches(existingAllocation.nodeSelector, node)) {
        throw new ApiError("Conflict", `ResourceClaim ${claimName} is allocated to a different node`);
      }
      if (existingAllocation === undefined && plan.allocation === undefined) {
        throw new ApiError("Conflict", `ResourceClaim ${claimName} lost its allocation before Pod binding`);
      }
      const currentReservations = claimReservations(latest);
      const nextReservations = currentReservations.some((reservation) => reservation.uid === podUid)
        ? currentReservations
        : [...currentReservations, { resource: "pods", name: podName, uid: podUid }];
      if (nextReservations.length > maxReservations) {
        throw new ApiError("Invalid", `ResourceClaim ${claimName} has reached its reservation limit`);
      }
      if (existingAllocation !== undefined && nextReservations.length === currentReservations.length) {
        state.claimsByKey.set(objectKey(objectNamespace(latest), claimName), latest);
        continue;
      }
      const resourceVersion = latest.metadata.resourceVersion;
      if (resourceVersion === undefined) throw new ApiError("Conflict", `ResourceClaim ${claimName} has no resourceVersion`);
      const updated = structuredClone(latest);
      protectClaim(updated);
      updated.status = {
        ...status,
        allocation: { allocationTimestamp: now, ...existingAllocation ?? plan.allocation },
        reservedFor: nextReservations,
      };
      updatedClaims.push({
        key: objectKey(objectNamespace(latest), claimName),
        operationIndex: operations.length,
      });
      operations.push({ type: "update", resource: claimResource, object: updated, expectedResourceVersion: resourceVersion });
    }

    const generatedPlan = generatedPlans[0];
    if (generatedPlan !== undefined) {
      if (podResource === undefined || generatedPlan.allocation === undefined || generatedPlan.requestMappings === undefined ||
        generatedPlan.requestMappings.length === 0) {
        throw new Error("generated extended ResourceClaim requires an allocation and request mappings");
      }
      const base = `${podName}-extended-resources`.slice(0, 240).replace(/[.-]+$/g, "");
      const prefix = base + "-";
      const claimName = prefix + randomUUID().replaceAll("-", "").slice(0, 10);
      const claim: KubernetesObject = {
        apiVersion: claimResource.apiVersion,
        kind: claimResource.kind,
        metadata: {
          name: claimName,
          namespace: objectNamespace(pod),
          uid: randomUUID(),
          creationTimestamp: now,
          annotations: { [extendedResourceClaimAnnotation]: "true" },
          finalizers: [claimProtectionFinalizer],
          ownerReferences: [{
            apiVersion: "v1",
            kind: "Pod",
            name: podName,
            uid: podUid,
            controller: true,
          }],
        },
        spec: structuredClone(record(generatedPlan.claim.spec) ?? {}),
        status: {
          allocation: { allocationTimestamp: now, ...structuredClone(generatedPlan.allocation) },
          reservedFor: [{ resource: "pods", name: podName, uid: podUid }],
        },
      };
      const latestPod = await this.store.get(podResource, objectNamespace(pod), podName);
      if (latestPod === undefined || latestPod.metadata.uid !== podUid || typeof record(latestPod.spec)?.nodeName === "string") {
        throw new ApiError("Conflict", `Pod ${podName} changed before extended resource allocation`);
      }
      const updatedPod = structuredClone(latestPod);
      updatedPod.status = {
        ...(record(latestPod.status) ?? {}),
        extendedResourceClaimStatus: {
          resourceClaimName: claimName,
          requestMappings: structuredClone(generatedPlan.requestMappings),
        },
      };
      const claimOperationIndex = operations.length;
      operations.push({ type: "create", resource: claimResource, object: claim });
      const podResourceVersion = latestPod.metadata.resourceVersion;
      if (podResourceVersion === undefined) throw new ApiError("Conflict", `Pod ${podName} has no resourceVersion`);
      operations.push({ type: "update", resource: podResource, object: updatedPod, expectedResourceVersion: podResourceVersion });
      const savedObjects = await this.store.transact(operations);
      for (const updatedClaim of updatedClaims) {
        const saved = savedObjects[updatedClaim.operationIndex];
        if (saved !== undefined) state.claimsByKey.set(updatedClaim.key, saved);
      }
      const savedClaim = savedObjects[claimOperationIndex];
      if (savedClaim !== undefined) state.claimsByKey.set(objectKey(objectNamespace(savedClaim), claimName), savedClaim);
      return;
    }

    if (operations.length === 0) return;
    const savedObjects = await this.store.transact(operations);
    for (const updatedClaim of updatedClaims) {
      const saved = savedObjects[updatedClaim.operationIndex];
      if (saved !== undefined) state.claimsByKey.set(updatedClaim.key, saved);
    }
  }
}
