import { record } from "../api/json.js";
import { randomUUID } from "node:crypto";
import { Environment, type ParseResult } from "@marcbachmann/cel-js";
import { registerKubernetesQuantityCel } from "../server/kubernetes-quantity-cel.js";
import { registerKubernetesSemverCel } from "../server/kubernetes-semver-cel.js";
import { registerKubernetesNetworkCel } from "../server/kubernetes-network-cel.js";
import { ApiError } from "../api/errors.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore, StoreTransactionOperation } from "../storage/object-store.js";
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

type CounterUsage = Map<string, Map<string, Map<string, CounterQuantity>>>;
type DeviceCapacityUsage = Map<string, CounterQuantity>;
type CapacityUsage = Map<string, DeviceCapacityUsage>;

interface AllocatableDeviceCapacity {
  value: CounterQuantity;
  requestPolicy?: RecordValue;
}

interface DeviceClaimAllocation {
  allocation: RecordValue;
  deviceIds: string[];
  counterDeviceIds: string[];
}

interface AllocationSearchBudget {
  steps: number;
  maxSteps: number;
  exhausted: boolean;
}

const deviceCelEnvironment = new Environment({
  unlistedVariablesAreDyn: true,
  homogeneousAggregateLiterals: false,
  limits: {
    maxAstNodes: 4_096,
    maxDepth: 128,
    maxListElements: 1_000,
    maxMapEntries: 1_000,
    maxCallArguments: 32,
  },
});
registerKubernetesQuantityCel(deviceCelEnvironment);
registerKubernetesSemverCel(deviceCelEnvironment);
registerKubernetesNetworkCel(deviceCelEnvironment);
const deviceCelExpressions = new Map<string, ParseResult>();

interface AllocatableDevice {
  id: string;
  driver: string;
  pool: string;
  name: string;
  object: RecordValue;
  eligibleNodes: Set<string>;
  taints: RecordValue[];
  consumesCounters: DeviceCounterConsumption[];
  capacities: Map<string, AllocatableDeviceCapacity>;
}

export interface DynamicResourceAllocationState {
  claimsByKey: Map<string, KubernetesObject>;
  deviceClassesByName: Map<string, KubernetesObject>;
  deviceClassesByExtendedResourceName: Map<string, KubernetesObject | null>;
  devices: AllocatableDevice[];
  devicesById: Map<string, AllocatableDevice>;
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

function deviceClassExtendedResourceName(deviceClass: KubernetesObject): string | undefined {
  const name = objectName(deviceClass);
  if (name === undefined) return undefined;
  const configuredName = record(deviceClass.spec)?.extendedResourceName;
  return typeof configuredName === "string" && configuredName.length > 0
    ? configuredName
    : implicitDeviceClassResourcePrefix + name;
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
  const actual = values[expression.key];
  const expected = array(expression.values).filter((value): value is string => typeof value === "string");
  switch (expression.operator) {
    case "In": return actual !== undefined && expected.includes(actual);
    case "NotIn": return actual === undefined || !expected.includes(actual);
    case "Exists": return actual !== undefined;
    case "DoesNotExist": return actual === undefined;
    case "Gt": return actual !== undefined && expected.length === 1 && Number(actual) > Number(expected[0]);
    case "Lt": return actual !== undefined && expected.length === 1 && Number(actual) < Number(expected[0]);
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
  parsed = deviceCelEnvironment.parse(expression);
  deviceCelExpressions.set(expression, parsed);
  if (deviceCelExpressions.size > 512) {
    const oldest = deviceCelExpressions.keys().next().value;
    if (oldest !== undefined) deviceCelExpressions.delete(oldest);
  }
  return parsed;
}

function attributeValues(value: unknown): unknown {
  const values = record(value) ?? {};
  for (const key of ["string", "int", "bool", "strings", "ints", "bools", "version", "versions"]) {
    if (values[key] !== undefined) return values[key];
  }
  return values;
}

function qualifiedValues(value: unknown): Record<string, Record<string, unknown>> {
  const result: Record<string, Record<string, unknown>> = {};
  for (const [qualifiedName, rawValue] of Object.entries(record(value) ?? {})) {
    const separator = qualifiedName.lastIndexOf("/");
    if (separator <= 0 || separator === qualifiedName.length - 1) continue;
    const domain = qualifiedName.slice(0, separator);
    const name = qualifiedName.slice(separator + 1);
    const group = result[domain] ?? {};
    group[name] = attributeValues(rawValue);
    result[domain] = group;
  }
  return result;
}

function deviceCelObject(device: AllocatableDevice): RecordValue {
  return {
    driver: device.driver,
    attributes: qualifiedValues(device.object.attributes),
    capacity: qualifiedValues(device.object.capacity),
    allowMultipleAllocations: device.object.allowMultipleAllocations === true,
  };
}

function celSelectorsMatch(rawSelectors: unknown, device: AllocatableDevice): boolean {
  const celDevice = deviceCelObject(device);
  for (const rawSelector of array(rawSelectors)) {
    const expression = record(record(rawSelector)?.cel)?.expression;
    if (typeof expression !== "string") return false;
    try {
      const result: unknown = celExpression(expression)({ device: celDevice });
      if (result !== true) return false;
    } catch {
      return false;
    }
  }
  return true;
}

function deviceNodeNames(
  sliceSpec: RecordValue,
  device: RecordValue,
  nodes: KubernetesObject[],
): Set<string> {
  const perDevice = sliceSpec.perDeviceNodeSelection === true;
  const nodeName = perDevice ? device.nodeName : sliceSpec.nodeName;
  if (typeof nodeName === "string") return new Set(nodes.flatMap((node) =>
    objectName(node) === nodeName ? [nodeName] : []));
  const selector = perDevice ? device.nodeSelector : sliceSpec.nodeSelector;
  if (selector !== undefined) {
    return new Set(nodes.flatMap((node) => {
      const name = objectName(node);
      return name !== undefined && nodeSelectorMatches(selector, node) ? [name] : [];
    }));
  }
  const allNodes = perDevice ? device.allNodes : sliceSpec.allNodes;
  if (allNodes === true) return new Set(nodes.flatMap((node) => {
    const name = objectName(node);
    return name === undefined ? [] : [name];
  }));
  return new Set();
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
  nodes: KubernetesObject[],
): {
  devices: AllocatableDevice[];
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
  const slicesByPool = new Map<string, Array<{ object: KubernetesObject; spec: RecordValue; pool: RecordValue }>>();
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
    current.push({ object, spec, pool });
    slicesByPool.set(key, current);
  }

  const result: AllocatableDevice[] = [];
  const sharedCountersByPool = new Map<string, Map<string, Map<string, CounterQuantity>>>();
  const seenDevices = new Set<string>();
  for (const [poolKey, poolSlices] of slicesByPool) {
    const expectedCount = poolSlices[0]?.pool.resourceSliceCount;
    if (typeof expectedCount !== "number" || !Number.isInteger(expectedCount) || expectedCount !== poolSlices.length ||
      poolSlices.some((slice) => slice.pool.resourceSliceCount !== expectedCount)) continue;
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
    if (invalidPool) continue;
    sharedCountersByPool.set(poolKey, counterSets);
    const [driver = "", pool = ""] = poolKey.split("/");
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
        if (seenDevices.has(id)) continue;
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
          eligibleNodes: deviceNodeNames(slice.spec, device, nodes),
          taints,
          consumesCounters,
          capacities,
        });
      }
    }
  }
  return {
    devices: result.sort((left, right) => left.driver.localeCompare(right.driver) ||
      left.pool.localeCompare(right.pool) || left.name.localeCompare(right.name)),
    sharedCountersByPool,
  };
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

function capacityUsageFits(
  device: AllocatableDevice,
  consumption: Map<string, CounterQuantity>,
  usage: CapacityUsage,
): boolean {
  const current = usage.get(device.id);
  for (const [name, amount] of consumption) {
    const capacity = device.capacities.get(name);
    if (capacity === undefined || amount.numerator < 0n) return false;
    const total = addCounterQuantities(current?.get(name), amount);
    if (counterQuantityExceeds(total, capacity.value)) return false;
  }
  return true;
}

function addDeviceCapacityUsage(
  usage: CapacityUsage,
  device: AllocatableDevice,
  consumption: Map<string, CounterQuantity>,
): boolean {
  const current = new Map(usage.get(device.id) ?? []);
  for (const [name, amount] of consumption) {
    const capacity = device.capacities.get(name);
    if (capacity === undefined || amount.numerator < 0n) return false;
    const total = addCounterQuantities(current.get(name), amount);
    if (counterQuantityExceeds(total, capacity.value)) return false;
    current.set(name, total);
  }
  if (current.size > 0) usage.set(device.id, current);
  return true;
}

function cloneCapacityUsage(usage: CapacityUsage): CapacityUsage {
  return new Map([...usage].map(([deviceId, capacities]) => [deviceId, new Map(capacities)]));
}

function addAllocationCapacityUsage(
  state: DynamicResourceAllocationState,
  usage: CapacityUsage,
  allocation: RecordValue,
): boolean {
  const devices = record(allocation.devices);
  for (const rawResult of array(devices?.results)) {
    const result = record(rawResult);
    if (result === undefined || typeof result.driver !== "string" || typeof result.pool !== "string" ||
      typeof result.device !== "string") continue;
    const device = state.devicesById.get(result.driver + "/" + result.pool + "/" + result.device);
    if (device?.object.allowMultipleAllocations !== true || typeof result.shareID !== "string" || result.shareID.length === 0) continue;
    const rawConsumed = record(result.consumedCapacity);
    const consumption = new Map<string, CounterQuantity>();
    if (rawConsumed !== undefined) {
      for (const name of Object.keys(rawConsumed)) {
        if (!device.capacities.has(name)) return false;
      }
    }
    for (const [name, capacity] of device.capacities) {
      const amount = rawConsumed === undefined || rawConsumed[name] === undefined
        ? capacity.value
        : counterQuantity(rawConsumed[name]);
      if (amount === undefined) return false;
      consumption.set(name, amount);
    }
    if (!addDeviceCapacityUsage(usage, device, consumption)) return false;
  }
  return true;
}

function addAllocationToPlanningState(
  state: DynamicResourceAllocationState,
  allocation: RecordValue,
  usedDevices: Set<string>,
  capacityUsage: CapacityUsage,
  counterDeviceIds: string[],
): boolean {
  const devices = record(allocation.devices);
  for (const rawResult of array(devices?.results)) {
    const result = record(rawResult);
    if (result === undefined || typeof result.driver !== "string" || typeof result.pool !== "string" ||
      typeof result.device !== "string") continue;
    const deviceId = result.driver + "/" + result.pool + "/" + result.device;
    const device = state.devicesById.get(deviceId);
    const sharedAllocation = device?.object.allowMultipleAllocations === true &&
      typeof result.shareID === "string" && result.shareID.length > 0;
    if (result.adminAccess !== true && !sharedAllocation) usedDevices.add(deviceId);
    counterDeviceIds.push(deviceId);
  }
  return addAllocationCapacityUsage(state, capacityUsage, allocation);
}

function cloneCounterUsage(usage: CounterUsage): CounterUsage {
  return new Map([...usage].map(([poolKey, counterSets]) => [
    poolKey,
    new Map([...counterSets].map(([counterSet, counters]) => [counterSet, new Map(counters)])),
  ]));
}

function addDeviceCounterUsage(
  state: DynamicResourceAllocationState,
  usage: CounterUsage,
  deviceId: string,
): boolean {
  const device = state.devicesById.get(deviceId);
  if (device === undefined) {
    const poolKey = deviceId.slice(0, deviceId.lastIndexOf("/"));
    return (state.sharedCountersByPool.get(poolKey)?.size ?? 0) === 0;
  }
  const poolKey = device.driver + "/" + device.pool;
  const availableCounterSets = state.sharedCountersByPool.get(poolKey);
  for (const consumption of device.consumesCounters) {
    const availableCounters = availableCounterSets?.get(consumption.counterSet);
    if (availableCounters === undefined) return false;
    const usedCounterSets = usage.get(poolKey) ?? new Map<string, Map<string, CounterQuantity>>();
    const usedCounters = usedCounterSets.get(consumption.counterSet) ?? new Map<string, CounterQuantity>();
    for (const [counterName, amount] of consumption.counters) {
      const capacity = availableCounters.get(counterName);
      if (capacity === undefined) return false;
      const total = addCounterQuantities(usedCounters.get(counterName), amount);
      usedCounters.set(counterName, total);
      if (counterQuantityExceeds(total, capacity)) return false;
    }
    usedCounterSets.set(consumption.counterSet, usedCounters);
    usage.set(poolKey, usedCounterSets);
  }
  return true;
}

function counterUsageForDevices(
  state: DynamicResourceAllocationState,
  deviceIds: string[],
): CounterUsage | undefined {
  const usage: CounterUsage = new Map();
  for (const deviceId of deviceIds) {
    if (!addDeviceCounterUsage(state, usage, deviceId)) return undefined;
  }
  return usage;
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

function requestMatchesDevice(
  request: RecordValue,
  device: AllocatableDevice,
  deviceClass: KubernetesObject,
  nodeName: string,
): boolean {
  if (!device.eligibleNodes.has(nodeName)) return false;
  if (!deviceTaintsTolerated(device.taints, request.tolerations)) return false;
  const selectors = record(deviceClass.spec)?.selectors;
  return celSelectorsMatch(selectors, device) && celSelectorsMatch(request.selectors, device);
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
    result.push({ requestNames, attributeName, distinct });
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

function* deviceCombinations(devices: AllocatableDevice[], count: number): Generator<AllocatableDevice[]> {
  if (count < 1 || count > devices.length) return;
  const indices = Array.from({ length: count }, (_, index) => index);
  while (true) {
    yield indices.flatMap((index) => {
      const device = devices[index];
      return device === undefined ? [] : [device];
    });
    let index = count - 1;
    while (index >= 0 && indices[index] === devices.length - count + index) index--;
    if (index < 0) return;
    indices[index] = (indices[index] ?? 0) + 1;
    for (let next = index + 1; next < count; next++) indices[next] = (indices[next - 1] ?? 0) + 1;
  }
}

function* deviceSelectionsForRequest(
  request: RecordValue,
  deviceClass: KubernetesObject,
  state: DynamicResourceAllocationState,
  nodeName: string,
  usedDevices: Set<string>,
  usedInClaim: Set<string>,
  capacityUsage: CapacityUsage,
): Generator<AllocatableDevice[]> {
  const adminAccess = request.adminAccess === true;
  const modeCount = requestCount(request);
  if (modeCount === undefined) return;
  const matching = state.devices.filter((device) =>
    requestMatchesDevice(request, device, deviceClass, nodeName));
  const possible = matching.flatMap((device) => {
    const consumption = capacityConsumptionForRequest(device, request);
    return consumption === undefined ? [] : [{ device, consumption }];
  });
  if (modeCount === -1) {
    const poolKeys = [...new Set(possible.map(({ device }) => device.driver + "/" + device.pool))].sort();
    for (const poolKey of poolKeys) {
      const poolDevices = possible.filter(({ device }) => device.driver + "/" + device.pool === poolKey);
      if (poolDevices.length === 0 || poolDevices.some(({ device, consumption }) =>
        device.object.allowMultipleAllocations !== true && usedInClaim.has(device.id) ||
        !adminAccess && usedDevices.has(device.id) ||
        !capacityUsageFits(device, consumption, capacityUsage))) continue;
      yield poolDevices.map(({ device }) => device);
    }
    return;
  }
  const available = possible.filter(({ device, consumption }) =>
    (device.object.allowMultipleAllocations === true || !usedInClaim.has(device.id)) &&
    (adminAccess || !usedDevices.has(device.id)) &&
    capacityUsageFits(device, consumption, capacityUsage));
  if (available.length < modeCount) return;
  yield* deviceCombinations(available.map(({ device }) => device), modeCount);
}

function allocateClaimWithBacktracking(
  state: DynamicResourceAllocationState,
  nodeName: string,
  usedDevices: Set<string>,
  usedCounterDeviceIds: string[],
  initialCapacityUsage: CapacityUsage,
  requests: unknown[],
  constraints: MatchAttributeConstraint[],
  budget: AllocationSearchBudget,
  acceptAllocation: (allocation: DeviceClaimAllocation) => boolean,
): boolean {
  const initialCounterUsage = counterUsageForDevices(state, usedCounterDeviceIds);
  if (initialCounterUsage === undefined) return false;

  const allocateRequest = (
    requestIndex: number,
    selectedResults: RecordValue[],
    blockingDeviceIds: string[],
    selectedConstraintValues: Map<number, string>,
    selectedDistinctAttributeValues: Map<number, Set<string>>,
    selectedNodeNames: Set<string> | undefined,
    used: Set<string>,
    usedInClaim: Set<string>,
    counterUsage: CounterUsage,
    counterDeviceIds: string[],
    capacityUsage: CapacityUsage,
  ): boolean => {
    if (requestIndex >= requests.length) {
      if (selectedNodeNames !== undefined && !selectedNodeNames.has(nodeName)) return false;
      const allocation: RecordValue = { devices: { results: selectedResults } };
      const nodeSelector = nodeSelectorForNames(selectedNodeNames ?? new Set());
      if (nodeSelector !== undefined) allocation.nodeSelector = nodeSelector;
      return acceptAllocation({
        allocation,
        deviceIds: [...blockingDeviceIds],
        counterDeviceIds: [...counterDeviceIds],
      });
    }
    if (budget.exhausted) return false;
    const alternatives = requestAlternatives(requests[requestIndex]);
    if (alternatives.length === 0) return false;
    for (const alternative of alternatives) {
      const className = alternative.request.deviceClassName;
      if (typeof className !== "string") continue;
      const deviceClass = state.deviceClassesByName.get(className);
      if (deviceClass === undefined) continue;
      for (const selectedDevices of deviceSelectionsForRequest(
        alternative.request,
        deviceClass,
        state,
        nodeName,
        used,
        usedInClaim,
        capacityUsage,
      )) {
        budget.steps++;
        if (budget.steps > budget.maxSteps) {
          budget.exhausted = true;
          return false;
        }
        const nextConstraintValues = new Map(selectedConstraintValues);
        const nextDistinctAttributeValues = new Map([...selectedDistinctAttributeValues].map(([index, values]) =>
          [index, new Set(values)]));
        let constraintsMatch = true;
        for (const device of selectedDevices) {
          for (let constraintIndex = 0; constraintIndex < constraints.length; constraintIndex++) {
            const constraint = constraints[constraintIndex];
            if (constraint === undefined || !constraintApplies(constraint, alternative.requestName)) continue;
            const value = matchAttributeValue(device, constraint.attributeName);
            if (value === undefined) {
              constraintsMatch = false;
              break;
            }
            if (constraint.distinct) {
              const previousValues = nextDistinctAttributeValues.get(constraintIndex) ?? new Set<string>();
              if (previousValues.has(value)) {
                constraintsMatch = false;
                break;
              }
              previousValues.add(value);
              nextDistinctAttributeValues.set(constraintIndex, previousValues);
            } else {
              const previousValue = nextConstraintValues.get(constraintIndex);
              if (previousValue !== undefined && previousValue !== value) {
                constraintsMatch = false;
                break;
              }
              nextConstraintValues.set(constraintIndex, value);
            }
          }
          if (!constraintsMatch) break;
        }
        if (!constraintsMatch) continue;

        const nextCounterUsage = cloneCounterUsage(counterUsage);
        const nextCapacityUsage = cloneCapacityUsage(capacityUsage);
        const selectedCounterDeviceIds = [...new Set(selectedDevices.map((device) => device.id))]
          .filter((deviceId) => !usedCounterDeviceIds.includes(deviceId) && !counterDeviceIds.includes(deviceId));
        if (selectedCounterDeviceIds.some((deviceId) => !addDeviceCounterUsage(state, nextCounterUsage, deviceId))) continue;
        const consumedByDevice = new Map<string, Map<string, CounterQuantity>>();
        let capacityMatches = true;
        for (const device of selectedDevices) {
          const consumption = capacityConsumptionForRequest(device, alternative.request);
          if (consumption === undefined || device.object.allowMultipleAllocations === true &&
            !addDeviceCapacityUsage(nextCapacityUsage, device, consumption)) {
            capacityMatches = false;
            break;
          }
          if (device.object.allowMultipleAllocations === true) consumedByDevice.set(device.id, consumption);
        }
        if (!capacityMatches) continue;

        const adminAccess = alternative.request.adminAccess === true;
        const blocking = adminAccess ? [] : selectedDevices
          .filter((device) => device.object.allowMultipleAllocations !== true)
          .map((device) => device.id);
        const nextUsed = new Set(used);
        for (const deviceId of blocking) nextUsed.add(deviceId);
        const nextUsedInClaim = new Set(usedInClaim);
        for (const device of selectedDevices) nextUsedInClaim.add(device.id);
        const nextNodeNames = selectedNodeNames === undefined
          ? new Set(selectedDevices[0]?.eligibleNodes ?? [])
          : new Set(selectedNodeNames);
        for (const device of selectedDevices.slice(1)) {
          for (const eligibleNode of [...nextNodeNames]) {
            if (!device.eligibleNodes.has(eligibleNode)) nextNodeNames.delete(eligibleNode);
          }
        }
        const previousResultsLength = selectedResults.length;
        for (const device of selectedDevices) {
          selectedResults.push({
            request: alternative.requestName,
            driver: device.driver,
            pool: device.pool,
            device: device.name,
            ...(adminAccess ? { adminAccess: true } : {}),
            ...(device.object.allowMultipleAllocations === true ? {
              shareID: randomUUID(),
              ...(consumedByDevice.get(device.id)?.size === 0 ? {} : {
                consumedCapacity: Object.fromEntries([...(consumedByDevice.get(device.id) ?? new Map())]
                  .flatMap(([name, amount]) => {
                    const quantity = counterQuantityString(amount);
                    return quantity === undefined ? [] : [[name, quantity]];
                  })),
              }),
            } : {}),
            ...(array(alternative.request.tolerations).length === 0 ? {} : {
              tolerations: structuredClone(alternative.request.tolerations),
            }),
          });
        }
        const previousBlockingLength = blockingDeviceIds.length;
        const previousCounterLength = counterDeviceIds.length;
        blockingDeviceIds.push(...blocking);
        counterDeviceIds.push(...selectedCounterDeviceIds);
        if (allocateRequest(
          requestIndex + 1,
          selectedResults,
          blockingDeviceIds,
          nextConstraintValues,
          nextDistinctAttributeValues,
          nextNodeNames,
          nextUsed,
          nextUsedInClaim,
          nextCounterUsage,
          counterDeviceIds,
          nextCapacityUsage,
        )) return true;
        selectedResults.length = previousResultsLength;
        blockingDeviceIds.length = previousBlockingLength;
        counterDeviceIds.length = previousCounterLength;
        if (budget.exhausted) return false;
      }
    }
    return false;
  };

  return allocateRequest(
    0,
    [],
    [],
    new Map(),
    new Map(),
    undefined,
    new Set(usedDevices),
    new Set(),
    initialCounterUsage,
    [],
    initialCapacityUsage,
  );
}

function nodeSelectorForNames(nodeNames: Set<string>): RecordValue | undefined {
  const values = [...nodeNames].sort();
  if (values.length === 0) return undefined;
  return {
    nodeSelectorTerms: [{
      matchFields: [{ key: "metadata.name", operator: "In", values }],
    }],
  };
}

function claimReferenceName(pod: KubernetesObject, reference: RecordValue): string | undefined {
  if (typeof reference.resourceClaimName === "string") return reference.resourceClaimName;
  if (typeof reference.name !== "string") return undefined;
  const statuses = array(record(pod.status)?.resourceClaimStatuses).map(record);
  const status = statuses.find((entry) => entry?.name === reference.name);
  return typeof status?.resourceClaimName === "string" ? status.resourceClaimName : undefined;
}

function podClaimKeys(pod: KubernetesObject): Set<string> {
  const namespace = objectNamespace(pod);
  const keys = new Set(array(record(pod.spec)?.resourceClaims).flatMap((rawReference) => {
    const reference = record(rawReference);
    const claimName = reference === undefined ? undefined : claimReferenceName(pod, reference);
    return claimName === undefined ? [] : [objectKey(namespace, claimName)];
  }));
  const extendedClaimName = record(record(pod.status)?.extendedResourceClaimStatus)?.resourceClaimName;
  if (typeof extendedClaimName === "string") keys.add(objectKey(namespace, extendedClaimName));
  return keys;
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
    if (deviceClass === undefined || deviceClass === null) continue;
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
    return [
      this.claimResource,
      this.registry.getByPlural("deviceclasses", "resource.k8s.io", "v1"),
      this.registry.getByPlural("resourceslices", "resource.k8s.io", "v1"),
      this.registry.getByPlural("devicetaintrules", "resource.k8s.io", "v1"),
    ].filter((resource): resource is ResourceDefinition => resource !== undefined);
  }

  async listState(nodes: KubernetesObject[]): Promise<DynamicResourceAllocationState> {
    const claimResource = this.claimResource;
    const classResource = this.registry.getByPlural("deviceclasses", "resource.k8s.io", "v1");
    const sliceResource = this.registry.getByPlural("resourceslices", "resource.k8s.io", "v1");
    const taintRuleResource = this.registry.getByPlural("devicetaintrules", "resource.k8s.io", "v1");
    const [claimsResult, classesResult, slicesResult, taintRulesResult] = await Promise.all([
      claimResource === undefined ? Promise.resolve(undefined) : this.store.list(claimResource),
      classResource === undefined ? Promise.resolve(undefined) : this.store.list(classResource),
      sliceResource === undefined ? Promise.resolve(undefined) : this.store.list(sliceResource),
      taintRuleResource === undefined ? Promise.resolve(undefined) : this.store.list(taintRuleResource),
    ]);
    const claims = claimsResult?.items ?? [];
    const deviceClassesByName = new Map<string, KubernetesObject>();
    for (const deviceClass of classesResult?.items ?? []) {
      const name = objectName(deviceClass);
      if (name !== undefined && deviceClass.metadata.deletionTimestamp === undefined) {
        deviceClassesByName.set(name, deviceClass);
      }
    }
    const deviceClassesByExtendedResourceName = new Map<string, KubernetesObject | null>();
    for (const deviceClass of deviceClassesByName.values()) {
      const resourceName = deviceClassExtendedResourceName(deviceClass);
      if (resourceName === undefined || !isDraExtendedResourceName(resourceName)) continue;
      if (deviceClassesByExtendedResourceName.has(resourceName)) {
        deviceClassesByExtendedResourceName.set(resourceName, null);
      } else {
        deviceClassesByExtendedResourceName.set(resourceName, deviceClass);
      }
    }
    const allocatable = allocatableDevices(slicesResult?.items ?? [], taintRulesResult?.items ?? [], nodes);
    return {
      claimsByKey: new Map(claims.flatMap((claim) => {
        const name = objectName(claim);
        return name === undefined ? [] : [[objectKey(objectNamespace(claim), name), claim] as const];
      })),
      deviceClassesByName,
      deviceClassesByExtendedResourceName,
      devices: allocatable.devices,
      devicesById: new Map(allocatable.devices.map((device) => [device.id, device])),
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

    const claimsToAllocate: Array<{
      claim: KubernetesObject;
      generatedExtendedResourceClaim?: true;
      requestMappings?: RecordValue[];
    }> = [];
    const seenClaims = new Set<string>();
    for (const reference of references) {
      const claimName = claimReferenceName(pod, reference);
      if (claimName === undefined) return undefined;
      const key = objectKey(namespace, claimName);
      if (seenClaims.has(key)) continue;
      seenClaims.add(key);
      const claim = state.claimsByKey.get(key);
      if (claim === undefined || claim.metadata.deletionTimestamp !== undefined) return undefined;
      claimsToAllocate.push({ claim });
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
        claimsToAllocate.push({
          claim,
          generatedExtendedResourceClaim: true,
          requestMappings: generated.mappings,
        });
      }
    }

    const ownClaimKeys = podClaimKeys(pod);
    const usedDevices = new Set<string>();
    const usedCounterDeviceIds: string[] = [];
    const capacityUsage: CapacityUsage = new Map();
    for (const [key, claim] of state.claimsByKey) {
      if (ownClaimKeys.has(key)) continue;
      const allocation = record(record(claim.status)?.allocation);
      if (allocation !== undefined) {
        if (!addAllocationToPlanningState(state, allocation, usedDevices, capacityUsage, usedCounterDeviceIds)) {
          return undefined;
        }
      }
    }
    const uniqueUsedCounterDeviceIds = [...new Set(usedCounterDeviceIds)];

    const budget: AllocationSearchBudget = { steps: 0, maxSteps: 100_000, exhausted: false };
    const allocateNextClaim = (
      claimIndex: number,
      allocatedDevices: Set<string>,
      allocatedCounterDeviceIds: string[],
      allocatedCapacityUsage: CapacityUsage,
      plans: DynamicResourceClaimPlan[],
    ): DynamicResourceClaimPlan[] | undefined => {
      if (claimIndex >= claimsToAllocate.length) return plans;
      const entry = claimsToAllocate[claimIndex];
      if (entry === undefined) return undefined;
      const currentAllocation = record(record(entry.claim.status)?.allocation);
      if (currentAllocation !== undefined) {
        if (!nodeSelectorMatches(currentAllocation.nodeSelector, node)) return undefined;
        const nextDevices = new Set(allocatedDevices);
        const nextCapacityUsage = cloneCapacityUsage(allocatedCapacityUsage);
        const nextCounterDeviceIds = [...allocatedCounterDeviceIds];
        if (!addAllocationToPlanningState(state, currentAllocation, nextDevices, nextCapacityUsage, nextCounterDeviceIds)) {
          return undefined;
        }
        return allocateNextClaim(
          claimIndex + 1,
          nextDevices,
          [...new Set(nextCounterDeviceIds)],
          nextCapacityUsage,
          [...plans, { claim: entry.claim, nodeName }],
        );
      }

      const deviceSpec = record(record(entry.claim.spec)?.devices) ?? {};
      const constraints = matchAttributeConstraints(deviceSpec.constraints);
      if (constraints === undefined) return undefined;
      let completedPlans: DynamicResourceClaimPlan[] | undefined;
      const found = allocateClaimWithBacktracking(
        state,
        nodeName,
        allocatedDevices,
        allocatedCounterDeviceIds,
        allocatedCapacityUsage,
        array(deviceSpec.requests),
        constraints,
        budget,
        (allocation) => {
          const nextDevices = new Set(allocatedDevices);
          for (const deviceId of allocation.deviceIds) nextDevices.add(deviceId);
          const nextCounterDeviceIds = [...new Set([...allocatedCounterDeviceIds, ...allocation.counterDeviceIds])];
          const nextCapacityUsage = cloneCapacityUsage(allocatedCapacityUsage);
          if (!addAllocationCapacityUsage(state, nextCapacityUsage, allocation.allocation)) return false;
          const plan: DynamicResourceClaimPlan = {
            claim: entry.claim,
            allocation: allocation.allocation,
            nodeName,
            ...(entry.generatedExtendedResourceClaim === true ? {
              generatedExtendedResourceClaim: true,
              requestMappings: entry.requestMappings ?? [],
            } : {}),
          };
          const remainingPlans = allocateNextClaim(
            claimIndex + 1,
            nextDevices,
            nextCounterDeviceIds,
            nextCapacityUsage,
            [...plans, plan],
          );
          if (remainingPlans === undefined) return false;
          completedPlans = remainingPlans;
          return true;
        },
      );
      return found ? completedPlans : undefined;
    };

    return allocateNextClaim(0, usedDevices, uniqueUsedCounterDeviceIds, capacityUsage, []);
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
    if (generatedPlans.length > 1) throw new Error("a Pod can have only one generated extended ResourceClaim");

    for (const plan of plans) {
      if (plan.generatedExtendedResourceClaim === true) continue;
      const claimName = objectName(plan.claim);
      if (claimName === undefined) throw new Error("ResourceClaim name is required for DRA allocation");
      const latest = await this.store.get(claimResource, objectNamespace(plan.claim), claimName);
      if (latest === undefined) throw new ApiError("Conflict", `ResourceClaim ${claimName} disappeared during scheduling`);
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
      const currentReservations = array(status.reservedFor).map(record)
        .filter((reservation): reservation is RecordValue => reservation !== undefined);
      const nextReservations = currentReservations.some((reservation) => reservation.uid === podUid)
        ? currentReservations
        : [...currentReservations, { resource: "pods", name: podName, uid: podUid }];
      if (nextReservations.length > 256) {
        throw new ApiError("Invalid", `ResourceClaim ${claimName} has reached its reservation limit`);
      }
      if (existingAllocation !== undefined && nextReservations.length === currentReservations.length) {
        state.claimsByKey.set(objectKey(objectNamespace(latest), claimName), latest);
        continue;
      }
      const resourceVersion = latest.metadata.resourceVersion;
      if (resourceVersion === undefined) throw new ApiError("Conflict", `ResourceClaim ${claimName} has no resourceVersion`);
      const updated = structuredClone(latest);
      updated.status = {
        ...status,
        ...(existingAllocation === undefined && plan.allocation === undefined ? {} : {
          allocation: existingAllocation ?? plan.allocation,
        }),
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
      const now = new Date().toISOString();
      const claim: KubernetesObject = {
        apiVersion: claimResource.apiVersion,
        kind: claimResource.kind,
        metadata: {
          name: claimName,
          namespace: objectNamespace(pod),
          uid: randomUUID(),
          creationTimestamp: now,
          annotations: { [extendedResourceClaimAnnotation]: "true" },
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
          allocation: structuredClone(generatedPlan.allocation),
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
