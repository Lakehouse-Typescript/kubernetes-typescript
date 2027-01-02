import { parallelBatch } from "../cluster/slow-start-batch.js";
import { record } from "../api/json.js";
import { createHash, randomUUID } from "node:crypto";
import { performance } from "node:perf_hooks";
import { ApiError } from "../api/errors.js";
import type { ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { UserInfo } from "../auth/authentication.js";
import type { AuthorizationAttributes } from "../auth/rbac-authorizer.js";
import type { ObjectStore, StoreChange, WatchSubscription } from "../storage/object-store.js";
import { withAbortSignal } from "../storage/abortable.js";
import { openWatch, waitForAbort } from "../storage/watch-loop.js";
import { isTruthy } from "./request-route.js";

const flowControlGroup = "flowcontrol.apiserver.k8s.io";
const flowControlVersion = "v1";
const queueWaitMs = 60_000;
const borrowingAdjustmentPeriodMs = 10_000;
const flowSchemaStatusWriteWindowMs = 60_000;
const flowSchemaStatusWritesPerWindow = 6;
const seatDemandSmoothingCoefficient = 0.977;
const minimumSeatDemandTarget = 0.001;
const minimumRequestSeats = 1;
const maximumLegacyListSeats = 10;
const maximumSizeBasedListSeats = 100;
const maximumMutatingSeats = 10;
const bytesPerSeat = 100_000;
const maximumObjectBytes = 1_500_000;
const objectsPerSeat = 100;
const estimatedRequestServiceDurationMs = 3;
const watchesPerMutationSeat = 10;
const mutationEventAdditionalDurationMs = 5;

type RecordValue = Record<string, unknown>;

export interface ApiPriorityAndFairnessOptions {
  maxRequestsInFlight?: number;
  maxMutatingRequestsInFlight?: number;
  queueWaitMs?: number;
  sizeBasedListCostEstimate?: boolean;
}

export interface ApiAdmission {
  flowSchemaUid: string;
  priorityLevelUid: string;
  release(): void;
}

export class ApiPriorityAndFairnessError extends ApiError {
  constructor(
    message: string,
    readonly flowSchemaUid: string,
    readonly priorityLevelUid: string,
  ) {
    super("TooManyRequests", message, { retryAfterSeconds: 1 });
  }
}

interface QueueSettings {
  queues: number;
  handSize: number;
  queueLengthLimit: number;
}

interface QueuedRequest {
  flowId: string;
  schema: KubernetesObject;
  priorityLevel: KubernetesObject;
  seats: number;
  work: RequestWorkEstimate;
  enqueuedAt: number;
  arrivalR: number;
  queueIndex: number;
  signal: AbortSignal;
  resolve(admission: ApiAdmission): void;
  reject(error: ApiError): void;
  onAbort: () => void;
  timeout: ReturnType<typeof setTimeout>;
}

interface RequestWorkEstimate {
  initialSeats: number;
  finalSeats: number;
  additionalLatencyMs: number;
}

class QueueShard {
  private readonly requests: QueuedRequest[] = [];
  size = 0;
  waitingSeats = 0;
  waitingWork = 0;
  activeRequests = 0;
  activeSeats = 0;
  nextDispatchR = 0;

  enqueue(request: QueuedRequest): void {
    this.requests.push(request);
    this.size += 1;
    this.waitingSeats += request.seats;
    this.waitingWork += requestWork(request);
  }

  peek(): QueuedRequest | undefined {
    return this.requests[0];
  }

  dequeue(): QueuedRequest | undefined {
    const request = this.requests.shift();
    if (request === undefined) return undefined;
    this.size -= 1;
    this.waitingSeats -= request.seats;
    this.waitingWork = Math.max(0, this.waitingWork - requestWork(request));
    return request;
  }

  remove(request: QueuedRequest): boolean {
    const index = this.requests.indexOf(request);
    if (index < 0) return false;
    this.requests.splice(index, 1);
    this.size -= 1;
    this.waitingSeats -= request.seats;
    this.waitingWork = Math.max(0, this.waitingWork - requestWork(request));
    return true;
  }
}

interface DispatchCandidate {
  queueIndex: number;
  request: QueuedRequest;
}

function workEstimate(initialSeats: number, finalSeats = 0, additionalLatencyMs = 0): RequestWorkEstimate {
  return { initialSeats, finalSeats, additionalLatencyMs };
}

function watchKey(group: string, resource: string, namespace: string, name: string): string {
  return JSON.stringify([group, resource, namespace, name]);
}

function requestWork(request: QueuedRequest): number {
  return request.work.initialSeats * estimatedRequestServiceDurationMs +
    request.work.finalSeats * request.work.additionalLatencyMs;
}

class PriorityQueue {
  private readonly shards = new Map<number, QueueShard>();
  private queued = 0;
  private waitingSeats = 0;
  private settings: QueueSettings;
  private enqueueSequence = 0;
  private robinIndex = -1;
  private currentR = 0;
  private lastRealTime = performance.now();
  private concurrencyLimit = 0;

  constructor(settings: QueueSettings) {
    this.settings = settings;
  }

  get size(): number {
    return this.queued;
  }

  get seatCount(): number {
    return this.waitingSeats;
  }

  configure(settings: QueueSettings): void {
    this.syncVirtualTime();
    this.settings = settings;
  }

  setConcurrencyLimit(limit: number): void {
    this.syncVirtualTime();
    this.concurrencyLimit = Math.max(0, limit);
  }

  enqueue(request: QueuedRequest, atConcurrencyLimit: boolean): boolean {
    this.syncVirtualTime();
    const hand = this.shardHand(request.flowId);
    if (hand.length === 0) return false;
    const offset = this.enqueueSequence++ % hand.length;
    let selected: number | undefined;
    let minimumWork = Number.POSITIVE_INFINITY;
    for (let index = 0; index < hand.length; index += 1) {
      const queueIndex = hand[(offset + index) % hand.length];
      if (queueIndex === undefined) continue;
      const waitingWork = this.shards.get(queueIndex)?.waitingWork ?? 0;
      if (waitingWork < minimumWork) {
        minimumWork = waitingWork;
        selected = queueIndex;
      }
    }
    if (selected === undefined) return false;
    let shard = this.shards.get(selected);
    if (shard === undefined) {
      shard = new QueueShard();
      this.shards.set(selected, shard);
    }
    if (atConcurrencyLimit && shard.size >= this.settings.queueLengthLimit) return false;
    if (shard.size === 0 && shard.activeRequests === 0) shard.nextDispatchR = this.currentR;
    request.queueIndex = selected;
    request.arrivalR = this.currentR;
    shard.enqueue(request);
    this.boundNextDispatch(shard);
    this.queued += 1;
    this.waitingSeats += request.seats;
    return true;
  }

  peekNextDispatch(): DispatchCandidate | undefined {
    this.syncVirtualTime();
    const queueIndexes = [...this.shards.keys()].sort((left, right) => left - right);
    if (queueIndexes.length === 0) return undefined;
    const start = queueIndexes.findIndex((index) => index > this.robinIndex);
    const orderedIndexes = start <= 0
      ? [...queueIndexes.slice(start < 0 ? 0 : start), ...queueIndexes.slice(0, start < 0 ? 0 : start)]
      : [...queueIndexes.slice(start), ...queueIndexes.slice(0, start)];
    let selected: DispatchCandidate | undefined;
    let minimumFinish = Number.POSITIVE_INFINITY;
    for (const queueIndex of orderedIndexes) {
      const shard = this.shards.get(queueIndex);
      const request = shard?.peek();
      if (shard === undefined || request === undefined) continue;
      const virtualFinish = shard.nextDispatchR + requestWork(request);
      if (virtualFinish < minimumFinish) {
        minimumFinish = virtualFinish;
        selected = { queueIndex, request };
      }
    }
    return selected;
  }

  dequeue(queueIndex: number): QueuedRequest | undefined {
    this.syncVirtualTime();
    const shard = this.shards.get(queueIndex);
    const request = shard?.dequeue();
    if (shard !== undefined && request !== undefined) {
      this.queued -= 1;
      this.waitingSeats -= request.seats;
      shard.activeRequests += 1;
      shard.activeSeats += request.seats;
      shard.nextDispatchR += requestWork(request);
      this.boundNextDispatch(shard);
      this.robinIndex = queueIndex;
    }
    return request;
  }

  remove(request: QueuedRequest): boolean {
    this.syncVirtualTime();
    const shard = this.shards.get(request.queueIndex);
    const removed = shard?.remove(request) ?? false;
    if (removed) {
      this.queued -= 1;
      this.waitingSeats -= request.seats;
      if (shard !== undefined) this.boundNextDispatch(shard);
    }
    return removed;
  }

  finish(
    queueIndex: number,
    seats: number,
    finalSeats: number,
    initialSeats: number,
    actualServiceDurationMs: number,
  ): void {
    this.syncVirtualTime();
    const shard = this.shards.get(queueIndex);
    if (shard === undefined) return;
    shard.activeRequests = Math.max(0, shard.activeRequests - 1);
    shard.activeSeats = Math.max(0, shard.activeSeats - seats + finalSeats);
    shard.nextDispatchR -= initialSeats * (estimatedRequestServiceDurationMs - actualServiceDurationMs);
    this.boundNextDispatch(shard);
  }

  releaseSeatHold(queueIndex: number, seats: number): void {
    this.syncVirtualTime();
    const shard = this.shards.get(queueIndex);
    if (shard === undefined) return;
    shard.activeSeats = Math.max(0, shard.activeSeats - seats);
    this.boundNextDispatch(shard);
  }

  private boundNextDispatch(shard: QueueShard): void {
    const oldestWaiting = shard.peek();
    if (oldestWaiting !== undefined && shard.nextDispatchR < oldestWaiting.arrivalR) {
      shard.nextDispatchR = oldestWaiting.arrivalR;
    }
  }

  private syncVirtualTime(now = performance.now()): void {
    const elapsed = Math.max(0, now - this.lastRealTime);
    if (elapsed > 0) {
      let activeQueues = 0;
      let seatsRequested = 0;
      for (const shard of this.shards.values()) {
        seatsRequested += shard.activeSeats + shard.waitingSeats;
        if (shard.size > 0 || shard.activeRequests > 0 || shard.activeSeats > 0) activeQueues += 1;
      }
      if (activeQueues > 0) {
        const virtualTimeRatio = Math.min(seatsRequested, this.concurrencyLimit) / activeQueues;
        this.currentR += virtualTimeRatio * elapsed;
      }
    }
    this.lastRealTime = now;
  }

  private shardHand(flowId: string): number[] {
    const count = this.settings.queues;
    const handSize = Math.min(this.settings.handSize, count);
    const digest = createHash("sha256").update(flowId).digest();
    let hashValue = digest.readBigUInt64LE(0);
    const remainders: number[] = [];
    for (let index = 0; index < handSize; index += 1) {
      const remainingCards = BigInt(count - index);
      const nextHashValue = hashValue / remainingCards;
      remainders.push(Number(hashValue - remainingCards * nextHashValue));
      hashValue = nextHashValue;
    }
    return remainders.map((remainder, index) => {
      let card = remainder;
      for (let previous = index; previous > 0; previous -= 1) {
        const previousRemainder = remainders[previous - 1];
        if (previousRemainder !== undefined && card >= previousRemainder) card += 1;
      }
      return card;
    });
  }
}

interface PriorityLevelRuntime {
  name: string;
  config: KubernetesObject;
  queue: PriorityQueue;
  exempt: boolean;
  quiescing: boolean;
  initializedLimits: boolean;
  active: number;
  activeSeats: number;
  nominalSeats: number;
  lendableSeats: number;
  minimumSeats: number;
  maximumSeats: number;
  currentSeats: number;
  seatDemandLastAt: number;
  seatDemandIntegral: number;
  seatDemandSquaredIntegral: number;
  seatDemandElapsed: number;
  seatDemandHighWatermark: number;
  averageSeatDemand: number;
  seatDemandStdDev: number;
  smoothedSeatDemand: number;
  dispatchOrder: number;
}

interface ClassifiedRequest {
  schema: KubernetesObject;
  priorityLevelName: string;
  distinguisher: string;
}


function objectName(value: KubernetesObject): string {
  return value.metadata.name ?? "";
}

function objectUid(value: KubernetesObject): string {
  return value.metadata.uid ?? objectName(value);
}

function strings(value: unknown): string[] {
  return Array.isArray(value) ? value.filter((entry): entry is string => typeof entry === "string") : [];
}

function matchesAny(patterns: string[], value: string): boolean {
  return patterns.includes("*") || patterns.includes(value);
}

function matchesSubject(subjectValue: unknown, user: UserInfo): boolean {
  const subject = record(subjectValue);
  if (subject === undefined) return false;
  if (subject.kind === "User") {
    const name = record(subject.user)?.name;
    return typeof name === "string" && (name === "*" || name === user.username);
  }
  if (subject.kind === "Group") {
    const name = record(subject.group)?.name;
    return typeof name === "string" && (name === "*" || user.groups.includes(name));
  }
  if (subject.kind === "ServiceAccount") {
    const serviceAccount = record(subject.serviceAccount);
    const namespace = serviceAccount?.namespace;
    const name = serviceAccount?.name;
    if (typeof namespace !== "string" || typeof name !== "string") return false;
    const prefix = "system:serviceaccount:" + namespace + ":";
    return user.username.startsWith(prefix) && (name === "*" || user.username.slice(prefix.length) === name);
  }
  return false;
}

function matchesNonResourceRule(rule: RecordValue, attributes: AuthorizationAttributes): boolean {
  const url = attributes.nonResourceURL;
  if (url === undefined || !matchesAny(strings(rule.verbs), attributes.verb)) return false;
  return strings(rule.nonResourceURLs).some((pattern) => {
    if (pattern === "*" || pattern === url) return true;
    const prefix = pattern.endsWith("*") ? pattern.slice(0, -1) : pattern;
    return url.startsWith(prefix.endsWith("/") ? prefix : prefix + "/");
  });
}

function matchesResourceRule(rule: RecordValue, attributes: AuthorizationAttributes): boolean {
  if (attributes.nonResourceURL !== undefined) return false;
  const group = attributes.group ?? "";
  const fullResource = attributes.subresource === undefined
    ? attributes.resource ?? ""
    : (attributes.resource ?? "") + "/" + attributes.subresource;
  if (!matchesAny(strings(rule.verbs), attributes.verb)) return false;
  if (!matchesAny(strings(rule.apiGroups), group)) return false;
  if (!matchesAny(strings(rule.resources), fullResource)) return false;
  if (!attributes.namespace) return rule.clusterScope === true;
  return matchesAny(strings(rule.namespaces), attributes.namespace);
}

function matchesPolicyRule(ruleValue: unknown, user: UserInfo, attributes: AuthorizationAttributes): boolean {
  const rule = record(ruleValue);
  if (rule === undefined) return false;
  if (!Array.isArray(rule.subjects) || !rule.subjects.some((subject) => matchesSubject(subject, user))) return false;
  const resourceRules = Array.isArray(rule.resourceRules) ? rule.resourceRules : [];
  const nonResourceRules = Array.isArray(rule.nonResourceRules) ? rule.nonResourceRules : [];
  return resourceRules.some((candidate) => {
    const value = record(candidate);
    return value !== undefined && matchesResourceRule(value, attributes);
  }) || nonResourceRules.some((candidate) => {
    const value = record(candidate);
    return value !== undefined && matchesNonResourceRule(value, attributes);
  });
}

function queueSettings(priorityLevel: KubernetesObject): QueueSettings {
  const spec = record(priorityLevel.spec);
  const limited = record(spec?.limited);
  const response = record(limited?.limitResponse);
  const queuing = record(response?.queuing);
  const queues = Math.max(1, Math.floor(typeof queuing?.queues === "number" ? queuing.queues : 64));
  return {
    queues,
    handSize: Math.min(queues, Math.max(1, Math.floor(typeof queuing?.handSize === "number" ? queuing.handSize : 8))),
    queueLengthLimit: Math.max(1, Math.floor(typeof queuing?.queueLengthLimit === "number" ? queuing.queueLengthLimit : 50)),
  };
}

function isExempt(priorityLevel: KubernetesObject): boolean {
  return record(priorityLevel.spec)?.type === "Exempt";
}

function usesQueue(priorityLevel: KubernetesObject): boolean {
  const limited = record(record(priorityLevel.spec)?.limited);
  return record(limited?.limitResponse)?.type === "Queue";
}

function concurrencyShares(priorityLevel: KubernetesObject): number {
  const spec = record(priorityLevel.spec);
  const limited = record(record(priorityLevel.spec)?.limited);
  const exempt = record(spec?.exempt);
  const shares = isExempt(priorityLevel) ? exempt?.nominalConcurrencyShares : limited?.nominalConcurrencyShares;
  if (typeof shares !== "number" || !Number.isFinite(shares)) return isExempt(priorityLevel) ? 0 : 30;
  return Math.max(0, shares);
}

function lendablePercent(priorityLevel: KubernetesObject): number {
  const spec = record(priorityLevel.spec);
  const config = isExempt(priorityLevel) ? record(spec?.exempt) : record(spec?.limited);
  const percent = config?.lendablePercent;
  return typeof percent === "number" && Number.isFinite(percent) ? Math.max(0, Math.min(100, percent)) : 0;
}

function borrowingLimit(priorityLevel: KubernetesObject, nominalSeats: number, serverSeats: number): number {
  const spec = record(priorityLevel.spec);
  const config = isExempt(priorityLevel) ? record(spec?.exempt) : record(spec?.limited);
  const percent = config?.borrowingLimitPercent;
  if (typeof percent !== "number" || !Number.isFinite(percent)) return serverSeats;
  return Math.max(0, Math.round(nominalSeats * percent / 100));
}

interface SeatAllocationItem {
  target: number;
  lowerBound: number;
  upperBound: number;
}

function allocateSeats(requiredSum: number, items: SeatAllocationItem[]): number[] | undefined {
  const targets = items.map((item) => Math.max(minimumSeatDemandTarget, item.target));
  const lowerSum = items.reduce((sum, item) => sum + item.lowerBound, 0);
  const upperSum = items.reduce((sum, item) => sum + item.upperBound, 0);
  if (requiredSum < lowerSum - 1e-7 || requiredSum > upperSum + 1e-7) return undefined;
  if (Math.abs(requiredSum - lowerSum) <= 1e-7) return items.map((item) => item.lowerBound);
  if (Math.abs(requiredSum - upperSum) <= 1e-7) return items.map((item) => item.upperBound);

  let low = 0;
  let high = Math.max(...items.map((item, index) => item.upperBound / targets[index]!));
  for (let iteration = 0; iteration < 80; iteration += 1) {
    const proportion = (low + high) / 2;
    const sum = items.reduce((total, item, index) =>
      total + Math.max(item.lowerBound, Math.min(item.upperBound, proportion * targets[index]!)), 0);
    if (sum < requiredSum) low = proportion;
    else high = proportion;
  }
  const proportion = (low + high) / 2;
  return items.map((item, index) =>
    Math.max(item.lowerBound, Math.min(item.upperBound, proportion * targets[index]!)),
  );
}

function defaultPriorityLevel(name: string, spec: RecordValue): KubernetesObject {
  const now = new Date().toISOString();
  return {
    apiVersion: flowControlGroup + "/" + flowControlVersion,
    kind: "PriorityLevelConfiguration",
    metadata: {
      name,
      uid: randomUUID(),
      creationTimestamp: now,
      labels: { "kubernetes.io/bootstrapping": "apf-defaults" },
      annotations: { "apf.kubernetes.io/autoupdate-spec": "true" },
    },
    spec,
  };
}

function groupSubject(name: string): RecordValue {
  return { kind: "Group", group: { name } };
}

function userSubject(name: string): RecordValue {
  return { kind: "User", user: { name } };
}

function serviceAccountSubject(namespace: string, name: string): RecordValue {
  return { kind: "ServiceAccount", serviceAccount: { namespace, name } };
}

function resourceRule(
  verbs: string[],
  apiGroups: string[],
  resources: string[],
  options: { clusterScope?: boolean; namespaces?: string[] } = {},
): RecordValue {
  return {
    verbs,
    apiGroups,
    resources,
    ...(options.clusterScope === undefined ? {} : { clusterScope: options.clusterScope }),
    ...(options.namespaces === undefined ? {} : { namespaces: options.namespaces }),
  };
}

function allResourceAndNonResourceRules(): RecordValue[] {
  return [
    { resourceRules: [resourceRule(["*"], ["*"], ["*"], { clusterScope: true, namespaces: ["*"] })] },
    { nonResourceRules: [{ verbs: ["*"], nonResourceURLs: ["*"] }] },
  ];
}

function defaultFlowSchema(
  name: string,
  priorityLevelName: string,
  matchingPrecedence: number,
  subjects: RecordValue[],
  rules: RecordValue[],
  distinguisher?: "ByUser" | "ByNamespace",
): KubernetesObject {
  const now = new Date().toISOString();
  return {
    apiVersion: flowControlGroup + "/" + flowControlVersion,
    kind: "FlowSchema",
    metadata: {
      name,
      uid: randomUUID(),
      creationTimestamp: now,
      labels: { "kubernetes.io/bootstrapping": "apf-defaults" },
      annotations: { "apf.kubernetes.io/autoupdate-spec": "true" },
    },
    spec: {
      priorityLevelConfiguration: { name: priorityLevelName },
      matchingPrecedence,
      ...(distinguisher === undefined ? {} : { distinguisherMethod: { type: distinguisher } }),
      rules: rules.map((rule) => ({ subjects, ...rule })),
    },
  };
}

function defaultPriorityLevels(): KubernetesObject[] {
  return [
    defaultPriorityLevel("exempt", { type: "Exempt", exempt: { nominalConcurrencyShares: 0, lendablePercent: 0 } }),
    defaultPriorityLevel("catch-all", {
      type: "Limited",
      limited: { nominalConcurrencyShares: 5, lendablePercent: 0, limitResponse: { type: "Reject" } },
    }),
    defaultPriorityLevel("system", {
      type: "Limited",
      limited: { nominalConcurrencyShares: 30, lendablePercent: 33, limitResponse: { type: "Queue", queuing: { queues: 64, handSize: 6, queueLengthLimit: 50 } } },
    }),
    defaultPriorityLevel("node-high", {
      type: "Limited",
      limited: { nominalConcurrencyShares: 40, lendablePercent: 25, limitResponse: { type: "Queue", queuing: { queues: 64, handSize: 6, queueLengthLimit: 50 } } },
    }),
    defaultPriorityLevel("leader-election", {
      type: "Limited",
      limited: { nominalConcurrencyShares: 10, lendablePercent: 0, limitResponse: { type: "Queue", queuing: { queues: 16, handSize: 4, queueLengthLimit: 50 } } },
    }),
    defaultPriorityLevel("workload-high", {
      type: "Limited",
      limited: { nominalConcurrencyShares: 40, lendablePercent: 50, limitResponse: { type: "Queue", queuing: { queues: 128, handSize: 6, queueLengthLimit: 50 } } },
    }),
    defaultPriorityLevel("workload-low", {
      type: "Limited",
      limited: { nominalConcurrencyShares: 100, lendablePercent: 90, limitResponse: { type: "Queue", queuing: { queues: 128, handSize: 6, queueLengthLimit: 50 } } },
    }),
    defaultPriorityLevel("global-default", {
      type: "Limited",
      limited: { nominalConcurrencyShares: 20, lendablePercent: 50, limitResponse: { type: "Queue", queuing: { queues: 128, handSize: 6, queueLengthLimit: 50 } } },
    }),
  ];
}

function defaultFlowSchemas(): KubernetesObject[] {
  const authenticatedSubjects = [groupSubject("system:authenticated"), groupSubject("system:unauthenticated")];
  const anyRequest = allResourceAndNonResourceRules();
  return [
    defaultFlowSchema("exempt", "exempt", 1, [groupSubject("system:masters")], anyRequest),
    defaultFlowSchema("probes", "exempt", 2, authenticatedSubjects, [
      { nonResourceRules: [{ verbs: ["get"], nonResourceURLs: ["/healthz", "/readyz", "/livez"] }] },
    ]),
    defaultFlowSchema("system-leader-election", "leader-election", 100, [
      userSubject("system:kube-controller-manager"),
      userSubject("system:kube-scheduler"),
      serviceAccountSubject("kube-system", "kube-controller-manager"),
      serviceAccountSubject("kube-system", "kube-scheduler"),
    ], [
      { resourceRules: [resourceRule(["get", "create", "update"], ["coordination.k8s.io"], ["leases"], { namespaces: ["*"] })] },
    ], "ByUser"),
    defaultFlowSchema("system-node-high", "node-high", 400, [groupSubject("system:nodes")], [
      { resourceRules: [
        resourceRule(["*"], [""], ["nodes", "nodes/status"], { clusterScope: true }),
        resourceRule(["*"], ["coordination.k8s.io"], ["leases"], { namespaces: ["*"] }),
      ] },
    ], "ByUser"),
    defaultFlowSchema("system-nodes", "system", 500, [groupSubject("system:nodes")], anyRequest, "ByUser"),
    defaultFlowSchema("kube-controller-manager", "workload-high", 800, [userSubject("system:kube-controller-manager")], anyRequest, "ByNamespace"),
    defaultFlowSchema("kube-scheduler", "workload-high", 800, [userSubject("system:kube-scheduler")], anyRequest, "ByNamespace"),
    defaultFlowSchema("kube-system-service-accounts", "workload-high", 900, [groupSubject("system:serviceaccounts:kube-system")], anyRequest, "ByNamespace"),
    defaultFlowSchema("service-accounts", "workload-low", 9_000, [groupSubject("system:serviceaccounts")], anyRequest, "ByUser"),
    defaultFlowSchema("global-default", "global-default", 9_900, authenticatedSubjects, anyRequest, "ByUser"),
    defaultFlowSchema("catch-all", "catch-all", 10_000, authenticatedSubjects, anyRequest, "ByUser"),
  ];
}

export function mandatoryFlowControlSpec(
  kind: "FlowSchema" | "PriorityLevelConfiguration",
  name: string,
): RecordValue | undefined {
  if (name !== "exempt" && name !== "catch-all") return undefined;
  const defaults = kind === "FlowSchema" ? defaultFlowSchemas() : defaultPriorityLevels();
  const object = defaults.find((candidate) => objectName(candidate) === name);
  const spec = record(object?.spec);
  return spec === undefined ? undefined : structuredClone(spec);
}

export function isMandatoryFlowControlObject(kind: string, name: string): boolean {
  return (kind === "FlowSchema" || kind === "PriorityLevelConfiguration") &&
    (name === "exempt" || name === "catch-all");
}

export async function bootstrapApiPriorityAndFairness(store: ObjectStore, registry: ResourceRegistry): Promise<void> {
  const priorityLevels = registry.getByPlural("prioritylevelconfigurations", flowControlGroup, flowControlVersion);
  const flowSchemas = registry.getByPlural("flowschemas", flowControlGroup, flowControlVersion);
  if (priorityLevels === undefined || flowSchemas === undefined) return;
  for (const [resource, defaults] of [[priorityLevels, defaultPriorityLevels()], [flowSchemas, defaultFlowSchemas()]] as const) {
    await parallelBatch(defaults.length, async (index) => {
      const object = defaults[index]!;
      const name = object.metadata.name;
      if (name === undefined || await store.get(resource, undefined, name) !== undefined) return;
      try {
        await store.create(resource, object);
      } catch (error) {
        if (!(error instanceof ApiError) || error.reason !== "AlreadyExists") throw error;
      }
    });
  }
}

export class ApiPriorityAndFairness {
  private readonly maxSeats: number;
  private readonly waitMs: number;
  private readonly sizeBasedListCostEstimate: boolean;
  private readonly flowSchemas = new Map<string, KubernetesObject>();
  private readonly priorityLevels = new Map<string, KubernetesObject>();
  private readonly levels = new Map<string, PriorityLevelRuntime>();
  private readonly subscriptions = new Set<WatchSubscription>();
  private readonly watchCounts = new Map<string, number>();
  private readonly pendingFlowSchemaStatuses = new Set<string>();
  private readonly flowSchemaStatusRetries = new Map<string, ReturnType<typeof setTimeout>>();
  private readonly flowSchemaStatusWrites = new Map<string, number[]>();
  private flowSchemaStatusTask: Promise<void> | undefined;
  private watcherTasks: Promise<void>[] = [];
  private rebalanceTimer: ReturnType<typeof setInterval> | undefined;
  private nominalSeatsSum = 0;
  private dispatchSequence = 0;
  private closing = false;
  private readonly shutdown = new AbortController();

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    options: ApiPriorityAndFairnessOptions = {},
  ) {
    const maxRequestsInFlight = options.maxRequestsInFlight ?? 400;
    const maxMutatingRequestsInFlight = options.maxMutatingRequestsInFlight ?? 200;
    if (!Number.isSafeInteger(maxRequestsInFlight) || maxRequestsInFlight < 0 ||
        !Number.isSafeInteger(maxMutatingRequestsInFlight) || maxMutatingRequestsInFlight < 0 ||
        !Number.isSafeInteger(maxRequestsInFlight + maxMutatingRequestsInFlight) ||
        maxRequestsInFlight + maxMutatingRequestsInFlight <= 0) {
      throw new Error("APF inflight settings must be non-negative integers with a positive sum");
    }
    this.maxSeats = maxRequestsInFlight + maxMutatingRequestsInFlight;
    this.sizeBasedListCostEstimate = options.sizeBasedListCostEstimate ?? true;
    this.waitMs = Number.isSafeInteger(options.queueWaitMs) && (options.queueWaitMs ?? 0) > 0
      ? options.queueWaitMs ?? queueWaitMs
      : queueWaitMs;
  }

  async initialize(): Promise<void> {
    const flowSchemas = this.registry.getByPlural("flowschemas", flowControlGroup, flowControlVersion);
    const priorityLevels = this.registry.getByPlural("prioritylevelconfigurations", flowControlGroup, flowControlVersion);
    if (flowSchemas === undefined || priorityLevels === undefined) return;
    const [flowSchemaSnapshot, priorityLevelSnapshot] = await Promise.all([
      this.store.list(flowSchemas),
      this.store.list(priorityLevels),
    ]);
    this.replaceObjects(this.flowSchemas, flowSchemaSnapshot.items);
    this.replaceObjects(this.priorityLevels, priorityLevelSnapshot.items);
    this.recomputeLimits();
    for (const name of this.flowSchemas.keys()) this.scheduleFlowSchemaStatus(name);
    this.rebalanceTimer = setInterval(() => this.rebalanceLimits(), borrowingAdjustmentPeriodMs);
    this.rebalanceTimer.unref();
    this.watcherTasks = [
      this.watchResource(flowSchemas, flowSchemaSnapshot.revision, this.flowSchemas),
      this.watchResource(priorityLevels, priorityLevelSnapshot.revision, this.priorityLevels),
    ];
  }

  async admit(user: UserInfo, attributes: AuthorizationAttributes, signal: AbortSignal, requestUrl?: URL): Promise<ApiAdmission> {
    if (signal.aborted) throw new ApiError("Timeout", "the request was canceled while waiting for API priority and fairness admission");
    const classification = this.classify(user, attributes);
    const priorityLevel = this.priorityLevels.get(classification.priorityLevelName) ?? this.syntheticCatchAll();
    const name = objectName(priorityLevel);
    const state = this.levelState(name, priorityLevel);
    this.dispatchPending();
    // Exempt traffic must remain available when storage-backed estimates are slow.
    if (isExempt(priorityLevel)) return this.grant(state, classification.schema, priorityLevel, workEstimate(minimumRequestSeats));
    let work: RequestWorkEstimate;
    try {
      work = await withAbortSignal(this.estimateWork(state, priorityLevel, attributes, requestUrl), signal);
    } catch (error) {
      if (signal.aborted) throw new ApiError("Timeout", "the request was canceled while waiting for API priority and fairness admission");
      throw error;
    }
    const seats = Math.max(work.initialSeats, work.finalSeats);
    if (signal.aborted) throw new ApiError("Timeout", "the request was canceled while waiting for API priority and fairness admission");
    this.dispatchPending();
    if (!usesQueue(priorityLevel)) {
      if (state.queue.size === 0 && this.canAcquire(state, seats)) {
        return this.grant(state, classification.schema, priorityLevel, work);
      }
      throw this.overloaded(name, classification.schema, priorityLevel);
    }

    return await new Promise<ApiAdmission>((resolve, reject) => {
      const request = {} as QueuedRequest;
      const onAbort = (): void => {
        this.integrateSeatDemand(state);
        if (!state.queue.remove(request)) return;
        this.noteSeatDemandPeak(state);
        clearTimeout(request.timeout);
        this.syncQueue(state, priorityLevel);
        reject(new ApiError("Timeout", "the request was canceled while waiting for API priority and fairness admission"));
        this.retireQuiescentLevel(state);
        this.dispatchPending();
      };
      const timeout = setTimeout(() => {
        this.integrateSeatDemand(state);
        if (!state.queue.remove(request)) return;
        this.noteSeatDemandPeak(state);
        signal.removeEventListener("abort", onAbort);
        this.syncQueue(state, priorityLevel);
        reject(this.overloaded(name, classification.schema, priorityLevel));
        this.retireQuiescentLevel(state);
        this.dispatchPending();
      }, this.waitMs);
      Object.assign(request, {
        flowId: classification.schema.metadata.name + "\u0000" + classification.distinguisher,
        schema: classification.schema,
        priorityLevel,
        seats,
        work,
        enqueuedAt: Date.now(),
        arrivalR: 0,
        queueIndex: -1,
        signal,
        resolve,
        reject,
        onAbort,
        timeout,
      } satisfies QueuedRequest);
      signal.addEventListener("abort", onAbort, { once: true });
      this.integrateSeatDemand(state);
      if (!state.queue.enqueue(request, state.activeSeats >= state.currentSeats)) {
        clearTimeout(timeout);
        signal.removeEventListener("abort", onAbort);
        reject(this.overloaded(name, classification.schema, priorityLevel));
        return;
      }
      this.noteSeatDemandPeak(state);
      this.dispatchPending();
    });
  }

  async close(): Promise<void> {
    this.closing = true;
    this.shutdown.abort();
    if (this.rebalanceTimer !== undefined) clearInterval(this.rebalanceTimer);
    for (const timer of this.flowSchemaStatusRetries.values()) clearTimeout(timer);
    this.flowSchemaStatusRetries.clear();
    for (const subscription of this.subscriptions) subscription.close();
    this.subscriptions.clear();
    await Promise.all(this.watcherTasks);
    await this.flowSchemaStatusTask;
  }

  registerWatch(
    group: string,
    resource: string,
    namespace: string | undefined,
    name: string | undefined,
    podNodeName: string | undefined,
  ): () => void {
    if (resource === "pods" && podNodeName !== undefined && podNodeName !== "") return () => undefined;
    const key = watchKey(group, resource, namespace ?? "", name ?? "");
    this.watchCounts.set(key, (this.watchCounts.get(key) ?? 0) + 1);
    let registered = true;
    return () => {
      if (!registered) return;
      registered = false;
      const count = this.watchCounts.get(key) ?? 0;
      if (count <= 1) this.watchCounts.delete(key);
      else this.watchCounts.set(key, count - 1);
    };
  }

  private classify(user: UserInfo, attributes: AuthorizationAttributes): ClassifiedRequest {
    const candidates = [...this.flowSchemas.values()].sort((left, right) => {
      const leftSpec = record(left.spec);
      const rightSpec = record(right.spec);
      const leftPrecedence = typeof leftSpec?.matchingPrecedence === "number" ? leftSpec.matchingPrecedence : 1_000;
      const rightPrecedence = typeof rightSpec?.matchingPrecedence === "number" ? rightSpec.matchingPrecedence : 1_000;
      const precedence = leftPrecedence - rightPrecedence;
      if (precedence !== 0) return precedence;
      const leftName = objectName(left);
      const rightName = objectName(right);
      return leftName < rightName ? -1 : leftName > rightName ? 1 : 0;
    });
    for (const schema of candidates) {
      const spec = record(schema.spec);
      const reference = record(spec?.priorityLevelConfiguration);
      const priorityLevelName = reference?.name;
      if (typeof priorityLevelName !== "string" || !this.priorityLevels.has(priorityLevelName)) continue;
      const rules = Array.isArray(spec?.rules) ? spec.rules : [];
      if (!rules.some((rule) => matchesPolicyRule(rule, user, attributes))) continue;
      const distinguisherType = record(spec?.distinguisherMethod)?.type;
      const distinguisher = distinguisherType === "ByUser"
        ? user.username
        : distinguisherType === "ByNamespace"
          ? attributes.namespace ?? ""
          : "";
      return { schema, priorityLevelName, distinguisher };
    }
    const fallback = this.flowSchemas.get("catch-all") ?? this.syntheticCatchAllFlowSchema();
    return { schema: fallback, priorityLevelName: "catch-all", distinguisher: user.username };
  }

  private levelState(name: string, priorityLevel: KubernetesObject): PriorityLevelRuntime {
    let state = this.levels.get(name);
    if (state === undefined) {
      state = {
        name,
        config: priorityLevel,
        queue: new PriorityQueue(queueSettings(priorityLevel)),
        exempt: isExempt(priorityLevel),
        quiescing: false,
        initializedLimits: false,
        active: 0,
        activeSeats: 0,
        nominalSeats: 1,
        lendableSeats: 0,
        minimumSeats: 0,
        maximumSeats: 1,
        currentSeats: 0,
        seatDemandLastAt: performance.now(),
        seatDemandIntegral: 0,
        seatDemandSquaredIntegral: 0,
        seatDemandElapsed: 0,
        seatDemandHighWatermark: 0,
        averageSeatDemand: 0,
        seatDemandStdDev: 0,
        smoothedSeatDemand: 0,
        dispatchOrder: 0,
      };
      this.levels.set(name, state);
    }
    state.config = priorityLevel;
    state.exempt = isExempt(priorityLevel);
    this.syncQueue(state, priorityLevel);
    return state;
  }

  private async estimateWork(
    state: PriorityLevelRuntime,
    priorityLevel: KubernetesObject,
    attributes: AuthorizationAttributes,
    requestUrl: URL | undefined,
  ): Promise<RequestWorkEstimate> {
    if ((attributes.verb !== "list" && attributes.verb !== "watch") ||
        requestUrl === undefined || attributes.resource === undefined) {
      return this.estimateMutationWork(state, priorityLevel, attributes);
    }

    const maximum = this.maximumSeatDemand(state, priorityLevel,
      this.sizeBasedListCostEstimate ? maximumSizeBasedListSeats : maximumLegacyListSeats);
    const listLimit = requestUrl.searchParams.get("limit");
    let requestedLimit = 0;
    if (listLimit !== null) {
      if (!/^\d+$/.test(listLimit)) return workEstimate(maximum);
      const parsedLimit = Number(listLimit);
      if (!Number.isSafeInteger(parsedLimit)) requestedLimit = Number.MAX_SAFE_INTEGER;
      else requestedLimit = parsedLimit;
    }

    const resourceVersion = requestUrl.searchParams.get("resourceVersion") ?? "";
    const resourceVersionMatch = requestUrl.searchParams.get("resourceVersionMatch") ?? "";
    if (resourceVersionMatch !== "" && resourceVersionMatch !== "Exact" && resourceVersionMatch !== "NotOlderThan") {
      return workEstimate(maximum);
    }
    const continuation = requestUrl.searchParams.get("continue") ?? "";
    const readFromCache = attributes.verb === "watch"
      ? true
      : resourceVersionMatch === "NotOlderThan"
        ? true
        : resourceVersionMatch === "Exact" || continuation !== ""
          ? false
          : !(requestedLimit > 0 && resourceVersion !== "" && resourceVersion !== "0");

    if (attributes.verb === "watch") {
      const sendInitialEvents = requestUrl.searchParams.get("sendInitialEvents");
      const legacyWatch = resourceVersion === "" || resourceVersion === "0";
      const requestsInitialEvents = sendInitialEvents === null ? legacyWatch : isTruthy(sendInitialEvents);
      if (!requestsInitialEvents) return workEstimate(minimumRequestSeats);
    }

    const pathSegments = requestUrl.pathname.split("/").filter((segment) => segment !== "");
    const version = pathSegments[0] === "api"
      ? pathSegments[1]
      : pathSegments[0] === "apis"
        ? pathSegments[2]
        : undefined;
    const resource = this.registry.getByPlural(attributes.resource, attributes.group ?? "", version ?? "v1");
    if (resource === undefined) return workEstimate(minimumRequestSeats);

    let storedObjects: number;
    let averageObjectBytes = 0;
    const count = this.store.count;
    if (count === undefined) return workEstimate(maximum);
    try {
      if (this.sizeBasedListCostEstimate) {
        [storedObjects, averageObjectBytes] = await Promise.all([
          count.call(this.store, resource),
          this.store.estimatedAverageObjectSize?.(resource) ?? Promise.resolve(0),
        ]);
      } else {
        storedObjects = await count.call(this.store, resource);
      }
    } catch {
      return workEstimate(maximum);
    }
    const limitedObjects = requestedLimit > 0 ? Math.min(storedObjects, requestedLimit) : storedObjects;
    if (this.sizeBasedListCostEstimate) {
      const matchesSingle = attributes.name !== undefined && attributes.name !== "";
      const hasSelector = (requestUrl.searchParams.get("fieldSelector") ?? "") !== "" ||
        (requestUrl.searchParams.get("labelSelector") ?? "") !== "";
      // A selector may scan the entire collection even when the response is limited.
      const loadedObjects = matchesSingle ? 1 : hasSelector ? storedObjects : limitedObjects;
      const objectBytes = averageObjectBytes > 0 ? averageObjectBytes : storedObjects > 0 ? maximumObjectBytes : 0;
      const memoryBytes = loadedObjects * objectBytes;
      return workEstimate(Math.max(minimumRequestSeats, Math.min(maximum, Math.ceil(memoryBytes / bytesPerSeat))));
    }
    let estimatedObjects: number;
    if (attributes.name !== undefined && attributes.name !== "") {
      estimatedObjects = 1;
    } else if (readFromCache) {
      estimatedObjects = storedObjects;
    } else if ((requestUrl.searchParams.get("fieldSelector") ?? "") !== "" ||
        (requestUrl.searchParams.get("labelSelector") ?? "") !== "") {
      estimatedObjects = Math.min(Number.MAX_SAFE_INTEGER, storedObjects + limitedObjects);
    } else {
      estimatedObjects = Math.min(Number.MAX_SAFE_INTEGER, 2 * limitedObjects);
    }
    return workEstimate(Math.max(minimumRequestSeats, Math.min(maximum, Math.ceil(estimatedObjects / objectsPerSeat))));
  }

  private estimateMutationWork(
    state: PriorityLevelRuntime,
    priorityLevel: KubernetesObject,
    attributes: AuthorizationAttributes,
  ): RequestWorkEstimate {
    if (attributes.resource === undefined || !["create", "update", "patch", "delete"].includes(attributes.verb) ||
        (attributes.resource === "serviceaccounts" && attributes.subresource === "token")) {
      return workEstimate(minimumRequestSeats);
    }

    const watchCount = this.interestedWatchCount(attributes);
    if (watchCount < watchesPerMutationSeat) return workEstimate(minimumRequestSeats);

    const uncappedFinalSeats = Math.ceil(watchCount / watchesPerMutationSeat);
    const finalSeats = Math.min(uncappedFinalSeats, this.maximumSeatDemand(state, priorityLevel, maximumMutatingSeats));
    const additionalLatencyMs = uncappedFinalSeats * mutationEventAdditionalDurationMs / finalSeats;
    return workEstimate(minimumRequestSeats, finalSeats, additionalLatencyMs);
  }

  private interestedWatchCount(attributes: AuthorizationAttributes): number {
    const group = attributes.group ?? "";
    const resource = attributes.resource;
    if (resource === undefined) return 0;
    let count = this.watchCounts.get(watchKey(group, resource, "", "")) ?? 0;
    if (attributes.namespace !== undefined && attributes.namespace !== "") {
      count += this.watchCounts.get(watchKey(group, resource, attributes.namespace, "")) ?? 0;
    }
    if (attributes.name !== undefined && attributes.name !== "") {
      count += this.watchCounts.get(watchKey(group, resource, attributes.namespace ?? "", attributes.name)) ?? 0;
    }
    return count;
  }

  private maximumSeatDemand(state: PriorityLevelRuntime, priorityLevel: KubernetesObject, limit: number): number {
    if (!usesQueue(priorityLevel)) return limit;
    const limited = record(record(priorityLevel.spec)?.limited);
    const queuing = record(record(limited?.limitResponse)?.queuing);
    const handSize = Math.max(1, Math.floor(typeof queuing?.handSize === "number" ? queuing.handSize : 8));
    const levelLimit = Math.max(1, Math.min(Math.ceil(state.nominalSeats * 0.15), Math.floor(state.nominalSeats / handSize)));
    return Math.min(limit, levelLimit);
  }

  private canAcquire(state: PriorityLevelRuntime, seats: number): boolean {
    if (seats > state.currentSeats) return state.active === 0;
    return state.activeSeats + seats <= state.currentSeats;
  }

  private grant(
    state: PriorityLevelRuntime,
    schema: KubernetesObject,
    priorityLevel: KubernetesObject,
    work: RequestWorkEstimate,
    queueIndex?: number,
  ): ApiAdmission {
    const startedAt = performance.now();
    const seats = Math.max(work.initialSeats, work.finalSeats);
    this.integrateSeatDemand(state);
    state.active += 1;
    state.activeSeats += seats;
    this.noteSeatDemandPeak(state);
    let released = false;
    let finalSeatsHeld = false;
    const releaseFinalSeats = (): void => {
      if (!finalSeatsHeld) return;
      finalSeatsHeld = false;
      this.integrateSeatDemand(state);
      state.activeSeats = Math.max(0, state.activeSeats - work.finalSeats);
      this.noteSeatDemandPeak(state);
      if (queueIndex !== undefined) state.queue.releaseSeatHold(queueIndex, work.finalSeats);
      this.retireQuiescentLevel(state);
      this.dispatchPending();
    };
    return {
      flowSchemaUid: objectUid(schema),
      priorityLevelUid: objectUid(priorityLevel),
      release: () => {
        if (released) return;
        released = true;
        this.integrateSeatDemand(state);
        state.active = Math.max(0, state.active - 1);
        state.activeSeats = Math.max(0, state.activeSeats - seats + work.finalSeats);
        this.noteSeatDemandPeak(state);
        if (queueIndex !== undefined) {
          state.queue.finish(
            queueIndex,
            seats,
            work.finalSeats,
            work.initialSeats,
            Math.max(0, performance.now() - startedAt),
          );
        }
        this.retireQuiescentLevel(state);
        this.dispatchPending();
        if (work.finalSeats > 0 && work.additionalLatencyMs > 0) {
          finalSeatsHeld = true;
          const timer = setTimeout(releaseFinalSeats, work.additionalLatencyMs);
          timer.unref();
        } else {
          finalSeatsHeld = work.finalSeats > 0;
          releaseFinalSeats();
        }
      },
    };
  }

  private dispatchPending(): void {
    while (true) {
      const candidates = [...this.levels.values()]
        .map((state) => ({
          state,
          candidate: state.queue.peekNextDispatch(),
        }))
        .filter((entry): entry is { state: PriorityLevelRuntime; candidate: DispatchCandidate } => entry.candidate !== undefined)
        .filter(({ state, candidate }) => this.canAcquire(state, candidate.request.seats))
        .sort((left, right) =>
          left.candidate.request.enqueuedAt - right.candidate.request.enqueuedAt ||
          left.state.dispatchOrder - right.state.dispatchOrder ||
          left.state.name.localeCompare(right.state.name),
        );
      const candidate = candidates[0];
      if (candidate === undefined) return;
      this.integrateSeatDemand(candidate.state);
      const request = candidate.state.queue.dequeue(candidate.candidate.queueIndex);
      if (request === undefined) return;
      this.noteSeatDemandPeak(candidate.state);
      clearTimeout(request.timeout);
      request.signal.removeEventListener("abort", request.onAbort);
      this.syncQueue(candidate.state, candidate.state.config);
      candidate.state.dispatchOrder = ++this.dispatchSequence;
      request.resolve(this.grant(candidate.state, request.schema, request.priorityLevel, request.work, request.queueIndex));
    }
  }

  private syncQueue(state: PriorityLevelRuntime, priorityLevel: KubernetesObject): void {
    state.queue.configure(queueSettings(priorityLevel));
    state.queue.setConcurrencyLimit(state.currentSeats);
  }

  private integrateSeatDemand(state: PriorityLevelRuntime, now = performance.now()): void {
    const elapsed = Math.max(0, now - state.seatDemandLastAt);
    const demand = state.activeSeats + state.queue.seatCount;
    if (elapsed > 0) {
      state.seatDemandIntegral += demand * elapsed;
      state.seatDemandSquaredIntegral += demand * demand * elapsed;
      state.seatDemandElapsed += elapsed;
    }
    state.seatDemandLastAt = now;
    this.noteSeatDemandPeak(state);
  }

  private noteSeatDemandPeak(state: PriorityLevelRuntime): void {
    state.seatDemandHighWatermark = Math.max(state.seatDemandHighWatermark, state.activeSeats + state.queue.seatCount);
  }

  private updateSeatDemandStats(state: PriorityLevelRuntime, now: number): number {
    this.integrateSeatDemand(state, now);
    const highWatermark = Math.round(state.seatDemandHighWatermark);
    if (state.seatDemandElapsed > 0) {
      const average = state.seatDemandIntegral / state.seatDemandElapsed;
      const meanSquare = state.seatDemandSquaredIntegral / state.seatDemandElapsed;
      const deviation = Math.sqrt(Math.max(0, meanSquare - average * average));
      const envelope = average + deviation;
      state.averageSeatDemand = average;
      state.seatDemandStdDev = deviation;
      state.smoothedSeatDemand = Math.max(
        envelope,
        seatDemandSmoothingCoefficient * state.smoothedSeatDemand +
          (1 - seatDemandSmoothingCoefficient) * envelope,
      );
    }
    state.seatDemandIntegral = 0;
    state.seatDemandSquaredIntegral = 0;
    state.seatDemandElapsed = 0;
    state.seatDemandHighWatermark = state.activeSeats + state.queue.seatCount;
    return highWatermark;
  }

  private rebalanceLimits(): void {
    const priorityLevels = this.allocationPriorityLevels();
    if (priorityLevels.length === 0) return;

    const states = priorityLevels.map((priorityLevel) =>
      this.levelState(objectName(priorityLevel), priorityLevel),
    );
    const exemptSeats = new Map<PriorityLevelRuntime, number>();
    const minimumCurrentSeats = new Map<PriorityLevelRuntime, number>();
    const items: SeatAllocationItem[] = [];
    const itemStates: PriorityLevelRuntime[] = [];
    let remainingServerSeats = this.nominalSeatsSum;
    let minimumSeatsSum = 0;
    let minimumCurrentSeatsSum = 0;

    for (const state of states) {
      const highWatermark = this.updateSeatDemandStats(state, performance.now());
      if (state.exempt) {
        const exemptLimit = Math.max(state.minimumSeats, highWatermark);
        exemptSeats.set(state, exemptLimit);
        remainingServerSeats -= exemptLimit;
        continue;
      }

      const minimumCurrent = Math.max(state.minimumSeats, Math.min(state.nominalSeats, highWatermark));
      minimumCurrentSeats.set(state, minimumCurrent);
      items.push({
        lowerBound: minimumCurrent,
        upperBound: state.maximumSeats,
        target: Math.max(minimumCurrent, state.smoothedSeatDemand),
      });
      itemStates.push(state);
      minimumSeatsSum += state.minimumSeats;
      minimumCurrentSeatsSum += minimumCurrent;
    }

    const nextLimits = new Map<PriorityLevelRuntime, number>(exemptSeats);
    if (remainingServerSeats <= minimumSeatsSum) {
      for (const state of itemStates) nextLimits.set(state, state.minimumSeats);
    } else if (remainingServerSeats <= minimumCurrentSeatsSum) {
      const share = (remainingServerSeats - minimumSeatsSum) /
        (minimumCurrentSeatsSum - minimumSeatsSum);
      for (const state of itemStates) {
        const minimumCurrent = minimumCurrentSeats.get(state) ?? state.minimumSeats;
        nextLimits.set(state, state.minimumSeats + Math.round((minimumCurrent - state.minimumSeats) * share));
      }
    } else {
      const allocations = allocateSeats(this.nominalSeatsSum, items);
      if (allocations === undefined) {
        for (const state of itemStates) nextLimits.set(state, state.currentSeats);
      } else {
        allocations.forEach((allocation, index) => {
          const state = itemStates[index];
          if (state !== undefined) nextLimits.set(state, Math.round(allocation));
        });
      }
    }

    for (const state of states) {
      state.currentSeats = Math.max(0, nextLimits.get(state) ?? 0);
      state.queue.setConcurrencyLimit(state.currentSeats);
    }
    this.dispatchPending();
  }

  private overloaded(
    priorityLevelName: string,
    schema: KubernetesObject,
    priorityLevel: KubernetesObject,
  ): ApiPriorityAndFairnessError {
    return new ApiPriorityAndFairnessError(
      "the request exceeded API priority and fairness capacity for priority level " + priorityLevelName,
      objectUid(schema),
      objectUid(priorityLevel),
    );
  }

  private recomputeLimits(): void {
    const levels = this.allocationPriorityLevels();
    const sharesTotal = levels.reduce((sum, priorityLevel) => sum + concurrencyShares(priorityLevel), 0) || 1;
    this.nominalSeatsSum = 0;
    for (const priorityLevel of levels) {
      const name = objectName(priorityLevel);
      const state = this.levelState(name, priorityLevel);
      state.nominalSeats = Math.ceil(this.maxSeats * concurrencyShares(priorityLevel) / sharesTotal);
      state.lendableSeats = Math.round(state.nominalSeats * lendablePercent(priorityLevel) / 100);
      state.minimumSeats = state.nominalSeats - state.lendableSeats;
      state.maximumSeats = state.nominalSeats + borrowingLimit(priorityLevel, state.nominalSeats, this.maxSeats);
      if (!state.initializedLimits) {
        state.currentSeats = state.nominalSeats - Math.floor(state.lendableSeats / 2);
        state.initializedLimits = true;
      }
      this.nominalSeatsSum += state.nominalSeats;
    }
    this.rebalanceLimits();
  }

  private allocationPriorityLevels(): KubernetesObject[] {
    const priorityLevels = [...this.priorityLevels.values()];
    if (!this.priorityLevels.has("catch-all")) priorityLevels.push(this.syntheticCatchAll());
    const configuredNames = new Set(priorityLevels.map(objectName));
    for (const state of [...this.levels.values()]) {
      if (configuredNames.has(state.name)) {
        state.quiescing = false;
      } else if (state.activeSeats > 0 || state.queue.size > 0) {
        state.quiescing = true;
        priorityLevels.push(state.config);
      } else {
        this.levels.delete(state.name);
      }
    }
    return priorityLevels;
  }

  private retireQuiescentLevel(state: PriorityLevelRuntime): void {
    if (!state.quiescing || state.activeSeats > 0 || state.queue.size > 0) return;
    if (this.levels.delete(state.name)) this.recomputeLimits();
  }

  private syntheticCatchAll(): KubernetesObject {
    return this.priorityLevels.get("catch-all") ?? {
      apiVersion: flowControlGroup + "/" + flowControlVersion,
      kind: "PriorityLevelConfiguration",
      metadata: { name: "catch-all", uid: "catch-all" },
      spec: { type: "Limited", limited: { nominalConcurrencyShares: 5, lendablePercent: 0, limitResponse: { type: "Reject" } } },
    };
  }

  private syntheticCatchAllFlowSchema(): KubernetesObject {
    return this.flowSchemas.get("catch-all") ?? {
      apiVersion: flowControlGroup + "/" + flowControlVersion,
      kind: "FlowSchema",
      metadata: { name: "catch-all", uid: "catch-all" },
      spec: {
        priorityLevelConfiguration: { name: "catch-all" },
        matchingPrecedence: 10_000,
        distinguisherMethod: { type: "ByUser" },
        rules: allResourceAndNonResourceRules().map((rule) => ({
          subjects: [groupSubject("system:authenticated"), groupSubject("system:unauthenticated")],
          ...rule,
        })),
      },
    };
  }

  private replaceObjects(target: Map<string, KubernetesObject>, objects: KubernetesObject[]): void {
    target.clear();
    for (const object of objects) {
      const name = objectName(object);
      if (name !== "") target.set(name, object);
    }
  }

  private applyChange(target: Map<string, KubernetesObject>, change: StoreChange): void {
    const name = objectName(change.object);
    if (change.type === "DELETED") target.delete(name);
    else target.set(name, change.object);
  }

  private scheduleFlowSchemaStatus(name: string): void {
    if (this.closing || name === "") return;
    this.pendingFlowSchemaStatuses.add(name);
    this.startFlowSchemaStatusTask();
  }

  private startFlowSchemaStatusTask(): void {
    if (this.closing || this.flowSchemaStatusTask !== undefined) return;
    this.flowSchemaStatusTask = this.reconcileFlowSchemaStatuses().finally(() => {
      this.flowSchemaStatusTask = undefined;
      if (this.pendingFlowSchemaStatuses.size > 0) this.startFlowSchemaStatusTask();
    });
  }

  private retryFlowSchemaStatus(name: string, delayMs: number): void {
    if (this.closing || this.flowSchemaStatusRetries.has(name)) return;
    const timer = setTimeout(() => {
      this.flowSchemaStatusRetries.delete(name);
      this.scheduleFlowSchemaStatus(name);
    }, delayMs);
    timer.unref();
    this.flowSchemaStatusRetries.set(name, timer);
  }

  private forgetFlowSchemaStatus(name: string): void {
    this.pendingFlowSchemaStatuses.delete(name);
    this.flowSchemaStatusWrites.delete(name);
    const timer = this.flowSchemaStatusRetries.get(name);
    if (timer !== undefined) clearTimeout(timer);
    this.flowSchemaStatusRetries.delete(name);
  }

  private async reconcileFlowSchemaStatuses(): Promise<void> {
    const resource = this.registry.getByPlural("flowschemas", flowControlGroup, flowControlVersion);
    if (resource === undefined) {
      this.pendingFlowSchemaStatuses.clear();
      return;
    }
    while (!this.closing && this.pendingFlowSchemaStatuses.size > 0) {
      const name = this.pendingFlowSchemaStatuses.values().next().value;
      if (name === undefined) return;
      this.pendingFlowSchemaStatuses.delete(name);
      try {
        const current = await withAbortSignal(this.store.get(resource, undefined, name, { signal: this.shutdown.signal }), this.shutdown.signal);
        if (current === undefined) {
          this.forgetFlowSchemaStatus(name);
          continue;
        }
        const reference = record(current.spec?.priorityLevelConfiguration)?.name;
        const priorityName = typeof reference === "string" ? reference : "";
        const found = this.priorityLevels.has(priorityName);
        const desired = {
          type: "Dangling",
          status: found ? "False" : "True",
          reason: found ? "Found" : "NotFound",
          message: found
            ? `This FlowSchema references the PriorityLevelConfiguration object named ${JSON.stringify(priorityName)} and it exists`
            : `This FlowSchema references the PriorityLevelConfiguration object named ${JSON.stringify(priorityName)} but there is no such object`,
        };
        const status = record(current.status) ?? {};
        const conditions: unknown[] = Array.isArray(status.conditions) ? [...status.conditions] : [];
        const index = conditions.findIndex((condition) => record(condition)?.type === desired.type);
        const existing = index < 0 ? undefined : record(conditions[index]);
        if (existing?.status === desired.status && existing.reason === desired.reason && existing.message === desired.message) {
          const timer = this.flowSchemaStatusRetries.get(name);
          if (timer !== undefined) clearTimeout(timer);
          this.flowSchemaStatusRetries.delete(name);
          continue;
        }
        const now = Date.now();
        const writes = (this.flowSchemaStatusWrites.get(name) ?? []).filter((time) => now - time < flowSchemaStatusWriteWindowMs);
        if (writes.length >= flowSchemaStatusWritesPerWindow) {
          this.retryFlowSchemaStatus(name, Math.max(1, flowSchemaStatusWriteWindowMs - (now - writes[0]!)));
          continue;
        }
        this.flowSchemaStatusWrites.set(name, [...writes, now]);
        const condition = { ...desired, lastTransitionTime: new Date(now).toISOString() };
        if (index < 0) conditions.push(condition);
        else conditions[index] = condition;
        const updated = structuredClone(current);
        updated.status = { ...status, conditions };
        this.shutdown.signal.throwIfAborted();
        await withAbortSignal(this.store.update(resource, updated, current.metadata.resourceVersion, { subresource: "status" }), this.shutdown.signal);
      } catch (error) {
        if (error instanceof ApiError && error.reason === "NotFound") this.forgetFlowSchemaStatus(name);
        else this.retryFlowSchemaStatus(name, 1_000);
      }
    }
  }

  private scheduleFlowSchemasForPriority(priorityName: string): void {
    for (const [name, schema] of this.flowSchemas) {
      if (record(schema.spec?.priorityLevelConfiguration)?.name === priorityName) this.scheduleFlowSchemaStatus(name);
    }
  }

  private async watchResource(
    resource: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
    initialRevision: string,
    target: Map<string, KubernetesObject>,
  ): Promise<void> {
    let resourceVersion = initialRevision;
    while (!this.closing) {
      let subscription: WatchSubscription | undefined;
      try {
        subscription = await openWatch(this.store, { resource, resourceVersion, includeInitialState: false }, this.shutdown.signal);
        if (this.closing) return;
        this.subscriptions.add(subscription);
        for await (const change of subscription.events) {
          if (this.closing) break;
          resourceVersion = change.revision;
          if (change.type === "BOOKMARK") continue;
          this.applyChange(target, change);
          const name = objectName(change.object);
          if (target === this.flowSchemas) {
            if (change.type === "DELETED") this.forgetFlowSchemaStatus(name);
            else this.scheduleFlowSchemaStatus(name);
          } else {
            this.recomputeLimits();
            this.scheduleFlowSchemasForPriority(name);
          }
        }
      } catch {
        if (!this.closing) {
          try {
            const snapshot = await withAbortSignal(this.store.list(resource, undefined, undefined, { signal: this.shutdown.signal }), this.shutdown.signal);
            const previousNames = target === this.flowSchemas ? [...target.keys()] : [];
            this.replaceObjects(target, snapshot.items);
            resourceVersion = snapshot.revision;
            if (target === this.priorityLevels) this.recomputeLimits();
            for (const name of previousNames) if (!target.has(name)) this.forgetFlowSchemaStatus(name);
            for (const name of this.flowSchemas.keys()) this.scheduleFlowSchemaStatus(name);
          } catch {
            await waitForAbort(this.shutdown.signal, 1_000);
          }
        }
      } finally {
        if (subscription !== undefined) {
          subscription.close();
          this.subscriptions.delete(subscription);
        }
      }
      if (!this.closing) await waitForAbort(this.shutdown.signal, 100);
    }
  }
}

export function isApiPriorityAndFairnessError<Value extends ApiPriorityAndFairnessError["code"]>(
  error: unknown, code: Value, ...others: Value[]
): error is ApiPriorityAndFairnessError & { readonly code: Value };
export function isApiPriorityAndFairnessError(error: unknown, ...codes: ApiPriorityAndFairnessError["code"][]): error is ApiPriorityAndFairnessError;
export function isApiPriorityAndFairnessError(error: unknown, ...codes: ApiPriorityAndFairnessError["code"][]): error is ApiPriorityAndFairnessError {
  return error instanceof ApiPriorityAndFairnessError &&
    (codes.length === 0 || codes.includes(error.code));
}
