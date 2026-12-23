import { isDeepStrictEqual } from "node:util";
import type { IncomingMessage, ServerResponse } from "node:http";
import { ApiError, invalid, notFound } from "../api/errors.js";
import { validateOpenApiObject, type FieldValidationMode, type ResourceDefinition, type ResourceRegistry } from "../api/resources.js";
import { isKubernetesObject, isRecord, type KubernetesObject } from "../api/types.js";
import type { UserInfo } from "../auth/authentication.js";
import type { ObjectStore } from "../storage/object-store.js";

type DeletionPropagationPolicy = "Background" | "Foreground" | "Orphan";
type AdmissionConfiguration = "mutatingwebhookconfigurations" | "validatingwebhookconfigurations";
type AdmissionOperation = "CREATE" | "UPDATE" | "DELETE";

export interface EvictionRoute {
  resource?: ResourceDefinition;
  group: string;
  version: string;
  namespace?: string;
  name?: string;
  subresource?: string;
}

type AdmissionWebhookRunner = (
  configuration: AdmissionConfiguration,
  resource: ResourceDefinition,
  route: EvictionRoute,
  operation: AdmissionOperation,
  object: KubernetesObject | undefined,
  oldObject: KubernetesObject | undefined,
  user: UserInfo,
  dryRun: boolean,
  options: unknown,
  admissionWarnings: string[],
) => Promise<KubernetesObject | undefined>;

type AdmissionPolicyRunner = (
  request: IncomingMessage,
  resource: ResourceDefinition,
  route: EvictionRoute,
  operation: AdmissionOperation,
  object: KubernetesObject | undefined,
  oldObject: KubernetesObject | undefined,
  user: UserInfo,
  dryRun: boolean,
  options: unknown,
  admissionWarnings: string[],
) => Promise<void>;

interface EvictionOptions {
  request: IncomingMessage;
  response: ServerResponse;
  url: URL;
  route: EvictionRoute;
  user: UserInfo;
  dryRun: boolean;
  fieldValidation: FieldValidationMode;
  admissionWarnings: string[];
  store: ObjectStore;
  registry: ResourceRegistry;
  readBody: (request: IncomingMessage) => Promise<unknown>;
  runAdmissionWebhooks: AdmissionWebhookRunner;
  runValidatingAdmissionPolicies: AdmissionPolicyRunner;
  consumeDisruptionBudget: (
    resource: ResourceDefinition,
    namespace: string,
    budgetName: string,
    podName: string,
    dryRun: boolean,
  ) => Promise<void>;
  validateDeletePreconditions: (options: unknown, current: KubernetesObject) => void;
  deletionPropagationPolicy: (options: unknown) => DeletionPropagationPolicy | undefined;
  requestStoredDeletion: (
    resource: ResourceDefinition,
    namespace: string,
    name: string,
    current: KubernetesObject,
    options: unknown,
    requestedPolicy: DeletionPropagationPolicy | undefined,
    dryRun: boolean,
  ) => Promise<unknown>;
  sendAccepted: (response: ServerResponse, warnings: string[], admissionWarnings: string[]) => void;
}

interface PreparedEviction {
  resource: ResourceDefinition;
  route: EvictionRoute;
  name: string;
  namespace: string;
  warnings: string[];
  eviction: KubernetesObject;
  queryDryRun: string[];
  initialDeleteOptions: Record<string, unknown>;
  admissionDryRun: boolean;
}

interface AdmittedEviction extends PreparedEviction {
  finalDeleteOptions: Record<string, unknown>;
  effectiveDryRun: boolean;
}

const maxPendingEvictionAttempts = 20;

interface EvictionBudgetState {
  currentPod: KubernetesObject;
  matchedBudget: KubernetesObject | undefined;
  addResourceVersionPrecondition: boolean;
}

function podReady(pod: KubernetesObject): boolean {
  const conditions = pod.status?.conditions;
  return Array.isArray(conditions) && conditions.some((condition) =>
    isRecord(condition) && condition.type === "Ready" && condition.status === "True");
}

function podLabelSelectorMatches(selector: unknown, pod: KubernetesObject): boolean {
  if (selector === undefined || selector === null || !isRecord(selector)) return false;
  const labels = isRecord(pod.metadata.labels) ? pod.metadata.labels : {};
  const matchLabels = isRecord(selector.matchLabels) ? selector.matchLabels : {};
  if (Object.entries(matchLabels).some(([key, value]) => labels[key] !== value)) return false;
  const expressions = Array.isArray(selector.matchExpressions) ? selector.matchExpressions : [];
  return expressions.every((rawExpression) => {
    if (!isRecord(rawExpression) || typeof rawExpression.key !== "string") return false;
    const labelValue = labels[rawExpression.key];
    const actual = typeof labelValue === "string" ? labelValue : undefined;
    const values = Array.isArray(rawExpression.values)
      ? rawExpression.values.filter((value): value is string => typeof value === "string")
      : [];
    switch (rawExpression.operator) {
      case "In": return actual !== undefined && values.includes(actual);
      case "NotIn": return actual === undefined || !values.includes(actual);
      case "Exists": return actual !== undefined;
      case "DoesNotExist": return actual === undefined;
      default: return false;
    }
  });
}

function readDryRun(options: unknown): string[] {
  if (!isRecord(options) || options.dryRun === undefined) return [];
  if (!Array.isArray(options.dryRun) || options.dryRun.some((value) => value !== "All")) {
    throw new ApiError("BadRequest", "deleteOptions.dryRun must contain only All");
  }
  return options.dryRun.map(() => "All");
}

async function prepareEviction(options: EvictionOptions): Promise<PreparedEviction> {
  const { request, url, route, fieldValidation, readBody, dryRun } = options;
  const resource = route.resource;
  const name = route.name;
  const namespace = route.namespace;
  if (resource === undefined || resource.kind !== "Pod" || name === undefined || namespace === undefined) {
    throw new ApiError("BadRequest", "Pod eviction requires a namespaced Pod path");
  }
  const warnings: string[] = [];
  const body = await readBody(request);
  const normalized = validateOpenApiObject(
    // policy/v1beta1 is no longer served, but its identical Eviction remains a valid request body.
    isRecord(body) ? { ...body, kind: body.kind || "Eviction",
      apiVersion: body.apiVersion === "policy/v1beta1" ? "policy/v1" : body.apiVersion || "policy/v1" } : body,
    "io.k8s.api.policy.v1.Eviction",
    "Eviction",
    name,
    { fieldValidation, warnings },
  );
  if (!isRecord(normalized) || normalized.apiVersion !== "policy/v1" || normalized.kind !== "Eviction") {
    throw new ApiError("BadRequest", "the request body must be a policy/v1 Eviction");
  }
  if (!isRecord(normalized.metadata) || normalized.metadata.name !== name) {
    throw new ApiError("BadRequest", "Eviction metadata.name must match the Pod name in the request path");
  }
  if (typeof normalized.metadata.namespace === "string" && normalized.metadata.namespace !== "" &&
    normalized.metadata.namespace !== namespace) {
    throw new ApiError("BadRequest", "Eviction metadata.namespace must match the request namespace");
  }
  const eviction = structuredClone(normalized);
  if (!isKubernetesObject(eviction)) throw new ApiError("BadRequest", "Eviction metadata is invalid");
  eviction.metadata.namespace = namespace;

  const queryDryRun = url.searchParams.getAll("dryRun");
  if (queryDryRun.some((value) => value !== "All")) {
    throw new ApiError("BadRequest", "dryRun query parameters must contain only All");
  }
  const initialDeleteOptions = isRecord(eviction.deleteOptions) ? eviction.deleteOptions : {};
  const initialBodyDryRun = readDryRun(initialDeleteOptions);
  if (queryDryRun.length > 0 && initialBodyDryRun.length > 0 && !isDeepStrictEqual(queryDryRun, initialBodyDryRun)) {
    throw new ApiError("BadRequest", "Non-matching dry-run options in request and content");
  }
  return {
    resource,
    route,
    name,
    namespace,
    warnings,
    eviction,
    queryDryRun,
    initialDeleteOptions,
    admissionDryRun: queryDryRun.includes("All") || initialBodyDryRun.includes("All") || dryRun,
  };
}

async function admitEviction(options: EvictionOptions, prepared: PreparedEviction): Promise<AdmittedEviction> {
  const { request, user, admissionWarnings, runAdmissionWebhooks, runValidatingAdmissionPolicies } = options;
  const { resource, route, name, queryDryRun, initialDeleteOptions, admissionDryRun, warnings } = prepared;
  const mutated = await runAdmissionWebhooks(
    "mutatingwebhookconfigurations", resource, route, "CREATE", prepared.eviction, undefined,
    user, admissionDryRun, initialDeleteOptions, admissionWarnings,
  );
  if (mutated === undefined) throw new ApiError("InternalError", "admission removed the eviction request");
  const mutatedOptions = isRecord(mutated.deleteOptions) ? mutated.deleteOptions : {};
  await runValidatingAdmissionPolicies(
    request, resource, route, "CREATE", mutated, undefined, user, admissionDryRun, mutatedOptions, admissionWarnings,
  );
  const admitted = await runAdmissionWebhooks(
    "validatingwebhookconfigurations", resource, route, "CREATE", mutated, undefined,
    user, admissionDryRun, mutatedOptions, admissionWarnings,
  );
  if (admitted === undefined) throw new ApiError("InternalError", "admission removed the eviction request");
  const validated = validateOpenApiObject(
    admitted,
    "io.k8s.api.policy.v1.Eviction",
    "Eviction",
    name,
    { fieldValidation: "Ignore", warnings },
  );
  if (!isRecord(validated) || validated.apiVersion !== "policy/v1" || validated.kind !== "Eviction") {
    throw new ApiError("BadRequest", "admission returned an invalid Eviction");
  }
  const finalDeleteOptions = isRecord(validated.deleteOptions) ? structuredClone(validated.deleteOptions) : {};
  const bodyDryRun = readDryRun(finalDeleteOptions);
  if (queryDryRun.length > 0 && bodyDryRun.length > 0 && !isDeepStrictEqual(queryDryRun, bodyDryRun)) {
    throw new ApiError("BadRequest", "Non-matching dry-run options in request and content");
  }
  const effectiveDryRun = queryDryRun.includes("All") || bodyDryRun.includes("All") || options.dryRun;
  if (finalDeleteOptions.ignoreStoreReadErrorWithClusterBreakingPotential === true) {
    throw invalid("Eviction", name, [{
      reason: "FieldValueForbidden",
      message: "can not be set for pod eviction",
      field: "deleteOptions.ignoreStoreReadErrorWithClusterBreakingPotential",
    }]);
  }
  return { ...prepared, finalDeleteOptions, effectiveDryRun };
}

async function checkDisruptionBudget(options: EvictionOptions, eviction: AdmittedEviction): Promise<EvictionBudgetState> {
  const { resource, namespace, name, effectiveDryRun } = eviction;
  const currentPod = await options.store.get(resource, namespace, name);
  if (currentPod === undefined) throw notFound("Pod", name, namespace);
  const phase = isRecord(currentPod.status) && typeof currentPod.status.phase === "string" ? currentPod.status.phase : "";
  const terminal = phase === "Succeeded" || phase === "Failed";
  const alreadyDeleting = currentPod.metadata.deletionTimestamp !== undefined;
  const canSkipBudget = terminal || phase === "Pending" || alreadyDeleting;
  let addResourceVersionPrecondition = canSkipBudget && !terminal && !alreadyDeleting;
  let matchedBudget: KubernetesObject | undefined;
  if (!canSkipBudget) {
    const budgetsResource = options.registry.getByPlural("poddisruptionbudgets", "policy", "v1");
    if (budgetsResource === undefined) throw new ApiError("InternalError", "PodDisruptionBudget API is not registered");
    const budgets = (await options.store.list(budgetsResource, namespace)).items
      .filter((budget) => podLabelSelectorMatches(isRecord(budget.spec) ? budget.spec.selector : undefined, currentPod));
    if (budgets.length > 1) {
      throw new ApiError("InternalError", "This pod has more than one PodDisruptionBudget, which the eviction subresource does not support.");
    }
    matchedBudget = budgets[0];
    if (matchedBudget !== undefined) {
      const spec = isRecord(matchedBudget.spec) ? matchedBudget.spec : {};
      const status = isRecord(matchedBudget.status) ? matchedBudget.status : {};
      const currentHealthy = typeof status.currentHealthy === "number" ? status.currentHealthy : 0;
      const desiredHealthy = typeof status.desiredHealthy === "number" ? status.desiredHealthy : 0;
      if (!podReady(currentPod) && spec.unhealthyPodEvictionPolicy === "AlwaysAllow") {
        addResourceVersionPrecondition = true;
      } else if (!podReady(currentPod) && currentHealthy >= desiredHealthy && desiredHealthy > 0) {
        addResourceVersionPrecondition = true;
      } else {
        const budgetName = matchedBudget.metadata.name;
        if (typeof budgetName !== "string") throw new ApiError("InternalError", "PodDisruptionBudget has no name");
        await options.consumeDisruptionBudget(budgetsResource, namespace, budgetName, name, effectiveDryRun);
      }
    }
  }
  return { currentPod, matchedBudget, addResourceVersionPrecondition };
}

const integer = (value: unknown): number => typeof value === "number" ? value : 0;

function budgetViolation(message: string, retryAfterSeconds?: number): ApiError {
  return new ApiError("TooManyRequests", "Cannot evict pod as it would violate the pod's disruption budget.", {
    ...(retryAfterSeconds === undefined ? {} : { retryAfterSeconds }),
    causes: [{ reason: "DisruptionBudget", message }],
  });
}

/** The error for a budget whose controller has not caught up yet, which is worth retrying. */
export function budgetBeingProcessed(name: string): ApiError {
  return budgetViolation(`The disruption budget ${name} is still being processed by the server.`, 10);
}

/** Throws when the budget's status does not allow another eviction. */
export function checkBudgetAllowsEviction(name: string, generation: number, status: Record<string, unknown>): void {
  if (integer(status.observedGeneration) < generation) throw budgetBeingProcessed(name);
  const forbidden = (reason: string, explanation: string): ApiError => new ApiError("Forbidden",
    `poddisruptionbudgets.policy ${JSON.stringify(name)} is forbidden: ${reason}`, {
      name, group: "policy", kind: "poddisruptionbudgets",
      causes: [{ reason: "DisruptionBudget", message: `The disruption budget ${name} does not allow evicting pods currently: ${explanation}` }],
    });
  const allowed = integer(status.disruptionsAllowed);
  if (allowed < 0) throw forbidden("pdb disruptions allowed is negative", "pdb disruptions allowed is negative");
  if (isRecord(status.disruptedPods) && Object.keys(status.disruptedPods).length > 2_000) {
    throw forbidden("DisruptedPods map too big - too many evictions not confirmed by PDB controller",
      "too many pending evictions not confirmed by PDB controller");
  }
  if (allowed > 0) return;
  const condition = (Array.isArray(status.conditions) ? status.conditions.filter(isRecord) : [])
    .find((entry) => entry.type === "DisruptionAllowed" && entry.status === "False" && typeof entry.message === "string" && entry.message !== "");
  const healthy = integer(status.currentHealthy), desired = integer(status.desiredHealthy);
  const denied = `The disruption budget ${name} does not allow evicting pods currently`;
  // The health counts cannot be trusted while the budget fails to sync.
  if (condition?.reason === "SyncFailed") throw budgetViolation(`${denied} because it failed sync: ${String(condition.message)}`);
  if (healthy <= desired) throw budgetViolation(`The disruption budget ${name} needs ${desired} healthy pods and has ${healthy} currently`);
  throw budgetViolation(condition === undefined ? denied : `${denied} (${String(condition.reason)}): ${String(condition.message)}`);
}

async function markDisruptionTarget(
  store: ObjectStore,
  latestPod: KubernetesObject,
  resource: ResourceDefinition,
): Promise<KubernetesObject> {
  const status = isRecord(latestPod.status) ? structuredClone(latestPod.status) : {};
  const conditions = Array.isArray(status.conditions) ? status.conditions.filter(isRecord) : [];
  const existing = conditions.find((condition) => condition.type === "DisruptionTarget");
  if (existing?.status === "True" && existing.reason === "EvictionByEvictionAPI") return latestPod;
  const condition = {
    type: "DisruptionTarget",
    status: "True",
    reason: "EvictionByEvictionAPI",
    message: "Eviction API: evicting",
    lastTransitionTime: new Date().toISOString(),
  };
  const index = conditions.findIndex((entry) => entry.type === "DisruptionTarget");
  if (index < 0) conditions.push(condition);
  else conditions[index] = condition;
  status.conditions = conditions;
  const updatedPod = structuredClone(latestPod);
  updatedPod.status = status;
  return store.update(resource, updatedPod, latestPod.metadata.resourceVersion);
}

async function deleteEvictedPod(options: EvictionOptions, eviction: AdmittedEviction, budget: EvictionBudgetState): Promise<void> {
  const { resource, namespace, name, effectiveDryRun, finalDeleteOptions } = eviction;
  const suppliedPreconditions = isRecord(finalDeleteOptions.preconditions) ? finalDeleteOptions.preconditions : {};
  const clientVersion = suppliedPreconditions.resourceVersion;
  const bindBudgetVersion = budget.addResourceVersionPrecondition && clientVersion == null;
  for (let attempt = 0; ; attempt += 1) {
    const latestPod = await options.store.get(resource, namespace, name);
    if (latestPod === undefined) throw notFound("Pod", name, namespace);
    const deleteOptions = structuredClone(finalDeleteOptions);
    if (bindBudgetVersion && budget.currentPod.metadata.resourceVersion !== undefined) {
      // Bind the decision to the Pod version observed before checking the budget.
      deleteOptions.preconditions = { ...suppliedPreconditions, resourceVersion: budget.currentPod.metadata.resourceVersion };
    }
    try {
      options.validateDeletePreconditions(deleteOptions, latestPod);
      const podForDeletion = effectiveDryRun ? latestPod : await markDisruptionTarget(options.store, latestPod, resource);
      const preconditions = isRecord(deleteOptions.preconditions) ? deleteOptions.preconditions : undefined;
      if (!effectiveDryRun && preconditions?.resourceVersion != null && podForDeletion.metadata.resourceVersion !== undefined) {
        deleteOptions.preconditions = { ...preconditions, resourceVersion: podForDeletion.metadata.resourceVersion };
      }
      await options.requestStoredDeletion(
        resource, namespace, name, podForDeletion, deleteOptions,
        options.deletionPropagationPolicy(deleteOptions), effectiveDryRun,
      );
      return;
    } catch (error) {
      if (!(error instanceof ApiError) || error.reason !== "Conflict") throw error;
      if (bindBudgetVersion) throw budget.matchedBudget === undefined ? error : budgetBeingProcessed(budget.matchedBudget.metadata.name ?? "");
      if (clientVersion != null || attempt >= 15) throw error;
      const current = await options.store.get(resource, namespace, name);
      if (current === undefined || current.metadata.uid !== latestPod.metadata.uid ||
        current.metadata.resourceVersion === latestPod.metadata.resourceVersion) throw error;
    }
  }
}

export async function evictPod(options: EvictionOptions): Promise<void> {
  const prepared = await prepareEviction(options);
  const admitted = await admitEviction(options, prepared);
  const { preconditions } = admitted.finalDeleteOptions;
  const clientVersion = isRecord(preconditions) ? preconditions.resourceVersion : undefined;
  for (let attempt = 1; ; attempt += 1) {
    const budget = await checkDisruptionBudget(options, admitted);
    try {
      await deleteEvictedPod(options, admitted, budget);
      break;
    } catch (error) {
      // A Pending Pod skipped the budget, so a changed Pod has to be checked again before it is deleted.
      const skippedBudget = budget.addResourceVersionPrecondition && budget.matchedBudget === undefined;
      if (!skippedBudget || clientVersion != null || attempt >= maxPendingEvictionAttempts ||
        !(error instanceof ApiError) || error.reason !== "Conflict") throw error;
    }
  }
  options.sendAccepted(options.response, admitted.warnings, options.admissionWarnings);
}
