import { labelSelectorMatches as matchesLabelSelector } from "../api/label-selector-validation.js";
import { randomInt, randomUUID } from "node:crypto";
import { compareListCursor, ExpiredListContinuation, ListContinuationTokens, type ListCursor } from "./list-continuation.js";
import { isIP, Socket, type AddressInfo } from "node:net";
import os from "node:os";
import { createServer, IncomingMessage, request as requestHttp, type Server, type ServerResponse } from "node:http";
import { createServer as createSecureServer, request as requestHttps } from "node:https";
import { pipeline } from "node:stream/promises";
import { setTimeout as delay } from "node:timers/promises";
import { copyPlainObject } from "../util/clone.js";
import { parsePodLogOptions } from "../api/pod-log-options.js";
import { generateJobSelector } from "../api/job-selector.js";
import { normalizeKubernetesJsonTimes } from "../api/kubernetes-json-times.js";
import {
  decodeKubernetesProtobuf, encodeKubernetesProtobuf, encodeKubernetesProtobufWatchEvent, kubernetesProtobufListEncoder,
  prefersKubernetesProtobuf, supportsKubernetesProtobuf, supportsKubernetesProtobufList,
} from "../api/kubernetes-protobuf.js";
import { defaultCustomResource, pruneCustomResource } from "../api/custom-resource-defaults.js";
import { customResourceDefinitionSchemaCauses } from "../api/custom-resource-definition-schema.js";
import { validateCustomResourceListTypes } from "../api/custom-resource-list-types.js";
import { initializeResourceGeneration, updateResourceGeneration } from "../api/resource-generation.js";
import { negotiateResponseRepresentation, projectOwnedPartialMetadata, projectPartialMetadata, type ResponseRepresentation } from "../api/partial-metadata.js";
import { supportsTableResponse, tableIncludeObject, tableResponse } from "../api/table-response.js";
import { normalizeClaimDataSources, validateClaimDataSourceUpdate } from "../api/pvc-data-source.js";
import { initializePersistentVolumeStatus } from "../api/persistent-volume-status.js";
import { initialBuiltinStatus } from "../api/builtin-status-defaults.js";
import { initializeApiServiceStatus } from "../api/api-service-status.js";
import {
  prepareCertificateSigningRequestCreate,
  prepareCertificateSigningRequestUpdate,
  restrictCertificateSubject,
  validateCertificateSigningRequest,
} from "../api/certificate-signing-request.js";
import type { Duplex } from "node:stream";
import { readFileSync } from "node:fs";
import { canonicalJson } from "../api/json.js";
import { isDeepStrictEqual } from "node:util";
import { ApiError, invalid, namespaceTerminating, notFound, tooLargeResourceVersion } from "../api/errors.js";
import { applyHpaToleranceGate } from "../api/hpa-tolerance.js";
import { validateHpaSpec, validateHpaStatus } from "../api/hpa-validation.js";
import { validateCustomResourceCEL, validateCustomResourceCELSchema } from "./custom-resource-cel.js";
import { CelCostBudget, celMatchConditionCostBudget, shareCelBudget } from "./kubernetes-cel-cost.js";
import {
  customResourceCleanupFinalizer,
  definitionApprovalCauses,
  definitionConditionIsTrue,
  definitionGroup,
  definitionNameCauses,
  definitionStatus,
  markDefinitionTerminating,
  servedDefinition,
  setTerminating,
} from "./custom-resource-definition-status.js";
import { connectObjectSelectorMatches, connectWireObject, podConnectKind, podConnectOptions, podConnectUrl, proxyConnectKind } from "../api/connect-options.js";
import {
  applyJsonPatch, applyServerSideApply, applyStrategicMergePatch, mergePatch, mergeStatusPatch, trackUpdateManagedFields,
} from "../api/patch.js";
import { metadataCauses } from "../api/metadata-validation.js";
import {
  addVolumeProtectionFinalizer,
  compositePodGroupProtectionFinalizer,
  foregroundDeletionFinalizer,
  namespaceDeletionFinalizer,
  orphanDependentsFinalizer,
  podGroupProtectionFinalizer,
} from "../api/finalizers.js";
import { OpenApiV3Service } from "../api/openapi-v3.js";
import { nodeTopologyLabels, PodBinder } from "../cluster/pod-binder.js";
import { ServiceAccountController } from "../cluster/service-account-controller.js";
import { ServiceAccountAdmission } from "../cluster/service-account-admission.js";
import { LegacyTokenTracking } from "../cluster/legacy-token-tracking.js";
import { ResourceQuotaController } from "../cluster/resource-quota-controller.js";
import { LimitRangeAdmission } from "../cluster/limit-range-admission.js";
import { PriorityAdmission } from "../cluster/priority-admission.js";
import { podGroupKey, workloadDisruptionUnit, workloadGroupKey } from "../cluster/workload-hierarchy.js";
import { RuntimeClassAdmission } from "../cluster/runtime-class-admission.js";
import { DefaultIngressClassAdmission } from "../cluster/default-ingress-class-admission.js";
import { addDefaultTolerations } from "../cluster/default-tolerations.js";
import { PodSecurityAdmission, readPodSecurityConfiguration } from "../cluster/pod-security-admission.js";
import type { PodSecurityConfiguration } from "../cluster/pod-security-policy.js";
import { AdmissionEnforcingObjectStore } from "../cluster/admission-enforcing-object-store.js";
import type { DynamicAdmission } from "../cluster/dynamic-admission.js";
import {
  AdmissionPolicyAuthorizer,
  ValidatingAdmissionPolicyAdmission,
  validateAdmissionPolicyConfiguration,
} from "../cluster/validating-admission-policy.js";
import { MutatingAdmissionPolicyAdmission, validateMutatingAdmissionPolicyConfiguration } from "../cluster/mutating-admission-policy.js";
import { ServiceAllocator } from "../cluster/service-allocation.js";
import { KubernetesServiceEndpoints } from "../cluster/kubernetes-service-endpoints.js";
import {
  normalizeObject,
  validateGenerateNameForCreate,
  resourceUnknownFields,
  validateResourceQuotaStatus,
  validateCustomResourceStoredVersions,
  validateOpenApiObject,
  validateResourceSchema,
  ResourceRegistry,
  type FieldValidationMode,
  type ResourceDefinition,
} from "../api/resources.js";
import {
  exactFieldSelectorValue,
  matchesFields,
  matchesLabels,
  parseFieldSelector,
  parseLabelSelector,
} from "../api/selectors.js";
import {
  isRecord,
  type KubernetesObject,
  type StatusCause,
} from "../api/types.js";
import type { ObjectStore, StoreChange, StoreListPage, StoreListPageOptions } from "../storage/object-store.js";
import { isCorePodResource, parseStorageRevision, validateListPage } from "../storage/object-store.js";
import { openWatch, runWatchLoop } from "../storage/watch-loop.js";
import { withAbortSignal } from "../storage/abortable.js";
import { ReadCachingObjectStore } from "../storage/read-caching-object-store.js";
import { MemoryObjectStore } from "../storage/memory-object-store.js";
import { storedObjectByteSize } from "../storage/object-size.js";
import { RequestAuthenticator, type UserInfo } from "../auth/authentication.js";
import { impersonateUser } from "../auth/impersonation.js";
import { StructuredJwtAuthenticator } from "../auth/structured-jwt.js";
import { RbacAuthorizer, type AuthorizationAttributes } from "../auth/rbac-authorizer.js";
import { bootstrapSystemRbac } from "../auth/system-rbac-bootstrap.js";
import { proxyUpgradeRequest, writeUpgradeError } from "./upgrade-proxy.js";
import { streamWebSocketReader, webSocketReaderProtocol } from "./websocket-stream-reader.js";
import { CoreApiProxy, forwardCoreProxy, proxyRequestHeaders, type CoreProxyTarget } from "./core-api-proxy.js";
import { ServiceAccountTokenService } from "../auth/service-account-tokens.js";
import { TokenWebhookAuthenticator, type TokenWebhookReviewVersion } from "../auth/token-webhook.js";
import {
  ApiPriorityAndFairness,
  ApiPriorityAndFairnessError,
  bootstrapApiPriorityAndFairness,
  isMandatoryFlowControlObject,
  type ApiAdmission,
} from "./api-priority-and-fairness.js";
import { validateFlowControlObject } from "./api-priority-and-fairness-validation.js";
import {
  AuditLogger,
  auditRequiresResponseObject,
  captureAuditAnnotation,
  captureAuditRequestObject,
  captureAuditResponseObject,
  recordAuditResponseStarted,
  type AuditRequestContext,
} from "../audit/audit-logger.js";
import type { AuditRequestMatch } from "../audit/audit-policy.js";
import { performance } from "node:perf_hooks";
import { ControlPlaneMetrics } from "../observability/metrics.js";
import { builtinDeprecation } from "../api/api-deprecation.js";
import { RuntimeApiConfig } from "../api/runtime-config.js";
import { ServedResourceRegistry } from "../api/served-resource-registry.js";
import { parseEmulationVersion, type EmulationVersion } from "../config/effective-version.js";
import { stringify as stringifyYaml } from "yaml";
import {
  copyDuplicateFields, decodeJson, decodeYaml, duplicateFieldProblems, duplicateFields,
} from "../api/request-decoding.js";
import { ApiServiceProxy, type ApiServiceProbeResult } from "./api-service-proxy.js";
import type { NamespaceResourceClient } from "../api/namespace-resources.js";
import type { ScaleResourceClient } from "../api/scale-resources.js";
import { ApiDiscoveryHandler } from "./api-discovery-handler.js";
import { ResourceMetricsHandler } from "./resource-metrics-handler.js";
import { budgetBeingProcessed, checkBudgetAllowsEviction, evictPod as evictPodRequest } from "./pod-eviction.js";
import { isTruthy, parseResourceRoute, type ParsedRoute } from "./request-route.js";
import { requestAuthorizationAttributes } from "./request-authorization.js";
import { validateImmutableResourceFields } from "./immutable-resource-fields.js";
import { WebhookClient, type WebhookClientConfig } from "./webhook-client.js";
import { checkAdmissionPolicyExpression, evaluatePolicyExpression } from "./admission-cel.js";
import { validateAdmissionWebhookConfiguration } from "./admission-webhook-validation.js";
import { isJob, jobOrphanWarning, orphansDependentsByDefault, rejectProtectedNamespaceDeletion, returnsDeletedObject } from "./delete-strategy.js";
import { resourceRequestError } from "./error-status.js";
import { prepareUpdate } from "./prepare-update.js";
import {
  deleteRequestOptions, deletionGracePeriod, deletionPropagationPolicy, isApplyRequest, requestFieldManager, requestMediaType,
  validateDeletePreconditions, validateInputMediaType, writeRequestOptions, type DeletionPropagationPolicy,
} from "./request-options.js";
import { statusUpdateMetadata } from "../api/status-strategy.js";
import { allowsCreateOnUpdate, allowsUnconditionalUpdate } from "./update-strategy.js";
import { WatchEventEncodings } from "./watch-event-encodings.js";
import { writeWatchChunk } from "./watch-response.js";
import { writeJsonList, writeJsonListPages } from "./json-list-response.js";
import { writeProtobufListPages } from "./protobuf-list-response.js";
import { listCurrent, openStoreListSnapshot } from "../storage/list-snapshot.js";
import { listWatchOptions } from "./list-watch-options.js";
import { mergePodResizeFields, replacePodEphemeralContainers } from "./pod-update-validation.js";
import { validateMirrorPodUpdate, validatePodEphemeralContainersUpdate, validatePodResize, validatePodResourcesImmutable, validatePodEphemeralContainersOnCreate, validatePodSpecUpdate } from "./pod-update-validation.js";
import { admitPersistentVolumeClaimResize, validatePersistentVolumeClaimResize, validatePersistentVolumeClaimAttributesClassUpdate } from "./pvc-update-validation.js";
import { validatePodCertificateStatus } from "../api/pod-certificate.js";
import { keepUnchangedFieldTimes } from "../api/managed-fields.js";
import { podNetworkStatusCauses } from "../api/pod-ip-validation.js";
import { defaultPodStatus, initializePodStatus, podProbeProtocolCauses, workloadPodSpec } from "../api/pod-defaults.js";
import { dropDisabledGroupPreemptionPolicy } from "../api/workload-preemption-policy.js";
import { nodeDisablesResizePreemption, podResizeDeferred } from "../cluster/pod-resize.js";
import { dropDisabledVolumeUserFields, validateVolumeUserFields } from "../api/volume-user-fields.js";
import { defaultPodLevelResources, fixedPodLevelDefaults, podLevelDefaultsEnabled } from "../api/pod-level-defaults.js";
import { podLevelResizeFeature, podLevelResizeNeedsNodeFeature } from "../api/node-declared-features.js";
import { validateStorageVersionMigration } from "../api/storage-version-migration.js";
import { builtinStorageVersion, convertBuiltinToStorage, convertBuiltinVersion } from "../api/builtin-version-conversion.js";
import { coreEventForResponse, isCoreEvent, isEventsV1 } from "../api/event-version-conversion.js";
import { validateEventWrite } from "../api/event-validation.js";
import { TlsFileReloader } from "./tls-file-reloader.js";

// The limit of the upstream API server.
const maximumBodyBytes = 3 * 1024 * 1024;
const watchInitialBatchSize = 128;

function deletionFinalizers(
  current: KubernetesObject,
  requestedPolicy: DeletionPropagationPolicy | undefined,
  orphanByDefault: boolean,
): string[] {
  const existing = current.metadata.finalizers ?? [];
  const policy = requestedPolicy ?? (existing.includes(orphanDependentsFinalizer)
    ? "Orphan"
    : existing.includes(foregroundDeletionFinalizer)
      ? "Foreground"
      : orphanByDefault ? "Orphan" : "Background");
  const next = existing.filter((finalizer) =>
    finalizer !== orphanDependentsFinalizer && finalizer !== foregroundDeletionFinalizer,
  );
  if (policy === "Orphan") next.push(orphanDependentsFinalizer);
  if (policy === "Foreground") next.push(foregroundDeletionFinalizer);
  return [...new Set(next)];
}

function deletionIsBlocked(resource: ResourceDefinition, object: KubernetesObject): boolean {
  if ((object.metadata.finalizers?.length ?? 0) > 0) return true;
  if (resource.kind !== "Namespace" || !isRecord(object.spec)) return false;
  return Array.isArray(object.spec.finalizers) && object.spec.finalizers.length > 0;
}

function podPriority(pod: KubernetesObject): number {
  const priority = isRecord(pod.spec) ? pod.spec.priority : undefined;
  return typeof priority === "number" && Number.isSafeInteger(priority) ? priority : 0;
}

interface UpdateAdmissionContext {
  request: IncomingMessage;
  resource: ResourceDefinition;
  route: ParsedRoute;
  current: KubernetesObject;
  currentForRequest: KubernetesObject;
  user: UserInfo;
  dryRun: boolean;
  statusOnly: boolean;
  ephemeralContainersOnly: boolean;
  resizeOnly: boolean;
  namespaceFinalizeOnly: boolean;
  namespaceFinalizersToStore: string[] | undefined;
  name: string;
  admissionWarnings: string[];
}

export interface KubeApiServerOptions {
  // Disable when the controller manager runs the service account controller.
  embeddedServiceAccountController?: boolean;
  coordinatedLeaderElection?: boolean;
  strictIPCIDRValidation?: boolean;
  serviceAccountNodeAudienceRestriction?: boolean;
  runtimeConfig?: string;
  emulationVersion?: EmulationVersion;
  runtimeConfigEmulationForwardCompatible?: boolean;
  genericWorkload?: boolean;
  compositePodGroup?: boolean;
  podGroupPreemptionPolicy?: boolean;
  resizePreemption?: boolean;
  topologyAwareWorkloadScheduling?: boolean;
  statefulSetRecreateStrategy?: boolean;
  maxUnavailableStatefulSet?: boolean;
  taintTolerationComparisonOperators?: boolean;
  atomicWriteVolumeUserFields?: boolean;
  volumeBindMountOptions?: boolean;
  emptyDirVolumeMode?: boolean;
  envFiles?: boolean;
  userNamespacesSupport?: boolean;
  userNamespacesHostNetworkSupport?: boolean;
  procMountType?: boolean;
  h2cContainerProbe?: boolean;
  containerStopSignals?: boolean;
  grpcContainerProbeTLS?: boolean;
  imageVolume?: boolean;
  hostnameOverride?: boolean;
  podLevelResources?: boolean;
  podDeletionCost?: boolean;
  podLevelResourcesFixDefaulting?: boolean;
  podLevelResourcesFixKubeletQosClass?: boolean;
  inPlacePodLevelResourcesVerticalScaling?: boolean;
  hpaScaleToZero?: boolean;
  hpaGeneration?: boolean;
  hpaConfigurableTolerance?: boolean;
  nodeDeclaredFeatures?: boolean;
  clusterTrustBundle?: boolean;
  clusterTrustBundleProjection?: boolean;
  podCertificateRequest?: boolean;
  host?: string;
  port?: number;
  corsAllowedOrigins?: string[];
  advertiseAddress?: string;
  advertisePort?: number;
  nodeStreamScheme?: "http" | "https";
  nodeStreamPort?: number;
  nodeStreamPreferredAddressTypes?: string[];
  nodeStreamBearerToken?: string;
  nodeStreamTlsCaFile?: string;
  bearerToken?: string;
  tokenAuthFile?: string;
  tokenWebhookConfigFile?: string;
  authenticationConfigFile?: string;
  egressSelectorConfigFile?: string;
  tokenWebhookCacheTtlMs?: number;
  tokenWebhookTimeoutMs?: number;
  tokenWebhookVersion?: TokenWebhookReviewVersion;
  clientCaFile?: string;
  requestHeaderClientCaFile?: string;
  requestHeaderAllowedNames?: string[];
  requestHeaderUsernameHeaders?: string[];
  requestHeaderUidHeaders?: string[];
  requestHeaderGroupHeaders?: string[];
  requestHeaderExtraHeaderPrefixes?: string[];
  aggregationProxyClientCertFile?: string;
  aggregationProxyClientKeyFile?: string;
  tlsCertificateFile?: string;
  tlsKeyFile?: string;
  tlsReloadIntervalMs?: number;
  serviceAccountSigningKeyFile?: string;
  serviceAccountKeyFiles?: string[];
  serviceAccountIssuer?: string;
  apiAudiences?: string[];
  serviceAccountJwksUri?: string;
  serviceAccountMaxTokenExpirationSeconds?: number;
  auditPolicyFile?: string;
  podSecurityConfigFile?: string;
  podSecurityConfiguration?: PodSecurityConfiguration;
  auditLogPath?: string;
  auditLogMaxSizeBytes?: number;
  auditLogMaxBackups?: number;
  auditWebhookConfigFile?: string;
  auditWebhookTimeoutMs?: number;
  auditWebhookBatchSize?: number;
  auditWebhookBufferSize?: number;
  auditWebhookMaxWaitMs?: number;
  auditWebhookInitialBackoffMs?: number;
  apiPriorityAndFairnessMaxRequestsInFlight?: number;
  apiPriorityAndFairnessMaxMutatingRequestsInFlight?: number;
  apiPriorityAndFairnessQueueWaitMs?: number;
  sizeBasedListCostEstimate?: boolean;
  serviceClusterIPRanges?: string[];
  serviceNodePortRange?: string;
  shutdownDelayMs?: number;
  shutdownGracePeriodMs?: number;
  shutdownWatchTerminationGracePeriodMs?: number;
  shutdownSendRetryAfter?: boolean;
  store?: ObjectStore;
  registry?: ResourceRegistry;
}

const requestBodies = new WeakMap<IncomingMessage, unknown>();
const responseRepresentations = new WeakMap<ServerResponse, ResponseRepresentation>();
const tableRepresentations = new WeakMap<ServerResponse, { resource: ResourceDefinition; includeObject: "Metadata" | "Object" | "None" }>();
const listStreamPageSize = 64;
const maxListPageBytes = 8 * 1024 * 1024;

function sendJson(
  response: ServerResponse,
  statusCode: number,
  value: unknown,
  headers: Record<string, string> = {},
): void {
  if (response.writableEnded) return;
  response.statusCode = statusCode;
  response.setHeader("content-type", "application/json; charset=utf-8");
  response.setHeader("cache-control", "no-cache, private");
  for (const [name, headerValue] of Object.entries(headers)) {
    const existing = response.getHeader(name);
    response.setHeader(name, name.toLowerCase() === "warning" && existing !== undefined ? String(existing) + ", " + headerValue : headerValue);
  }
  const representation = statusCode >= 200 && statusCode < 300 ? responseRepresentations.get(response) : undefined;
  const table = tableRepresentations.get(response);
  if (representation?.kind === "Table" && table !== undefined) value = tableResponse(value, table.resource, representation, table.includeObject);
  else if (representation !== undefined) value = projectPartialMetadata(value, representation);
  const useProtobuf = representation === undefined ? prefersKubernetesProtobuf(response.req.headers.accept) : representation.format === "protobuf";
  const protobuf = useProtobuf ? encodeKubernetesProtobuf(value) : undefined;
  if (protobuf === undefined) value = normalizeKubernetesJsonTimes(value);
  const yaml = protobuf === undefined && responseRepresentations.get(response)?.format === "yaml";
  if (protobuf !== undefined) response.setHeader("content-type", "application/vnd.kubernetes.protobuf");
  else if (yaml) response.setHeader("content-type", "application/yaml");
  const kind = isRecord(value) ? value.kind : undefined;
  const body = protobuf ?? (yaml
    // YAML 1.1 rules quote words such as "yes" and "on", which Go clients would otherwise read as booleans.
    ? stringifyYaml(value, { sortMapEntries: true, lineWidth: 0, aliasDuplicateObjects: false, version: "1.1" })
    : kind === "ControllerRevision" || kind === "ControllerRevisionList" ? canonicalJson(value) : JSON.stringify(value));
  captureAuditResponseObject(response, value);
  response.end(response.req.method === "HEAD" ? undefined : body);
}

function auditSourceIPs(request: IncomingMessage): string[] {
  const sourceIPs: string[] = [];
  const forwarded = request.headers["x-forwarded-for"];
  const forwardedValues = Array.isArray(forwarded) ? forwarded : forwarded?.split(",") ?? [];
  for (const value of forwardedValues) {
    const address = value.trim();
    if (isIP(address) !== 0 && !sourceIPs.includes(address)) sourceIPs.push(address);
  }
  const realIp = request.headers["x-real-ip"];
  const realIpValue = Array.isArray(realIp) ? realIp[0] : realIp;
  if (typeof realIpValue === "string" && isIP(realIpValue) !== 0 && !sourceIPs.includes(realIpValue)) {
    sourceIPs.push(realIpValue);
  }
  const remoteAddress = request.socket.remoteAddress?.replace(/^::ffff:/, "");
  if (remoteAddress !== undefined && isIP(remoteAddress) !== 0 && sourceIPs.at(-1) !== remoteAddress) {
    sourceIPs.push(remoteAddress);
  }
  return sourceIPs;
}

function deletedStatus(resource: ResourceDefinition, object: KubernetesObject): Record<string, unknown> {
  return {
    kind: "Status", apiVersion: "v1", metadata: {}, status: "Success",
    details: {
      name: object.metadata.name, ...(resource.group === "" ? {} : { group: resource.group }),
      kind: resource.plural, uid: object.metadata.uid,
    },
  };
}

function isCoreProxyPath(path: string): boolean {
  return /^\/api\/v1\/(?:proxy\/|(?:namespaces\/[^/]+\/)?(?:pods|services|nodes)\/[^/]+\/proxy(?:\/|$))/.test(path);
}

function isLongRunningRequest(request: IncomingMessage): boolean {
  try {
    const url = new URL(request.url ?? "/", "http://kubernetes.default");
    if (isCoreProxyPath(url.pathname)) return true;
    const method = request.method ?? "GET";
    if (method !== "GET" && method !== "HEAD") return false;
    return isTruthy(url.searchParams.get("watch")) ||
      /^\/api\/v1\/namespaces\/[^/]+\/pods\/[^/]+\/log$/.test(url.pathname);
  } catch {
    return false;
  }
}

function parseNonNegativeInteger(value: string | null, label: string): number | undefined {
  if (value === null || value === "") return undefined;
  const parsed = Number(value);
  if (!/^\d+$/.test(value) || !Number.isSafeInteger(parsed)) {
    throw new ApiError("BadRequest", label + " must be a non-negative integer");
  }
  return parsed;
}

function quoteHeaderText(value: string): string {
  return JSON.stringify(value).replace(/[^\x20-\x7e]/g, (character) =>
    "\\u" + character.charCodeAt(0).toString(16).padStart(4, "0"));
}

function warningHeaders(warnings: string[], admissionWarnings: string[] = []): Record<string, string> {
  if (warnings.length === 0 && admissionWarnings.length === 0) return {};
  const values: string[] = [];
  let omitted = false;
  for (const field of new Set(warnings)) {
    const label = field.length > 256 ? field.slice(0, 256) + "..." : field;
    const warning = "299 - " + quoteHeaderText(label);
    if (Buffer.byteLength([...values, warning].join(", ")) > 6_000) {
      omitted = true;
      break;
    }
    values.push(warning);
  }
  for (const message of new Set(admissionWarnings)) {
    const warning = "299 - " + quoteHeaderText(message.length > 120 ? message.slice(0, 117) + "..." : message);
    if (Buffer.byteLength([...values, warning].join(", ")) > 6_000) {
      omitted = true;
      break;
    }
    values.push(warning);
  }
  if (omitted) values.push('299 - "additional warnings omitted"');
  return { warning: values.join(", ") };
}

function admissionKind(resource: ResourceDefinition, route: ParsedRoute): { group: string; version: string; kind: string } {
  const connectKind = proxyConnectKind(resource, route.subresource) ??
    (resource.group === "" && resource.plural === "pods" ? podConnectKind(route.subresource) : undefined);
  if (connectKind !== undefined) return { group: "", version: "v1", kind: connectKind };
  if (route.subresource === "binding") return { group: "", version: "v1", kind: "Binding" };
  return route.subresource === "eviction"
    ? { group: "policy", version: "v1", kind: "Eviction" }
    : { group: resource.group, version: resource.version, kind: resource.kind };
}

function disruptionCondition(status: Record<string, unknown>, allowed: number, generation: number): Record<string, unknown> {
  const existingConditions = Array.isArray(status.conditions) ? status.conditions.filter(isRecord) : [];
  const previous = existingConditions.find((condition) => condition.type === "DisruptionAllowed");
  const conditionStatus = allowed > 0 ? "True" : "False";
  const now = new Date().toISOString();
  const next = {
    type: "DisruptionAllowed",
    status: conditionStatus,
    observedGeneration: generation,
    lastTransitionTime: previous?.status === conditionStatus && typeof previous.lastTransitionTime === "string"
      ? previous.lastTransitionTime
      : now,
    reason: allowed > 0 ? "SufficientPods" : "InsufficientPods",
    message: allowed > 0
      ? "there are enough healthy pods to allow a disruption"
      : "the number of healthy pods is at or below the desired number",
  };
  const index = existingConditions.findIndex((condition) => condition.type === "DisruptionAllowed");
  if (index < 0) existingConditions.push(next);
  else existingConditions[index] = next;
  return { ...status, conditions: existingConditions };
}

function stringLabels(value: unknown): Record<string, string> {
  if (!isRecord(value)) return {};
  return Object.fromEntries(Object.entries(value).filter((entry): entry is [string, string] => typeof entry[1] === "string"));
}

function labelSelectorMatches(selector: unknown, labels: Record<string, string>): boolean {
  return !isRecord(selector) || matchesLabelSelector(selector, labels);
}

function webhookResourceMatches(pattern: string, resource: string, subresource: string | undefined): boolean {
  const separator = pattern.indexOf("/");
  if (separator < 0) return (pattern === "*" || pattern === resource) && subresource === undefined;
  const patternResource = pattern.slice(0, separator);
  const patternSubresource = pattern.slice(separator + 1);
  if (patternResource !== "*" && patternResource !== resource) return false;
  if (patternSubresource === "*") return patternResource === "*" || subresource !== undefined;
  return subresource !== undefined && patternSubresource === subresource;
}

function admissionRuleMatches(
  rule: unknown,
  resource: ResourceDefinition,
  subresource: string | undefined,
  operation: string,
  matchPolicy: unknown,
  registry: ResourceRegistry,
): ResourceDefinition | undefined {
  if (!isRecord(rule)) return undefined;
  const includes = (value: unknown, candidate: string): boolean =>
    Array.isArray(value) && value.some((entry) => entry === "*" || entry === candidate);
  if (!includes(rule.operations, operation)) return undefined;
  if (!Array.isArray(rule.resources) || !rule.resources.some((entry) => typeof entry === "string" && webhookResourceMatches(entry, resource.plural, subresource))) return undefined;
  const groups = Array.isArray(rule.apiGroups) ? rule.apiGroups.filter((entry): entry is string => typeof entry === "string") : [];
  const versions = Array.isArray(rule.apiVersions) ? rule.apiVersions.filter((entry): entry is string => typeof entry === "string") : [];
  const exact = groups.some((group) => (group === "*" || group === resource.group) && versions.some((version) => version === "*" || version === resource.version));
  let matchedResource: ResourceDefinition | undefined = exact ? resource : undefined;
  if (matchedResource === undefined && matchPolicy !== "Exact") {
    for (const group of groups) {
      for (const version of versions) {
        if (group === "*" || version === "*") continue;
        const candidate = registry.getByPlural(resource.plural, group, version) ?? registry.getByKind(resource.kind, group, version);
        if (candidate?.kind === resource.kind && candidate.namespaced === resource.namespaced) {
          matchedResource = candidate;
          break;
        }
      }
      if (matchedResource !== undefined) break;
    }
  }
  if (matchedResource === undefined) return undefined;
  const requestedScope = resource.namespaced ? "Namespaced" : "Cluster";
  return rule.scope === undefined || rule.scope === "*" || rule.scope === requestedScope
    ? matchedResource
    : undefined;
}

class AdmissionRejection extends Error {
  constructor(readonly response: ApiError) {
    super(response.message);
    this.name = "AdmissionRejection";
  }
}

function decodePath(pathname: string): string[] {
  try {
    return pathname.split("/").filter(Boolean).map((segment) => decodeURIComponent(segment));
  } catch {
    throw new ApiError("BadRequest", "request path contains invalid percent encoding");
  }
}

function parseBody(request: IncomingMessage): Promise<unknown> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let length = 0;
    const refuse = (): void => {
      chunks.length = 0;
      reject(new ApiError("RequestEntityTooLarge", `Request entity too large: limit is ${maximumBodyBytes}`));
    };
    if (Number(request.headers["content-length"]) > maximumBodyBytes) {
      refuse();
      return;
    }
    request.on("data", (chunk: Buffer | string) => {
      const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
      length += buffer.length;
      if (length > maximumBodyBytes) refuse();
      else chunks.push(buffer);
    });
    request.on("end", () => {
      if (length > maximumBodyBytes) return;
      if (length === 0) {
        resolve(undefined);
        return;
      }
      try {
        const contentType = requestMediaType(request);
        const bytes = Buffer.concat(chunks);
        const body = contentType === "application/vnd.kubernetes.protobuf" ? "" : bytes.toString("utf8");
        const mode = new URL(request.url ?? "/", "http://localhost").searchParams.get("fieldValidation") === "Ignore" ? "Ignore" : "Record";
        let value: unknown;
        if (contentType === "application/vnd.kubernetes.protobuf") value = decodeKubernetesProtobuf(bytes);
        else if (contentType === "application/apply-patch+yaml" || contentType === "application/yaml" || contentType === "text/yaml") {
          value = decodeYaml(body, mode);
        } else value = decodeJson(body, mode);
        captureAuditRequestObject(request, value);
        requestBodies.set(request, value);
        resolve(value);
      } catch (error) {
        if (error instanceof ApiError) { reject(error); return; }
        reject(new ApiError("BadRequest", request.headers["content-type"]?.startsWith("application/vnd.kubernetes.protobuf")
          ? "request body is not valid Kubernetes Protobuf" : "request body is not valid JSON or YAML"));
      }
    });
    request.on("error", reject);
  });
}

function valueAtJsonPath(value: unknown, path: string): unknown {
  let current: unknown = value;
  for (const segment of path.replace(/^\./, "").split(".")) {
    if (!isRecord(current) || !Object.hasOwn(current, segment)) return undefined;
    current = current[segment];
  }
  return current;
}

function setValueAtJsonPath(value: KubernetesObject, path: string, nextValue: unknown): void {
  const segments = path.replace(/^\./, "").split(".");
  let current: Record<string, unknown> = value;
  for (const segment of segments.slice(0, -1)) {
    const child = Object.hasOwn(current, segment) ? current[segment] : undefined;
    if (child === undefined || child === null) {
      Object.defineProperty(current, segment, { value: {}, enumerable: true, configurable: true, writable: true });
    } else if (!isRecord(child)) {
      throw new ApiError("InternalError", "custom scale path " + path + " traverses a non-object field");
    }
    current = current[segment] as Record<string, unknown>;
  }
  const leaf = segments.at(-1);
  if (leaf === undefined || leaf === "") throw new ApiError("InternalError", "custom scale path is invalid");
  Object.defineProperty(current, leaf, { value: nextValue, enumerable: true, configurable: true, writable: true });
}

function serializeLabelSelector(value: unknown): string {
  if (!isRecord(value)) return "";
  const matchLabels = isRecord(value.matchLabels) ? value.matchLabels : value;
  const requirements: string[] = Object.entries(matchLabels)
    .filter(([, entry]) => typeof entry === "string")
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([key, entry]) => key + "=" + String(entry));
  const expressions = Array.isArray(value.matchExpressions) ? value.matchExpressions : [];
  for (const rawExpression of expressions) {
    if (!isRecord(rawExpression) || typeof rawExpression.key !== "string") continue;
    const values = Array.isArray(rawExpression.values)
      ? rawExpression.values.filter((entry): entry is string => typeof entry === "string").sort()
      : [];
    switch (rawExpression.operator) {
      case "In": requirements.push(rawExpression.key + " in (" + values.join(",") + ")"); break;
      case "NotIn": requirements.push(rawExpression.key + " notin (" + values.join(",") + ")"); break;
      case "Exists": requirements.push(rawExpression.key); break;
      case "DoesNotExist": requirements.push("!" + rawExpression.key); break;
    }
  }
  return requirements.sort().join(",");
}

function scaleApiVersionFor(resource: ResourceDefinition): string {
  if (resource.customScale !== undefined) return "autoscaling/v1";
  if (resource.group === "extensions" && resource.version === "v1beta1") return resource.apiVersion;
  if (resource.group === "apps" && ["v1beta1", "v1beta2"].includes(resource.version)) return resource.apiVersion;
  return "autoscaling/v1";
}

function scaleObjectFor(resource: ResourceDefinition, object: KubernetesObject): KubernetesObject {
  const specReplicasPath = resource.customScale?.specReplicasPath ?? ".spec.replicas";
  const statusReplicasPath = resource.customScale?.statusReplicasPath ?? ".status.replicas";
  const rawSpecReplicas = valueAtJsonPath(object, specReplicasPath);
  const rawStatusReplicas = valueAtJsonPath(object, statusReplicasPath);
  const specReplicas = rawSpecReplicas === undefined && resource.customScale === undefined ? 1 : rawSpecReplicas;
  const statusReplicas = rawStatusReplicas ?? 0;
  if (typeof specReplicas !== "number" || !Number.isSafeInteger(specReplicas) || specReplicas < 0 || specReplicas > 2_147_483_647) {
    throw new ApiError("BadRequest", "scale spec replicas must be a non-negative int32 value");
  }
  if (typeof statusReplicas !== "number" || !Number.isSafeInteger(statusReplicas) || statusReplicas < 0 || statusReplicas > 2_147_483_647) {
    throw new ApiError("BadRequest", "scale status replicas must be a non-negative int32 value");
  }
  const selector = resource.customScale === undefined
    ? serializeLabelSelector(isRecord(object.spec) ? object.spec.selector : undefined)
    : resource.customScale.labelSelectorPath === undefined
      ? undefined
      : valueAtJsonPath(object, resource.customScale.labelSelectorPath);
  if (selector !== undefined && typeof selector !== "string" && resource.customScale !== undefined) {
    throw new ApiError("BadRequest", "custom scale labelSelectorPath must refer to a string field");
  }
  const metadata: Record<string, unknown> = {};
  for (const field of ["name", "namespace", "uid", "resourceVersion", "creationTimestamp"] as const) {
    const entry = object.metadata[field];
    if (entry !== undefined) metadata[field] = structuredClone(entry);
  }
  return {
    apiVersion: scaleApiVersionFor(resource),
    kind: "Scale",
    metadata,
    spec: { replicas: specReplicas },
    status: {
      replicas: statusReplicas,
      ...(resource.customScale === undefined || resource.customScale.labelSelectorPath !== undefined
        ? { selector: typeof selector === "string" ? selector : "" }
        : {}),
    },
  };
}

function selected(
  object: KubernetesObject,
  labels: ReturnType<typeof parseLabelSelector>,
  fields: ReturnType<typeof parseFieldSelector>,
): boolean {
  return matchesLabels(object, labels) && matchesFields(object, fields);
}

function usesDirectStorage(resource: ResourceDefinition): boolean {
  return resource.storageVersion === undefined && resource.customResourceDefinition === undefined &&
    builtinStorageVersion(resource) === undefined;
}

function exactNameSelector(fields: ReturnType<typeof parseFieldSelector>): string | undefined {
  return fields.find((field) => field.key === "metadata.name" && field.operator === "equals")?.values[0];
}

function watchEventFor(
  change: StoreChange,
  labels: ReturnType<typeof parseLabelSelector>,
  fields: ReturnType<typeof parseFieldSelector>,
): { type: string; object: KubernetesObject } | undefined {
  const afterMatches = change.type !== "DELETED" && selected(change.object, labels, fields);
  const before = change.previous;
  const beforeMatches = before !== undefined && selected(before, labels, fields);
  if (change.type === "ADDED") {
    return afterMatches ? { type: "ADDED", object: change.object } : undefined;
  }
  if (change.type === "MODIFIED") {
    if (afterMatches) return { type: before === undefined || beforeMatches ? "MODIFIED" : "ADDED", object: change.object };
    if (beforeMatches && before !== undefined) {
      const deleted = structuredClone(before);
      deleted.metadata.resourceVersion = change.revision;
      return { type: "DELETED", object: deleted };
    }
    return undefined;
  }
  if (beforeMatches) return { type: "DELETED", object: change.object };
  return undefined;
}

/**
 * An object that storage refuses because of its size may still fit without its field ownership.
 * Server-side apply, which passes no manager here, cannot do without it.
 */
async function retryWithoutManagedFields<T>(object: KubernetesObject, manager: unknown, write: () => Promise<T>): Promise<T> {
  try {
    return await write();
  } catch (error) {
    if (!(error instanceof ApiError) || error.reason !== "RequestEntityTooLarge" ||
      manager === undefined || object.metadata.managedFields === undefined) throw error;
    delete object.metadata.managedFields;
    return write();
  }
}

const kubernetesNameSuffixCharacters = "bcdfghjklmnpqrstvwxz2456789";
const maximumGeneratedNameBaseLength = 58;
const generatedNameSuffixLength = 5;

function randomKubernetesNameSuffix(): string {
  return Array.from({ length: generatedNameSuffixLength }, () =>
    kubernetesNameSuffixCharacters[randomInt(kubernetesNameSuffixCharacters.length)]!,
  ).join("");
}

function simpleGeneratedName(base: string): string {
  const prefix = Buffer.from(base, "utf8").subarray(0, maximumGeneratedNameBaseLength).toString("utf8");
  return prefix + randomKubernetesNameSuffix();
}

export class KubeApiServer {
  readonly host: string;
  readonly port: number;
  readonly store: AdmissionEnforcingObjectStore;
  readonly controllerStore: ObjectStore;
  readonly schedulerStore: ObjectStore;
  private readonly controllerAdmission: DynamicAdmission;
  readonly registry: ResourceRegistry;
  private readonly servedRegistry: ResourceRegistry;
  private readonly emulationVersion: EmulationVersion;
  private readonly h2cContainerProbe: boolean;
  private readonly imageVolume: boolean;
  private readonly hostnameOverride: boolean;
  private readonly atomicWriteVolumeUserFields: boolean;
  private readonly podLevelResources: boolean;
  private readonly fixPodLevelQosClass: boolean;
  private readonly podLevelResize: boolean;
  private readonly nodeDeclaredFeatures: boolean;
  private readonly hpaScaleToZero: boolean;
  private readonly hpaConfigurableTolerance: boolean;
  readonly resourceQuotaController: ResourceQuotaController;
  readonly limitRangeAdmission: LimitRangeAdmission;
  readonly priorityAdmission: PriorityAdmission;
  readonly runtimeClassAdmission: RuntimeClassAdmission;
  private readonly defaultIngressClassAdmission: DefaultIngressClassAdmission;
  readonly podSecurityAdmission: PodSecurityAdmission;
  private readonly openApiV3: OpenApiV3Service;
  private readonly genericWorkload: boolean;
  private readonly compositePodGroup: boolean;
  private readonly podGroupPreemptionPolicy: boolean;
  private readonly resizePreemption: boolean;
  private readonly topologyAwareWorkloadScheduling: boolean;
  private readonly apiAudiences: string[];
  private readonly podBinder: PodBinder;
  private readonly watchEncodings = new WatchEventEncodings();
  private readonly serviceAccountController: ServiceAccountController;
  private readonly embeddedServiceAccountController: boolean;
  private readonly serviceAccountAdmission: ServiceAccountAdmission;
  private readonly serviceAllocator: ServiceAllocator;
  private readonly authenticator: RequestAuthenticator;
  private readonly structuredJwtAuthenticator: StructuredJwtAuthenticator | undefined;
  private readonly authorizer: RbacAuthorizer;
  private readonly validatingAdmissionPolicies: ValidatingAdmissionPolicyAdmission;
  private readonly mutatingAdmissionPolicies: MutatingAdmissionPolicyAdmission;
  readonly serviceAccountTokens: ServiceAccountTokenService | undefined;
  private readonly auditLogger: AuditLogger;
  private readonly certificateFile: string | undefined;
  private readonly keyFile: string | undefined;
  private readonly clientCaFile: string | undefined;
  private readonly requestHeaderClientCaFile: string | undefined;
  private readonly authenticationConfigHeaders: Record<string, string>;
  private readonly tlsReloadIntervalMs: number;
  private tlsReloader?: TlsFileReloader;
  private readonly aggregationTlsReloader?: TlsFileReloader;
  private readonly apiServiceProxy: ApiServiceProxy;
  private readonly discoveryHandler: ApiDiscoveryHandler;
  private readonly resourceMetrics: ResourceMetricsHandler;
  private readonly webhookClient: WebhookClient;

  private readonly nodeStreamScheme: "http" | "https";
  private readonly nodeStreamPort: number | undefined;
  private readonly nodeStreamPreferredAddressTypes: string[];
  private readonly nodeStreamBearerToken: string | undefined;
  private readonly nodeStreamTlsCa: Buffer | undefined;
  private readonly continuationTokens = new ListContinuationTokens();
  private readonly activeWatchClosers = new Set<() => void>();
  private readonly activeUpgradeSockets = new Set<Duplex>();
  private readonly apiPriorityAndFairness: ApiPriorityAndFairness;
  private readonly shutdownDelayMs: number;
  private readonly shutdownGracePeriodMs: number;
  private readonly shutdownWatchTerminationGracePeriodMs: number;
  private readonly shutdownSendRetryAfter: boolean;
  private readonly podDeletionTimers = new Map<string, ReturnType<typeof setTimeout>>();
  private readonly definitionWatchAbort = new AbortController();
  private readonly backingStore: ObjectStore;
  private readonly cachedBackingStore: ReadCachingObjectStore;
  private readonly registeredDefinitions = new Set<string>();
  private readonly terminatingDefinitions = new Map<string, { timer: ReturnType<typeof setTimeout>; due: number } | undefined>();
  private definitionWork: Promise<unknown> = Promise.resolve();
  private definitionWatch: Promise<void> | undefined;
  private serviceAccountWatch: Promise<void> | undefined;
  private serviceIPMaintenance: Promise<void> | undefined;
  private readonly activeRequestDrainWaiters = new Set<() => void>();
  private readonly nonLongRunningRequestDrainWaiters = new Set<() => void>();
  private server: Server | undefined;
  private kubernetesServiceEndpoints: KubernetesServiceEndpoints | undefined;
  private readonly advertiseAddress: string | undefined;
  private readonly advertisePort: number | undefined;
  private readonly corsAllowedOrigins: ReadonlySet<string>;
  private bootstrapped = false;
  private shuttingDown = false;
  private rejectingNewRequests = false;
  private activeRequests = 0;
  private readonly metrics: ControlPlaneMetrics;
  private activeNonLongRunningRequests = 0;
  private startupPromise: Promise<void> | undefined;
  private shutdownPromise: Promise<void> | undefined;

  get address(): AddressInfo | undefined {
    const address = this.server?.address();
    return address && typeof address !== "string" ? address : undefined;
  }

  constructor(options: KubeApiServerOptions = {}) {
    this.embeddedServiceAccountController = options.embeddedServiceAccountController !== false;
    this.host = options.host ?? "127.0.0.1";
    this.port = options.port ?? 6443;
    const corsAllowedOrigins = (options.corsAllowedOrigins ?? []).map((origin) => origin.trim());
    if (corsAllowedOrigins.some((origin) => {
      if (origin === "" || origin === "*") return true;
      try {
        const parsed = new URL(origin);
        return (parsed.protocol !== "http:" && parsed.protocol !== "https:") || parsed.origin !== origin;
      } catch {
        return true;
      }
    })) {
      throw new Error("API CORS origins must be explicit HTTP or HTTPS origins");
    }
    this.corsAllowedOrigins = new Set(corsAllowedOrigins);
    this.advertiseAddress = options.advertiseAddress;
    this.advertisePort = options.advertisePort;
    if (this.advertiseAddress !== undefined && (isIP(this.advertiseAddress) === 0 ||
        ["0.0.0.0", "::"].includes(this.advertiseAddress))) {
      throw new Error("API advertise address must be a concrete IP address");
    }
    if (this.advertisePort !== undefined &&
        (!Number.isSafeInteger(this.advertisePort) || this.advertisePort < 1 || this.advertisePort > 65535)) {
      throw new Error("API advertise port must be an integer from 1 to 65535");
    }
    this.nodeStreamScheme = options.nodeStreamScheme ?? "https";
    this.nodeStreamPort = options.nodeStreamPort;
    this.nodeStreamPreferredAddressTypes = [...new Set(options.nodeStreamPreferredAddressTypes ?? [
      "Hostname", "InternalDNS", "InternalIP", "ExternalDNS", "ExternalIP",
    ])];
    const supportedNodeAddressTypes = new Set(["Hostname", "InternalDNS", "InternalIP", "ExternalDNS", "ExternalIP"]);
    if (this.nodeStreamPreferredAddressTypes.length === 0 ||
      this.nodeStreamPreferredAddressTypes.some((type) => !supportedNodeAddressTypes.has(type))) {
      throw new Error("node streaming preferred address types must be Hostname, InternalDNS, InternalIP, ExternalDNS, or ExternalIP");
    }
    this.nodeStreamBearerToken = options.nodeStreamBearerToken;
    this.nodeStreamTlsCa = options.nodeStreamTlsCaFile === undefined ? undefined : readFileSync(options.nodeStreamTlsCaFile);
    if (this.nodeStreamScheme !== "http" && this.nodeStreamScheme !== "https") {
      throw new Error("node streaming scheme must be http or https");
    }
    if (this.nodeStreamPort !== undefined &&
      (!Number.isSafeInteger(this.nodeStreamPort) || this.nodeStreamPort < 1 || this.nodeStreamPort > 65_535)) {
      throw new Error("node streaming port must be an integer from 1 to 65535");
    }
    if (this.nodeStreamBearerToken !== undefined && this.nodeStreamBearerToken.trim() === "") {
      throw new Error("node streaming bearer token must not be empty");
    }
    if (this.nodeStreamTlsCa !== undefined && this.nodeStreamScheme !== "https") {
      throw new Error("node streaming TLS CA requires HTTPS node streaming");
    }
    this.genericWorkload = options.genericWorkload ?? false;
    this.compositePodGroup = options.compositePodGroup ?? false;
    this.podGroupPreemptionPolicy = options.podGroupPreemptionPolicy ?? false;
    this.resizePreemption = options.resizePreemption ?? false;
    this.topologyAwareWorkloadScheduling = options.topologyAwareWorkloadScheduling ?? false;
    this.h2cContainerProbe = options.h2cContainerProbe ?? false;
    this.imageVolume = options.imageVolume ?? true;
    this.hostnameOverride = options.hostnameOverride ?? true;
    this.atomicWriteVolumeUserFields = options.atomicWriteVolumeUserFields ?? false;
    this.podLevelResources = options.podLevelResources ?? true;
    this.fixPodLevelQosClass = options.podLevelResourcesFixKubeletQosClass ?? true;
    this.podLevelResize = options.inPlacePodLevelResourcesVerticalScaling ?? true;
    this.nodeDeclaredFeatures = options.nodeDeclaredFeatures ?? true;
    this.hpaScaleToZero = options.hpaScaleToZero ?? true;
    this.hpaConfigurableTolerance = options.hpaConfigurableTolerance ?? true;
    if ((this.compositePodGroup || this.topologyAwareWorkloadScheduling || this.podGroupPreemptionPolicy) && !this.genericWorkload) {
      throw new Error("composite groups, topology-aware scheduling and group preemption policy require GenericWorkload");
    }
    this.emulationVersion = parseEmulationVersion(options.emulationVersion);
    const clusterTrustBundle = options.clusterTrustBundle ?? this.emulationVersion === "1.37";
    const clusterTrustBundleProjection = options.clusterTrustBundleProjection ?? (this.emulationVersion === "1.37" && clusterTrustBundle);
    if (clusterTrustBundleProjection && !clusterTrustBundle) throw new Error("ClusterTrustBundleProjection requires ClusterTrustBundle");
    const podCertificateRequest = options.podCertificateRequest ?? this.emulationVersion === "1.37";
    this.registry = options.registry ?? new ResourceRegistry(undefined, {
      clusterTrustBundle, clusterTrustBundleProjection, podCertificateRequest,
      coordinatedLeaderElection: options.coordinatedLeaderElection,
      strictIPCIDRValidation: options.strictIPCIDRValidation,
      hpaGeneration: options.hpaGeneration ?? this.emulationVersion === "1.37",
      genericWorkload: this.genericWorkload, compositePodGroup: this.compositePodGroup,
      statefulSetRecreateStrategy: options.statefulSetRecreateStrategy,
      maxUnavailableStatefulSet: options.maxUnavailableStatefulSet,
      taintTolerationComparisonOperators: options.taintTolerationComparisonOperators,
      h2cContainerProbe: this.h2cContainerProbe,
      containerStopSignals: options.containerStopSignals,
      grpcContainerProbeTLS: options.grpcContainerProbeTLS,
      imageVolume: this.imageVolume,
      hostnameOverride: this.hostnameOverride,
      atomicWriteVolumeUserFields: this.atomicWriteVolumeUserFields,
      volumeBindMountOptions: options.volumeBindMountOptions,
      emptyDirVolumeMode: options.emptyDirVolumeMode,
      envFiles: options.envFiles,
      userNamespacesSupport: options.userNamespacesSupport,
      userNamespacesHostNetworkSupport: options.userNamespacesHostNetworkSupport,
      procMountType: options.procMountType,
      podLevelResources: this.podLevelResources,
      podDeletionCost: options.podDeletionCost,
      podLevelResourcesFixDefaulting: options.podLevelResourcesFixDefaulting,
    });
    const runtimeConfig = options.runtimeConfig?.trim();
    this.servedRegistry = new ServedResourceRegistry(this.registry,
      new RuntimeApiConfig(runtimeConfig, runtimeConfig ? new ResourceRegistry().list() : [], {
        emulationVersion: this.emulationVersion,
        runtimeConfigEmulationForwardCompatible: options.runtimeConfigEmulationForwardCompatible,
      }));
    if (options.coordinatedLeaderElection &&
      this.servedRegistry.getByPlural("leasecandidates", "coordination.k8s.io", "v1beta1") === undefined) {
      throw new Error("CoordinatedLeaderElection requires coordination.k8s.io/v1beta1 LeaseCandidate");
    }
    const backingStore = options.store ?? new MemoryObjectStore();
    this.backingStore = backingStore;
    this.metrics = new ControlPlaneMetrics(backingStore instanceof MemoryObjectStore ? () => backingStore.watchMetrics() : undefined);
    // The memory store already maintains local collections and observes writes
    // synchronously. A second collection cache would duplicate its objects.
    const cachedBackingStore = new ReadCachingObjectStore(backingStore, true,
      backingStore.constructor !== MemoryObjectStore);
    this.cachedBackingStore = cachedBackingStore;
    this.resourceQuotaController = new ResourceQuotaController(cachedBackingStore, this.registry, {
      podLevelResources: this.podLevelResources,
      fixPodLevelQosClass: this.fixPodLevelQosClass,
      useStatusResources: true,
    });
    this.limitRangeAdmission = new LimitRangeAdmission(backingStore, this.registry);
    this.priorityAdmission = new PriorityAdmission(backingStore, this.registry, this.podGroupPreemptionPolicy);
    this.runtimeClassAdmission = new RuntimeClassAdmission(backingStore, this.registry);
    this.defaultIngressClassAdmission = new DefaultIngressClassAdmission(cachedBackingStore, this.registry);
    if (options.podSecurityConfigFile !== undefined && options.podSecurityConfiguration !== undefined) {
      throw new Error("configure pod security using either a file or an object");
    }
    const podSecurityConfiguration = options.podSecurityConfigFile === undefined
      ? options.podSecurityConfiguration
      : readPodSecurityConfiguration(options.podSecurityConfigFile);
    this.podSecurityAdmission = new PodSecurityAdmission(cachedBackingStore, this.registry, podSecurityConfiguration, this.emulationVersion);
    this.serviceAccountAdmission = new ServiceAccountAdmission(cachedBackingStore, this.registry);
    const namespaceResource = this.registry.getByPlural("namespaces");
    this.store = new AdmissionEnforcingObjectStore(
      cachedBackingStore,
      this.resourceQuotaController,
      this.limitRangeAdmission,
      this.priorityAdmission,
      this.runtimeClassAdmission,
      undefined,
      undefined,
      namespaceResource,
      { podLevelResources: this.podLevelResources, fixPodLevelQosClass: this.fixPodLevelQosClass },
      this.defaultIngressClassAdmission,
    );
    this.controllerAdmission = this.dynamicAdmissionFor("system:kube-controller-manager");
    const controllerStore = (admission: DynamicAdmission): ObjectStore => new AdmissionEnforcingObjectStore(
      cachedBackingStore,
      this.resourceQuotaController,
      this.limitRangeAdmission,
      this.priorityAdmission,
      this.runtimeClassAdmission,
      this.podSecurityAdmission,
      this.serviceAccountAdmission,
      namespaceResource,
      { podLevelResources: this.podLevelResources, fixPodLevelQosClass: this.fixPodLevelQosClass },
      this.defaultIngressClassAdmission,
      admission,
    );
    this.controllerStore = controllerStore(this.controllerAdmission);
    this.schedulerStore = controllerStore(this.dynamicAdmissionFor("system:kube-scheduler"));
    this.webhookClient = new WebhookClient(this.store, this.registry);
    this.resourceMetrics = new ResourceMetricsHandler({
      store: this.store,
      registry: this.registry,
      nodeStreamScheme: this.nodeStreamScheme,
      nodeStreamPort: this.nodeStreamPort,
      nodeStreamPreferredAddressTypes: this.nodeStreamPreferredAddressTypes,
      nodeStreamBearerToken: this.nodeStreamBearerToken,
      nodeStreamTlsCa: this.nodeStreamTlsCa,
      sendJson,
    });
    this.serviceAllocator = new ServiceAllocator(this.store, this.registry, {
      ...(options.serviceClusterIPRanges === undefined ? {} : { clusterIPRanges: options.serviceClusterIPRanges }),
      ...(options.serviceNodePortRange === undefined ? {} : { nodePortRange: options.serviceNodePortRange }),
    });
    this.apiPriorityAndFairness = new ApiPriorityAndFairness(this.store, this.registry, {
      sizeBasedListCostEstimate: options.sizeBasedListCostEstimate,
      ...(options.apiPriorityAndFairnessMaxRequestsInFlight === undefined
        ? {}
        : { maxRequestsInFlight: options.apiPriorityAndFairnessMaxRequestsInFlight }),
      ...(options.apiPriorityAndFairnessMaxMutatingRequestsInFlight === undefined
        ? {}
        : { maxMutatingRequestsInFlight: options.apiPriorityAndFairnessMaxMutatingRequestsInFlight }),
      ...(options.apiPriorityAndFairnessQueueWaitMs === undefined
        ? {}
        : { queueWaitMs: options.apiPriorityAndFairnessQueueWaitMs }),
    });
    this.shutdownDelayMs = options.shutdownDelayMs ?? 0;
    this.shutdownGracePeriodMs = options.shutdownGracePeriodMs ?? 30_000;
    this.shutdownWatchTerminationGracePeriodMs = options.shutdownWatchTerminationGracePeriodMs ?? 60_000;
    this.shutdownSendRetryAfter = options.shutdownSendRetryAfter ?? false;
    this.openApiV3 = new OpenApiV3Service(this.servedRegistry);
    this.auditLogger = new AuditLogger({
      policyFile: options.auditPolicyFile,
      logPath: options.auditLogPath,
      logMaxSizeBytes: options.auditLogMaxSizeBytes,
      logMaxBackups: options.auditLogMaxBackups,
      webhookConfigFile: options.auditWebhookConfigFile,
      webhookTimeoutMs: options.auditWebhookTimeoutMs,
      webhookBatchSize: options.auditWebhookBatchSize,
      webhookBufferSize: options.auditWebhookBufferSize,
      webhookMaxWaitMs: options.auditWebhookMaxWaitMs,
      webhookInitialBackoffMs: options.auditWebhookInitialBackoffMs,
    });
    this.apiAudiences = [...new Set(options.apiAudiences ?? (options.serviceAccountIssuer === undefined ? [] : [options.serviceAccountIssuer]))];
    this.podBinder = new PodBinder(this.store, this.registry);
    this.serviceAccountController = new ServiceAccountController(this.store, this.registry);
    const serviceAccountTokenConfigured =
      options.serviceAccountSigningKeyFile !== undefined ||
      options.serviceAccountKeyFiles !== undefined ||
      options.serviceAccountIssuer !== undefined ||
      options.serviceAccountJwksUri !== undefined ||
      options.serviceAccountMaxTokenExpirationSeconds !== undefined;
    if (serviceAccountTokenConfigured) {
      if (options.serviceAccountSigningKeyFile === undefined || options.serviceAccountIssuer === undefined) {
        throw new Error("service-account JWTs require a signing key file and issuer");
      }
      this.serviceAccountTokens = new ServiceAccountTokenService(this.store, this.registry, {
        signingKeyFile: options.serviceAccountSigningKeyFile,
        ...(options.serviceAccountKeyFiles === undefined ? {} : { verificationKeyFiles: options.serviceAccountKeyFiles }),
        issuer: options.serviceAccountIssuer,
        audiences: this.apiAudiences.length > 0 ? this.apiAudiences : [options.serviceAccountIssuer],
        ...(options.serviceAccountJwksUri === undefined ? {} : { jwksUri: options.serviceAccountJwksUri }),
        ...(options.serviceAccountMaxTokenExpirationSeconds === undefined
          ? {}
          : { maxExpirationSeconds: options.serviceAccountMaxTokenExpirationSeconds }),
      });
    } else {
      this.serviceAccountTokens = undefined;
    }
    if (
      options.tokenWebhookConfigFile === undefined &&
      (options.tokenWebhookCacheTtlMs !== undefined || options.tokenWebhookTimeoutMs !== undefined || options.tokenWebhookVersion !== undefined)
    ) {
      throw new Error("token webhook settings require a token webhook kubeconfig file");
    }
    const tokenWebhookAuthenticator = options.tokenWebhookConfigFile === undefined
      ? undefined
      : new TokenWebhookAuthenticator({
        configFile: options.tokenWebhookConfigFile,
        apiAudiences: this.apiAudiences,
        ...(options.tokenWebhookCacheTtlMs === undefined ? {} : { cacheTtlMs: options.tokenWebhookCacheTtlMs }),
        ...(options.tokenWebhookTimeoutMs === undefined ? {} : { timeoutMs: options.tokenWebhookTimeoutMs }),
        ...(options.tokenWebhookVersion === undefined ? {} : { version: options.tokenWebhookVersion }),
      });
    if (options.authenticationConfigFile !== undefined && options.authenticationConfigFile.length === 0) {
      throw new Error("authentication configuration file path must not be empty");
    }
    if (options.egressSelectorConfigFile !== undefined && options.egressSelectorConfigFile.length === 0) {
      throw new Error("egress selector configuration file path must not be empty");
    }
    this.structuredJwtAuthenticator = options.authenticationConfigFile === undefined
      ? undefined
      : new StructuredJwtAuthenticator({
        configFile: options.authenticationConfigFile,
        ...(options.egressSelectorConfigFile === undefined ? {} : { egressSelectorConfigFile: options.egressSelectorConfigFile }),
        ...(options.serviceAccountIssuer === undefined ? {} : { serviceAccountIssuers: [options.serviceAccountIssuer] }),
      });
    const requestHeaderSettingsConfigured =
      options.requestHeaderAllowedNames !== undefined ||
      options.requestHeaderUsernameHeaders !== undefined ||
      options.requestHeaderUidHeaders !== undefined ||
      options.requestHeaderGroupHeaders !== undefined ||
      options.requestHeaderExtraHeaderPrefixes !== undefined;
    if (options.requestHeaderClientCaFile === undefined && requestHeaderSettingsConfigured) {
      throw new Error("request-header settings require a request-header client CA file");
    }
    const requestHeaderAuthentication = options.requestHeaderClientCaFile === undefined
      ? undefined
      : {
        clientCaFile: options.requestHeaderClientCaFile,
        ...(options.requestHeaderAllowedNames === undefined ? {} : { allowedNames: options.requestHeaderAllowedNames }),
        ...(options.requestHeaderUsernameHeaders === undefined ? {} : { usernameHeaders: options.requestHeaderUsernameHeaders }),
        ...(options.requestHeaderUidHeaders === undefined ? {} : { uidHeaders: options.requestHeaderUidHeaders }),
        ...(options.requestHeaderGroupHeaders === undefined ? {} : { groupHeaders: options.requestHeaderGroupHeaders }),
        ...(options.requestHeaderExtraHeaderPrefixes === undefined
          ? {}
          : { extraHeaderPrefixes: options.requestHeaderExtraHeaderPrefixes }),
      };
    this.authenticator = new RequestAuthenticator({
      bootstrapToken: options.bearerToken,
      tokenAuthFile: options.tokenAuthFile,
      clientCaFile: options.clientCaFile,
      ...(requestHeaderAuthentication === undefined ? {} : { requestHeader: requestHeaderAuthentication }),
      apiAudiences: this.apiAudiences,
      ...(this.serviceAccountTokens === undefined
        ? {}
        : { serviceAccountTokenAuthenticator: (token, audiences) => this.serviceAccountTokens?.authenticate(token, audiences) ?? Promise.resolve(undefined) }),
      ...(tokenWebhookAuthenticator === undefined
        ? {}
        : { tokenWebhookAuthenticator: (token, audiences) => tokenWebhookAuthenticator.authenticate(token, audiences) }),
      ...(this.structuredJwtAuthenticator === undefined
        ? {}
        : { structuredJwtAuthenticator: this.structuredJwtAuthenticator }),
    });
    this.authorizer = new RbacAuthorizer(this.store, this.registry, {
      serviceAccountNodeAudienceRestriction: options.serviceAccountNodeAudienceRestriction,
    });
    this.validatingAdmissionPolicies = new ValidatingAdmissionPolicyAdmission(this.store, this.registry, this.authorizer);
    this.mutatingAdmissionPolicies = new MutatingAdmissionPolicyAdmission(this.store, this.registry, this.authorizer);
    this.certificateFile = options.tlsCertificateFile;
    this.keyFile = options.tlsKeyFile;
    this.tlsReloadIntervalMs = options.tlsReloadIntervalMs ?? 60_000;
    this.clientCaFile = options.clientCaFile;
    this.requestHeaderClientCaFile = options.requestHeaderClientCaFile;
    this.authenticationConfigHeaders = options.requestHeaderClientCaFile === undefined ? {} : {
      "requestheader-username-headers": JSON.stringify(options.requestHeaderUsernameHeaders ?? ["x-remote-user"]),
      "requestheader-group-headers": JSON.stringify(options.requestHeaderGroupHeaders ?? ["x-remote-group"]),
      "requestheader-extra-headers-prefix": JSON.stringify(options.requestHeaderExtraHeaderPrefixes ?? ["x-remote-extra-"]),
      "requestheader-allowed-names": JSON.stringify(options.requestHeaderAllowedNames ?? []),
      ...(options.requestHeaderUidHeaders?.length ? { "requestheader-uid-headers": JSON.stringify(options.requestHeaderUidHeaders) } : {}),
    };
    if ((options.aggregationProxyClientCertFile === undefined) !== (options.aggregationProxyClientKeyFile === undefined)) {
      throw new Error("API aggregation proxy authentication requires both a client certificate file and a key file");
    }
    this.aggregationTlsReloader = options.aggregationProxyClientCertFile === undefined || options.aggregationProxyClientKeyFile === undefined
      ? undefined
      : new TlsFileReloader({
        certificate: options.aggregationProxyClientCertFile,
        key: options.aggregationProxyClientKeyFile,
      }, this.tlsReloadIntervalMs);
    this.apiServiceProxy = new ApiServiceProxy(
      this.store,
      this.servedRegistry,
      this.aggregationTlsReloader?.current.certificate,
      this.aggregationTlsReloader?.current.key,
      this.registry,
    );
    this.discoveryHandler = new ApiDiscoveryHandler({
      registry: this.servedRegistry,
      store: this.store,
      openApiV3: this.openApiV3,
      apiServiceProxy: this.apiServiceProxy,
      serviceAccountTokens: this.serviceAccountTokens,
      metrics: this.metrics,
      isShuttingDown: () => this.shuttingDown,
      activeRequests: () => this.activeRequests,
      sendJson,
      proxyApiServiceRequest: (request, response, url, user, apiService) =>
        this.proxyApiServiceRequest(request, response, url, user, apiService),
    });
    if ((this.certificateFile === undefined) !== (this.keyFile === undefined)) {
      throw new Error("TLS requires both a certificate file and a key file");
    }
    if ((this.clientCaFile !== undefined || this.requestHeaderClientCaFile !== undefined) && this.certificateFile === undefined) {
      throw new Error("client certificate authentication requires API server TLS");
    }
    if (
      this.host !== "127.0.0.1" &&
      this.host !== "::1" &&
      this.host !== "localhost" &&
      (options.bearerToken === undefined || options.bearerToken.length === 0) &&
      (options.tokenAuthFile === undefined || options.tokenAuthFile.length === 0) &&
      (options.tokenWebhookConfigFile === undefined || options.tokenWebhookConfigFile.length === 0) &&
      (options.authenticationConfigFile === undefined || options.authenticationConfigFile.length === 0) &&
      this.clientCaFile === undefined &&
      this.requestHeaderClientCaFile === undefined
    ) {
      throw new Error("an authentication method is required when the API server binds to a non-loopback address");
    }
    if (
      this.host !== "127.0.0.1" &&
      this.host !== "::1" &&
      this.host !== "localhost" &&
      this.certificateFile === undefined
    ) {
      throw new Error("TLS is required when the API server binds to a non-loopback address");
    }
  }

  async authorizeComponentRequest(request: IncomingMessage, path: string): Promise<void> {
    const user = await this.authenticator.authenticate(request);
    await this.authorizer.authorize(user, { verb: "get", nonResourceURL: path });
  }

  async listen(): Promise<void> {
    if (this.shuttingDown) throw new Error("API server is closed");
    if (this.startupPromise !== undefined) throw new Error("API server is already running");
    this.startupPromise = this.start();
    try {
      await this.startupPromise;
    } catch (error) {
      await this.close().catch(() => undefined);
      throw error;
    }
  }

  private async start(): Promise<void> {
    const signal = this.definitionWatchAbort.signal;
    await withAbortSignal(this.authenticator.initialize(), signal);
    signal.throwIfAborted();
    await withAbortSignal(this.store.initialize(), signal);
    signal.throwIfAborted();
    await this.relocateLegacyBuiltinVersions();
    await this.serviceAllocator.initialize();
    await this.bootstrapSystemNamespaces();
    if (this.serviceAccountTokens !== undefined) {
      const tracking = new LegacyTokenTracking(this.store, this.registry);
      await tracking.ensure();
      void tracking.run(this.definitionWatchAbort.signal);
    }
    await this.resourceQuotaController.initialize();
    signal.throwIfAborted();
    await this.authorizer.start();
    signal.throwIfAborted();
    await this.apiPriorityAndFairness.initialize();
    await this.resumePodDeletions();
    signal.throwIfAborted();
    const handler = (request: IncomingMessage, response: ServerResponse): void => {
      void this.handle(request, response).catch((error: unknown) => {
        console.error("API request boundary failed", error);
        if (response.writableEnded || response.destroyed) return;
        if (response.headersSent) response.destroy();
        else sendJson(response, 500, new ApiError("InternalError", "the API server could not process the request").toStatus());
      });
    };
    if (this.certificateFile !== undefined && this.keyFile !== undefined) {
      const reloader = new TlsFileReloader({
        certificate: this.certificateFile,
        key: this.keyFile,
        clientCa: this.clientCaFile,
        requestHeaderCa: this.requestHeaderClientCaFile,
      }, this.tlsReloadIntervalMs);
      const initial = reloader.current;
      this.authenticator.setCertificateAuthorities(initial.clientCa, initial.requestHeaderCa);
      const secureServer = createSecureServer({
        ...initial.options,
        ...(initial.clientCa === undefined && initial.requestHeaderCa === undefined
          ? {}
          : {
            requestCert: true,
            rejectUnauthorized: false,
          }),
      }, handler);
      this.server = secureServer;
      this.tlsReloader = reloader;
      reloader.start((configuration) => {
        this.authenticator.validateCertificateAuthorities(configuration.clientCa, configuration.requestHeaderCa);
        secureServer.setSecureContext(configuration.options);
        this.authenticator.setCertificateAuthorities(configuration.clientCa, configuration.requestHeaderCa);
        void this.syncAuthenticationConfigMap().catch((error: unknown) => console.error("Authentication ConfigMap update failed", error));
      });
    } else {
      this.server = createServer(handler);
    }
    this.aggregationTlsReloader?.start((configuration) => {
      this.apiServiceProxy.setClientCredentials(configuration.certificate, configuration.key);
    });
    this.server.on("upgrade", (request, socket, head) => {
      // Node removes its own error listener before this event. A reset must not end the process.
      socket.on("error", () => socket.destroy());
      this.activeUpgradeSockets.add(socket);
      socket.once("close", () => this.activeUpgradeSockets.delete(socket));
      if (socket.destroyed) {
        this.activeUpgradeSockets.delete(socket);
        return;
      }
      void this.handleUpgrade(request, socket, head).catch((error: unknown) => {
        console.error("API streaming request boundary failed", error);
        if (!socket.destroyed) {
          writeUpgradeError(
            socket,
            500,
            JSON.stringify(new ApiError("InternalError", "the API server could not process the streaming request").toStatus()),
            "application/json; charset=utf-8",
          );
        }
      });
    });
    await new Promise<void>((resolve, reject) => {
      const server = this.server;
      if (server === undefined) {
        reject(new Error("API server failed to initialize"));
        return;
      }
      server.once("error", reject);
      server.listen(this.port, this.host, () => {
        server.removeListener("error", reject);
        server.on("error", (error) => console.error("API listener failed to accept a connection", error));
        resolve();
      });
    });
    signal.throwIfAborted();
    const address = this.server.address();
    if (address === null || typeof address === "string") throw new Error("API server has no TCP address");
    const boundAddress = address.address;
    const advertiseAddress = this.advertiseAddress ??
      (["0.0.0.0", "::"].includes(boundAddress)
        ? Object.values(os.networkInterfaces()).flatMap((entries) => entries ?? [])
          .filter((entry) => !entry.internal && (!("scopeid" in entry) || entry.scopeid === 0))
          .sort((left, right) => Number(right.family === "IPv4") - Number(left.family === "IPv4"))[0]?.address
        : boundAddress);
    if (advertiseAddress === undefined) throw new Error("set an API advertise address for a wildcard listener");
    this.kubernetesServiceEndpoints = new KubernetesServiceEndpoints(
      this.backingStore, this.registry, advertiseAddress, this.advertisePort ?? address.port,
    );
    await this.kubernetesServiceEndpoints.start();
    signal.throwIfAborted();
    this.serviceIPMaintenance = this.serviceAllocator.runMaintenance(this.definitionWatchAbort.signal)
      .catch((error: unknown) => console.error("Service IP maintenance stopped", error));
    if (this.embeddedServiceAccountController) {
      this.serviceAccountWatch = this.serviceAccountController.run(this.definitionWatchAbort.signal)
        .catch((error: unknown) => console.error("Service account controller stopped", error));
    }
  }

  /** Calls `close()` at the end of an `await using` scope. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  async close(): Promise<void> {
    if (this.shutdownPromise !== undefined) return this.shutdownPromise;
    this.shuttingDown = true;
    this.tlsReloader?.stop();
    this.aggregationTlsReloader?.stop();
    this.definitionWatchAbort.abort();
    this.clearPodDeletionTimers();
    this.shutdownPromise = this.shutdown().finally(() => this.cachedBackingStore.stopCaching());
    return this.shutdownPromise;
  }

  private async handle(request: IncomingMessage, response: ServerResponse): Promise<void> {
    const longRunning = isLongRunningRequest(request);
    const startedAt = performance.now();
    this.activeRequests += 1;
    response.once("finish", () => {
      this.metrics.observeRequest(request.method ?? "UNKNOWN", response.statusCode, performance.now() - startedAt);
    });
    if (!longRunning) this.activeNonLongRunningRequests += 1;
    try {
      if (this.rejectingNewRequests) {
        const error = new ApiError("TooManyRequests", "the API server is shutting down", { retryAfterSeconds: 1 });
        sendJson(response, error.code, error.toStatus(), {
          "retry-after": "1",
          connection: "close",
        });
        return;
      }
      await this.handleRequest(request, response);
    } catch (error) {
      const failure = error instanceof ApiError
        ? error
        : new ApiError("InternalError", "the API server could not process the request");
      if (request.aborted || response.writableEnded || response.destroyed) return;
      if (response.headersSent) {
        response.destroy();
        return;
      }
      sendJson(response, failure.code, failure.toStatus());
    } finally {
      this.activeRequests = Math.max(0, this.activeRequests - 1);
      if (!longRunning) {
        this.activeNonLongRunningRequests = Math.max(0, this.activeNonLongRunningRequests - 1);
      }
      this.notifyRequestDrainWaiters();
    }
  }

  private async handleUpgrade(request: IncomingMessage, socket: Duplex, head: Buffer): Promise<void> {
    if (this.rejectingNewRequests) {
      const error = new ApiError("TooManyRequests", "the API server is shutting down", { retryAfterSeconds: 1 });
      writeUpgradeError(
        socket,
        error.code,
        JSON.stringify(error.toStatus()),
        "application/json; charset=utf-8",
        { "retry-after": "1" },
      );
      return;
    }
    let url: URL;
    try {
      url = new URL(request.url ?? "/", "http://kubernetes.default");
    } catch {
      writeUpgradeError(
        socket,
        400,
        JSON.stringify(new ApiError("BadRequest", "request URL is invalid").toStatus()),
        "application/json; charset=utf-8",
      );
      return;
    }
    this.activeRequests += 1;
    const requestId = randomUUID();
    const incomingAuditID = request.headers["audit-id"];
    const auditID = typeof incomingAuditID === "string" && incomingAuditID !== "" ? incomingAuditID : requestId;
    const auditSession = this.auditLogger.enabled
      ? this.auditLogger.start(await this.auditRequestContext(request, url, auditID), request)
      : undefined;
    const admissionAbort = new AbortController();
    let admission: ApiAdmission | undefined;
    let requestReceived = false;
    let responseStarted = false;
    let statusCode = 500;
    const markResponse = (code: number): void => {
      statusCode = code;
      const status = {
        apiVersion: "v1",
        kind: "Status",
        metadata: {},
        status: code >= 400 ? "Failure" : "Success",
        code,
      };
      auditSession?.record("ResponseStarted", status);
      responseStarted = true;
    };
    const abortAdmission = (): void => admissionAbort.abort();
    socket.once("close", abortAdmission);
    try {
      if (socket.destroyed) throw new ApiError("ServiceUnavailable", "the streaming client disconnected");
      const authenticatedUser = await this.authenticator.authenticate(request);
      const user = await this.impersonateRequestUser(request, authenticatedUser, url);
      auditSession?.setUser(authenticatedUser);
      auditSession?.setImpersonatedUser(user === authenticatedUser ? undefined : user);
      auditSession?.record("RequestReceived");
      requestReceived = true;
      const segments = decodePath(url.pathname);
      const attributes = await requestAuthorizationAttributes(request, url, segments, this.servedRegistry, (group, version) => this.apiServiceFor(group, version));
      admission = await this.apiPriorityAndFairness.admit(user, attributes, admissionAbort.signal, url);
      await this.authorizer.authorize(user, attributes);
      const route = parseResourceRoute(segments, this.servedRegistry);
      if (route.resource?.group === "" && route.resource.kind === "Pod" && route.subresource === "log") {
        if (request.method !== "GET") throw new ApiError("MethodNotAllowed", "Pod logs accept GET requests");
        const protocol = webSocketReaderProtocol(request);
        const upstream = await this.openPodLogStream(url, route, socket);
        const session = await streamWebSocketReader(request, socket, head, upstream, protocol);
        markResponse(101);
        admission.release();
        await session.closed;
        return;
      }
      if (route.subresource === "proxy") {
        const admittedRoute = await this.admitProxyConnect(request, route, user);
        const target = await this.coreProxyTarget(admittedRoute, url);
        const session = await proxyUpgradeRequest(request, socket, head, target.url, {
          headers: proxyRequestHeaders(request, target), stripIdentityHeaders: true,
          skipTLSVerification: target.skipTLSVerification,
          ...(target.ca === undefined ? {} : { ca: target.ca }),
          ...(target.servername === undefined ? {} : { servername: target.servername }),
        });
        markResponse(session.statusCode);
        admission.release();
        await session.closed;
        return;
      }
      const admittedUrl = await this.admitPodConnect(request, url, route, user);
      const session = await this.proxyPodStream(request, socket, head, admittedUrl, route);
      markResponse(session.statusCode);
      admission.release();
      await session.closed;
    } catch (error) {
      const failure = error instanceof ApiError
        ? error
        : new ApiError("ServiceUnavailable", "the node streaming endpoint could not be reached");
      if (!requestReceived) {
        auditSession?.setUser(undefined);
        auditSession?.record("RequestReceived");
      }
      if (!responseStarted && !socket.destroyed) {
        markResponse(failure.code);
        writeUpgradeError(socket, failure.code, JSON.stringify(failure.toStatus()), "application/json; charset=utf-8");
      }
    } finally {
      admission?.release();
      socket.removeListener("close", abortAdmission);
      if (responseStarted) {
        const status = {
          apiVersion: "v1",
          kind: "Status",
          metadata: {},
          status: statusCode >= 400 ? "Failure" : "Success",
          code: statusCode,
        };
        auditSession?.record("ResponseComplete", status);
      }
      this.activeRequests = Math.max(0, this.activeRequests - 1);
      this.notifyRequestDrainWaiters();
    }
  }

  private async admitPodConnect(request: IncomingMessage, url: URL, route: ParsedRoute, user: UserInfo): Promise<URL> {
    const resource = route.resource;
    const operation = route.subresource;
    if (resource?.group !== "" || resource.plural !== "pods" || podConnectKind(operation) === undefined || operation === undefined) {
      throw new ApiError("NotFound", "streaming endpoint not found");
    }
    if (route.namespace === undefined || route.name === undefined) {
      throw new ApiError("BadRequest", "Pod streaming requires a namespaced Pod path");
    }
    if (request.method !== "GET" && request.method !== "POST") {
      throw new ApiError("MethodNotAllowed", "Pod streaming accepts GET and POST requests");
    }
    if (url.searchParams.has("dryRun")) {
      throw new ApiError("BadRequest", "dryRun is not supported");
    }
    const warnings: string[] = [];
    const reinvocable = new Set<string>();
    let current = await this.runMutatingAdmissionPolicies(request, resource, route, "CONNECT",
      podConnectOptions(operation, url), undefined, user, false, warnings, reinvocable);
    const mutated = await this.runAdmissionWebhooks("mutatingwebhookconfigurations", resource, route,
      "CONNECT", current, undefined, user, false, undefined, warnings);
    if (mutated === undefined) throw new ApiError("InternalError", "admission removed the connection options");
    if (!isDeepStrictEqual(current, mutated) && reinvocable.size > 0) {
      current = await this.runMutatingAdmissionPolicies(request, resource, route, "CONNECT", mutated, undefined,
        user, false, warnings, reinvocable, true);
    } else current = mutated;
    await this.runValidatingAdmissionPolicies(request, resource, route, "CONNECT", current, undefined, user, false, undefined, warnings);
    await this.runAdmissionWebhooks("validatingwebhookconfigurations", resource, route,
      "CONNECT", current, undefined, user, false, undefined, warnings);
    return podConnectUrl(url, current);
  }

  private async proxyPodStream(
    request: IncomingMessage,
    socket: Duplex,
    head: Buffer,
    url: URL,
    route: ParsedRoute,
  ): Promise<Awaited<ReturnType<typeof proxyUpgradeRequest>>> {
    const operation = route.subresource;
    if (
      route.resource?.plural !== "pods" || route.group !== "" ||
      (operation !== "exec" && operation !== "attach" && operation !== "portforward")
    ) {
      throw new ApiError("NotFound", "streaming endpoint not found");
    }
    if (route.namespace === undefined || route.name === undefined) {
      throw new ApiError("BadRequest", "Pod streaming requires a namespaced Pod path");
    }
    if (request.method !== "GET" && request.method !== "POST") {
      throw new ApiError("MethodNotAllowed", "Pod streaming accepts GET and POST requests");
    }
    const pod = await this.store.get(route.resource, route.namespace, route.name);
    if (pod === undefined) throw notFound("Pod", route.name, route.namespace);
    const metadata = isRecord(pod.metadata) ? pod.metadata : {};
    const spec = isRecord(pod.spec) ? pod.spec : {};
    const uid = typeof metadata.uid === "string" ? metadata.uid : "";
    const nodeName = typeof spec.nodeName === "string" ? spec.nodeName : "";
    if (uid === "") throw new ApiError("ServiceUnavailable", "Pod identity is not available for streaming");
    if (nodeName === "") throw new ApiError("ServiceUnavailable", "Pod is not assigned to a node");
    let containerName: string | undefined;
    if (operation === "exec" || operation === "attach") {
      const annotations = isRecord(metadata.annotations) ? metadata.annotations : {};
      const defaultContainer = annotations["kubectl.kubernetes.io/default-container"];
      const regularContainers = Array.isArray(spec.containers) ? spec.containers.filter(isRecord) : [];
      const container = url.searchParams.get("container") ??
        (typeof defaultContainer === "string" ? defaultContainer : undefined) ??
        (typeof regularContainers[0]?.name === "string" ? regularContainers[0].name : undefined);
      if (container === undefined || container === "") throw new ApiError("BadRequest", "Pod has no container available for streaming");
      containerName = container;
    }
    const targetSegments = operation === "portforward"
      ? ["portForward", route.namespace, route.name, uid]
      : [operation, route.namespace, route.name, uid, containerName as string];
    const target = await this.nodeStreamTarget(nodeName, targetSegments, url.search);
    return proxyUpgradeRequest(request, socket, head, target, {
      ...(this.nodeStreamBearerToken === undefined ? {} : { headers: { authorization: `Bearer ${this.nodeStreamBearerToken}` } }),
      ...(this.nodeStreamTlsCa === undefined ? {} : { ca: this.nodeStreamTlsCa }),
    });
  }

  private async nodeStreamTarget(nodeName: string, targetSegments: string[], search: string): Promise<URL> {
    const nodes = this.registry.getByPlural("nodes", "", "v1");
    if (nodes === undefined) throw new ApiError("ServiceUnavailable", "Node discovery is unavailable");
    const node = await this.store.get(nodes, undefined, nodeName);
    if (node === undefined) throw notFound("Node", nodeName);
    const nodeStatus = isRecord(node.status) ? node.status : {};
    const nodeAddresses = Array.isArray(nodeStatus.addresses) ? nodeStatus.addresses.filter(isRecord) : [];
    const address = this.nodeStreamPreferredAddressTypes
      .map((type) => nodeAddresses.find((entry) => entry.type === type)?.address)
      .find((value): value is string => typeof value === "string" && value !== "");
    if (address === undefined) throw new ApiError("ServiceUnavailable", `Node ${nodeName} has no usable address`);
    const daemonEndpoints = isRecord(nodeStatus.daemonEndpoints) ? nodeStatus.daemonEndpoints : {};
    const kubeletEndpoint = isRecord(daemonEndpoints.kubeletEndpoint) ? daemonEndpoints.kubeletEndpoint : {};
    const advertisedPort = kubeletEndpoint.Port ?? kubeletEndpoint.port;
    const advertisedPortIsValid = typeof advertisedPort === "number" && Number.isSafeInteger(advertisedPort) &&
      advertisedPort > 0 && advertisedPort <= 65_535;
    const port = this.nodeStreamPort ?? (advertisedPortIsValid ? advertisedPort : 10_250);

    const targetPath = "/" + targetSegments.map(encodeURIComponent).join("/");
    const host = address.replace(/^\[|\]$/g, "");
    if (isIP(host) === 0 && !/^(?=.{1,253}\.?$)[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?(?:\.[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?)*\.?$/.test(host)) {
      throw new ApiError("ServiceUnavailable", `Node ${nodeName} has an invalid streaming address`);
    }
    const targetHost = host.includes(":") ? `[${host}]` : host;
    let target: URL;
    try {
      target = new URL(`${this.nodeStreamScheme}://${targetHost}:${port}${targetPath}${search}`);
    } catch {
      throw new ApiError("ServiceUnavailable", `Node ${nodeName} has an invalid streaming address`);
    }
    return target;
  }

  private coreProxyTarget(route: ParsedRoute, url: URL): Promise<CoreProxyTarget> {
    return new CoreApiProxy(this.store, this.registry).target(route, url,
      (name) => this.nodeStreamTarget(name, [], ""), {
        ...(this.nodeStreamTlsCa === undefined ? {} : { ca: this.nodeStreamTlsCa }),
        ...(this.nodeStreamBearerToken === undefined ? {} : { authorization: "Bearer " + this.nodeStreamBearerToken }),
      });
  }

  private async admitProxyConnect(
    request: IncomingMessage, route: ParsedRoute, user: UserInfo,
  ): Promise<ParsedRoute> {
    const resource = route.resource;
    if (resource?.group !== "" || !["pods", "services", "nodes"].includes(resource.plural)) {
      throw new ApiError("NotFound", "proxy subresource not found");
    }
    const warnings: string[] = [];
    const reinvocable = new Set<string>();
    const options: KubernetesObject = {
      apiVersion: "v1", kind: resource.kind + "ProxyOptions", metadata: {},
      path: (route.proxyPath ?? []).join("/"),
    };
    let current = await this.runMutatingAdmissionPolicies(request, resource, route, "CONNECT",
      options, undefined, user, false, warnings, reinvocable);
    const mutated = await this.runAdmissionWebhooks("mutatingwebhookconfigurations", resource, route,
      "CONNECT", current, undefined, user, false, undefined, warnings);
    if (mutated === undefined) throw new ApiError("InternalError", "admission removed the proxy options");
    current = !isDeepStrictEqual(current, mutated) && reinvocable.size > 0
      ? await this.runMutatingAdmissionPolicies(request, resource, route, "CONNECT", mutated, undefined,
        user, false, warnings, reinvocable, true)
      : mutated;
    await this.runValidatingAdmissionPolicies(request, resource, route, "CONNECT", current, undefined, user, false, undefined, warnings);
    await this.runAdmissionWebhooks("validatingwebhookconfigurations", resource, route, "CONNECT",
      current, undefined, user, false, undefined, warnings);
    if (current.apiVersion !== "v1" || current.kind !== options.kind || typeof current.path !== "string") {
      throw new ApiError("BadRequest", "admission returned invalid proxy options");
    }
    return { ...route, proxyPath: current.path.split("/").filter(Boolean) };
  }

  private async openPodLogStream(url: URL, route: ParsedRoute, client: ServerResponse | Duplex): Promise<IncomingMessage> {
    if (route.resource === undefined || route.namespace === undefined || route.name === undefined) {
      throw new ApiError("BadRequest", "Pod logs require a namespaced Pod path");
    }
    const options = parsePodLogOptions(url.searchParams, route.name);
    const pod = await this.store.get(route.resource, route.namespace, route.name);
    if (pod === undefined) throw notFound("Pod", route.name, route.namespace);
    const spec = isRecord(pod.spec) ? pod.spec : {};
    const containers = Array.isArray(spec.containers) ? spec.containers.filter(isRecord) : [];
    const all = [...containers, ...(Array.isArray(spec.initContainers) ? spec.initContainers.filter(isRecord) : []),
      ...(Array.isArray(spec.ephemeralContainers) ? spec.ephemeralContainers.filter(isRecord) : [])];
    const container = options.container ?? (containers.length === 1 && typeof containers[0]?.name === "string" ? containers[0].name : undefined);
    if (!container) throw new ApiError("BadRequest", `a container name must be specified for pod ${route.name}, choose one of: ${all.map((entry) => entry.name).join(", ")}`);
    if (!all.some((entry) => entry.name === container)) throw new ApiError("BadRequest", `container ${container} is not valid for pod ${route.name}`);
    const nodeName = typeof spec.nodeName === "string" ? spec.nodeName : "";
    const uid = typeof pod.metadata.uid === "string" ? pod.metadata.uid : "";
    if (!nodeName || !uid) throw new ApiError("ServiceUnavailable", "Pod is not assigned to a node");
    const query = new URLSearchParams(url.searchParams);
    query.delete("container");
    query.set("uid", uid);
    const target = await this.nodeStreamTarget(nodeName, ["containerLogs", route.namespace, route.name, container], "?" + query.toString());
    const headers = this.nodeStreamBearerToken === undefined ? {} : { authorization: `Bearer ${this.nodeStreamBearerToken}` };
    const upstream = await new Promise<IncomingMessage>((resolve, reject) => {
      const request = target.protocol === "https:"
        ? requestHttps(target, { method: "GET", headers, ...(this.nodeStreamTlsCa === undefined ? {} : { ca: this.nodeStreamTlsCa }),
            rejectUnauthorized: !options.insecureSkipTLSVerifyBackend }, resolve)
        : requestHttp(target, { method: "GET", headers }, resolve);
      const abort = (): void => { request.destroy(); };
      client.once("close", abort);
      request.once("close", () => client.removeListener("close", abort));
      request.once("error", (error) => reject(new ApiError("ServiceUnavailable", `Node ${nodeName} logs are unavailable: ${error.message}`)));
      request.setTimeout(30_000, () => request.destroy(new Error("node log request timed out")));
      request.end();
    });
    upstream.setTimeout(0);
    if (upstream.statusCode !== 200) {
      const chunks: Buffer[] = [];
      let length = 0;
      for await (const chunk of upstream) {
        const data = Buffer.from(chunk as Uint8Array);
        length += data.length;
        if (length > 65_536) { upstream.destroy(); break; }
        chunks.push(data);
      }
      const code = upstream.statusCode;
      const reason = code === 400 ? "BadRequest" : code === 404 ? "NotFound" : code === 422 ? "Invalid" : "ServiceUnavailable";
      throw new ApiError(reason, Buffer.concat(chunks).toString("utf8") || `Node ${nodeName} returned HTTP ${code}`);
    }
    return upstream;
  }

  private async handlePodLogs(response: ServerResponse, url: URL, route: ParsedRoute, method: string, releaseRequestSeat: () => void): Promise<void> {
    if (method !== "GET" && method !== "HEAD") throw new ApiError("MethodNotAllowed", "Pod logs accept GET requests");
    const upstream = await this.openPodLogStream(url, route, response);
    try {
      releaseRequestSeat();
      response.writeHead(200, { "content-type": "text/plain; charset=utf-8", "cache-control": "no-cache" });
      if (method === "HEAD") { upstream.destroy(); response.end(); return; }
      await pipeline(upstream, response);
    } catch (error) {
      if (response.destroyed) return;
      if (response.headersSent) { response.destroy(); return; }
      throw error;
    }
  }

  private async requestAttributes(request: IncomingMessage, url: URL): Promise<{ attributes: AuthorizationAttributes; routeError?: unknown }> {
    try {
      return { attributes: await requestAuthorizationAttributes(request, url, decodePath(url.pathname), this.servedRegistry,
        (group, version) => this.apiServiceFor(group, version)) };
    } catch (error) {
      if (!(error instanceof ApiError) || error.reason !== "NotFound") throw error;
      return { routeError: error, attributes: {
        verb: request.method === "HEAD" ? "get" : (request.method ?? "GET").toLowerCase(),
        nonResourceURL: url.pathname,
      } };
    }
  }

  private async impersonateRequestUser(request: IncomingMessage, authenticatedUser: UserInfo, url: URL): Promise<UserInfo> {
    const headerEntries: Array<[string, string]> = [];
    for (let index = 0; index + 1 < request.rawHeaders.length; index += 2) {
      const name = request.rawHeaders[index];
      const value = request.rawHeaders[index + 1];
      if (name !== undefined && value !== undefined) headerEntries.push([name, value]);
    }
    return impersonateUser(authenticatedUser, headerEntries, (user, attributes) => this.authorizer.authorize(user, attributes),
      async () => (await this.requestAttributes(request, url)).attributes);
  }

  private async handleRequest(request: IncomingMessage, response: ServerResponse): Promise<void> {
    let url: URL;
    try {
      url = new URL(request.url ?? "/", "http://kubernetes.default");
    } catch {
      throw new ApiError("BadRequest", "request URL is invalid");
    }
    const requestId = randomUUID();
    const incomingAuditID = request.headers["audit-id"];
    const auditID = typeof incomingAuditID === "string" && incomingAuditID !== "" ? incomingAuditID : requestId;
    response.setHeader("x-kubernetes-request-id", requestId);
    if (this.auditLogger.enabled) response.setHeader("Audit-ID", auditID);
    const auditSession = this.auditLogger.enabled
      ? this.auditLogger.start(await this.auditRequestContext(request, url, auditID), request)
      : undefined;
    let requestReceived = false;
    if (auditSession !== undefined) {
      response.once("finish", () => {
        if (!requestReceived) {
          auditSession.setUser(undefined);
          auditSession.record("RequestReceived");
        }
        auditSession.responseComplete(response);
      });
    }
    response.setHeader("x-content-type-options", "nosniff");
    const requestOrigin = request.headers.origin;
    if (this.corsAllowedOrigins.size > 0 && requestOrigin !== undefined) {
      const currentVary = response.getHeader("vary");
      const varyEntries = (Array.isArray(currentVary) ? currentVary.join(",") : currentVary?.toString() ?? "")
        .split(",").map((entry) => entry.trim()).filter(Boolean);
      if (!varyEntries.some((entry) => entry.toLowerCase() === "origin")) varyEntries.push("Origin");
      response.setHeader("vary", varyEntries.join(", "));
    }
    const corsOriginAllowed = typeof requestOrigin === "string" && this.corsAllowedOrigins.has(requestOrigin);
    if (corsOriginAllowed) {
      response.setHeader("access-control-allow-origin", requestOrigin);
      response.setHeader("access-control-allow-methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS");
    }
    const allowedHeaders = new Set([
      "authorization", "content-type", "accept", "audit-id", "impersonate-user", "impersonate-group", "impersonate-uid",
    ]);
    const requestedHeaders = request.headers["access-control-request-headers"];
    const requestedHeaderValues = Array.isArray(requestedHeaders) ? requestedHeaders :
      typeof requestedHeaders === "string" ? [requestedHeaders] : [];
    for (const value of requestedHeaderValues) {
      for (const rawHeader of value.split(",")) {
        const header = rawHeader.trim().toLowerCase();
        if (/^impersonate-extra-[a-z0-9._%+-]+$/.test(header)) allowedHeaders.add(header);
      }
    }
    if (corsOriginAllowed) response.setHeader("access-control-allow-headers", [...allowedHeaders].join(", "));
    if (request.method === "OPTIONS" && (request.headers["access-control-request-method"] !== undefined ||
        !isCoreProxyPath(new URL(request.url ?? "/", "http://kubernetes.default").pathname))) {
      auditSession?.setUser(undefined);
      auditSession?.record("RequestReceived");
      requestReceived = true;
      response.statusCode = 204;
      response.end();
      return;
    }

    let admission: ApiAdmission | undefined;
    const admissionAbort = new AbortController();
    const abortAdmission = (): void => {
      if (!response.writableEnded) admissionAbort.abort();
    };
    request.once("aborted", abortAdmission);
    response.once("close", abortAdmission);
    try {
      const authenticatedUser = await this.authenticator.authenticate(request);
      const user = await this.impersonateRequestUser(request, authenticatedUser, url);
      auditSession?.setUser(authenticatedUser);
      auditSession?.setImpersonatedUser(user === authenticatedUser ? undefined : user);
      auditSession?.record("RequestReceived");
      requestReceived = true;
      const segments = decodePath(url.pathname);
      const { attributes, routeError } = await this.requestAttributes(request, url);
      admission = await this.apiPriorityAndFairness.admit(user, attributes, admissionAbort.signal, url);
      response.setHeader("X-Kubernetes-PF-FlowSchema-UID", admission.flowSchemaUid);
      response.setHeader("X-Kubernetes-PF-PriorityLevel-UID", admission.priorityLevelUid);
      if (routeError !== undefined) throw routeError;
      await this.authorizer.authorize(user, attributes);
      if (await this.discoveryHandler.handle(request, response, segments, user, url)) return;
      if (await this.handleAggregatedApiRequest(request, response, url, segments, user, attributes, admission.release)) return;
      const route = parseResourceRoute(segments, this.servedRegistry);
      const deprecation = route.resource === undefined ? undefined : builtinDeprecation(route.resource, this.emulationVersion);
      if (deprecation !== undefined && route.resource !== undefined) {
        this.metrics.observeDeprecatedApi(route.group, route.version, route.resource.plural, route.subresource, deprecation.removedRelease);
        auditSession?.addAnnotation("k8s.io/deprecated", "true");
        if (deprecation.removedRelease) auditSession?.addAnnotation("k8s.io/removed-release", deprecation.removedRelease);
      }
      const warning = deprecation?.warning ?? route.resource?.deprecationWarning;
      if (warning !== undefined) {
        const quoted = quoteHeaderText(warning);
        response.setHeader("warning", "299 - " + quoted);
      }
      try {
        await this.handleResource(request, response, url, route, user, admission.release);
      } catch (error) {
        if (!(error instanceof ApiError) || route.resource === undefined) throw error;
        throw resourceRequestError(error, route, route.resource, this.registry, requestBodies.get(request));
      }
    } catch (error) {
      if (request.aborted || response.writableEnded || response.destroyed) return;
      if (!requestReceived && auditSession !== undefined) {
        auditSession.setUser(undefined);
        auditSession.record("RequestReceived");
        requestReceived = true;
      }
      if (error instanceof ApiError) {
        if (error instanceof ApiPriorityAndFairnessError) {
          response.setHeader("X-Kubernetes-PF-FlowSchema-UID", error.flowSchemaUid);
          response.setHeader("X-Kubernetes-PF-PriorityLevel-UID", error.priorityLevelUid);
        }
        // The rest of a body that is too large is not worth reading.
        sendJson(response, error.code, error.toStatus(), error.code === 429
          ? { "retry-after": String(error.details.retryAfterSeconds ?? 1) }
          : request.complete ? {} : { connection: "close" });
        return;
      }
      const message = error instanceof Error ? error.message : "unexpected server error";
      console.error("Kubernetes API request failed", requestId, message);
      const failure = new ApiError("InternalError", "an internal error occurred");
      sendJson(response, failure.code, failure.toStatus());
    } finally {
      admission?.release();
      request.removeListener("aborted", abortAdmission);
      response.removeListener("close", abortAdmission);
    }
  }

  private async shutdown(): Promise<void> {
    this.authenticator.close();
    this.authorizer.close();
    await this.kubernetesServiceEndpoints?.close().catch((error: unknown) =>
      console.error("API service endpoint cleanup failed", error));
    // A pending listen can still be initializing storage or binding its socket.
    await this.startupPromise?.catch(() => undefined);
    await this.definitionWatch;
    await this.serviceAccountWatch;
    await this.serviceIPMaintenance;
    const server = this.server;
    if (server?.listening && this.shutdownDelayMs > 0) await new Promise<void>((resolve) => setTimeout(resolve, this.shutdownDelayMs));
    const retryShutdownDeadline = this.shutdownSendRetryAfter
      ? Date.now() + this.shutdownGracePeriodMs
      : undefined;
    if (this.shutdownSendRetryAfter) {
      this.rejectingNewRequests = true;
      await this.waitForNonLongRunningRequests(Math.max(0, (retryShutdownDeadline ?? Date.now()) - Date.now()));
    }
    this.server = undefined;
    let serverClosed = Promise.resolve();
    if (server !== undefined) {
      serverClosed = new Promise<void>((resolve) => {
        server.close(() => resolve());
      });
      server.closeIdleConnections();
    }
    await this.apiPriorityAndFairness.close();

    const drainDeadline = retryShutdownDeadline ?? Date.now() + this.shutdownGracePeriodMs;
    if (this.activeWatchClosers.size > 0 && this.shutdownWatchTerminationGracePeriodMs > 0) {
      const watchGrace = Math.min(this.shutdownWatchTerminationGracePeriodMs, Math.max(0, drainDeadline - Date.now()));
      if (watchGrace > 0) await new Promise<void>((resolve) => setTimeout(resolve, watchGrace));
    }
    for (const closeWatch of this.activeWatchClosers) closeWatch();
    this.activeWatchClosers.clear();

    const remainingGrace = Math.max(0, drainDeadline - Date.now());
    await this.waitForActiveRequests(remainingGrace);
    for (const socket of this.activeUpgradeSockets) socket.destroy();
    const serverDrained = await this.waitForServerClose(serverClosed, Math.max(0, drainDeadline - Date.now()));
    if (!serverDrained && server !== undefined) server.closeAllConnections();
    await serverClosed;
    await this.auditLogger.close();
  }

  private async waitForServerClose(serverClosed: Promise<void>, timeoutMs: number): Promise<boolean> {
    if (timeoutMs <= 0) return false;
    return await new Promise<boolean>((resolve) => {
      let finished = false;
      const finish = (closed: boolean): void => {
        if (finished) return;
        finished = true;
        clearTimeout(timeout);
        resolve(closed);
      };
      const timeout = setTimeout(() => finish(false), timeoutMs);
      void serverClosed.then(() => finish(true));
    });
  }

  private async waitForActiveRequests(timeoutMs: number): Promise<void> {
    if (this.activeRequests === 0 || timeoutMs <= 0) return;
    await new Promise<void>((resolve) => {
      let finished = false;
      const finish = (): void => {
        if (finished) return;
        finished = true;
        clearTimeout(timeout);
        this.activeRequestDrainWaiters.delete(finish);
        resolve();
      };
      const timeout = setTimeout(finish, timeoutMs);
      this.activeRequestDrainWaiters.add(finish);
    });
  }

  private async waitForNonLongRunningRequests(timeoutMs: number): Promise<void> {
    if (this.activeNonLongRunningRequests === 0 || timeoutMs <= 0) return;
    await new Promise<void>((resolve) => {
      let finished = false;
      const finish = (): void => {
        if (finished) return;
        finished = true;
        clearTimeout(timeout);
        this.nonLongRunningRequestDrainWaiters.delete(finish);
        resolve();
      };
      const timeout = setTimeout(finish, timeoutMs);
      this.nonLongRunningRequestDrainWaiters.add(finish);
    });
  }

  private notifyRequestDrainWaiters(): void {
    if (this.activeRequests === 0) {
      for (const resolve of this.activeRequestDrainWaiters) resolve();
      this.activeRequestDrainWaiters.clear();
    }
    if (this.activeNonLongRunningRequests === 0) {
      for (const resolve of this.nonLongRunningRequestDrainWaiters) resolve();
      this.nonLongRunningRequestDrainWaiters.clear();
    }
  }

  private async auditRequestContext(request: IncomingMessage, url: URL, auditID: string): Promise<AuditRequestContext> {
    const method = request.method ?? "GET";
    const defaultVerb = method.toLowerCase();
    let match: AuditRequestMatch;
    let objectRef: Record<string, unknown> | undefined;
    try {
      const segments = decodePath(url.pathname);
      const attributes = await requestAuthorizationAttributes(request, url, segments, this.servedRegistry, (group, version) => this.apiServiceFor(group, version));
      if (attributes.nonResourceURL !== undefined) {
        match = {
          username: "",
          groups: [],
          verb: method.toLowerCase(),
          nonResourceURL: attributes.nonResourceURL,
        };
      } else {
        match = {
          username: "",
          groups: [],
          verb: attributes.verb,
          group: attributes.group!,
          resource: attributes.resource!,
          ...(attributes.subresource === undefined ? {} : { subresource: attributes.subresource }),
          ...(attributes.namespace === undefined ? {} : { namespace: attributes.namespace }),
          ...(attributes.name === undefined ? {} : { name: attributes.name }),
        };
        if (attributes.name !== undefined || attributes.verb === "create") {
          objectRef = {
            apiGroup: attributes.group!,
            apiVersion: segments[0] === "apis" ? segments[2] : segments[1],
            resource: attributes.resource!,
            ...(attributes.namespace === undefined ? {} : { namespace: attributes.namespace }),
            ...(attributes.name === undefined ? {} : { name: attributes.name }),
            ...(attributes.subresource === undefined ? {} : { subresource: attributes.subresource }),
          };
        }
      }
    } catch {
      match = { username: "", groups: [], verb: defaultVerb, nonResourceURL: url.pathname };
    }
    return {
      auditID,
      requestURI: request.url ?? url.pathname,
      match,
      ...(objectRef === undefined ? {} : { objectRef }),
      sourceIPs: auditSourceIPs(request),
      ...(typeof request.headers["user-agent"] === "string" ? { userAgent: request.headers["user-agent"] } : {}),
    };
  }

  private async bootstrapSystemNamespaces(): Promise<void> {
    if (this.bootstrapped) return;
    const namespaces = this.registry.getByPlural("namespaces");
    if (namespaces !== undefined) {
      for (const name of ["default", "kube-node-lease", "kube-public", "kube-system"]) {
        if (await this.store.get(namespaces, undefined, name) !== undefined) continue;
        try {
          await this.store.create(namespaces, {
            apiVersion: "v1",
            kind: "Namespace",
            metadata: {
              name,
              uid: randomUUID(),
              creationTimestamp: new Date().toISOString(),
              labels: { "kubernetes.io/metadata.name": name },
              ...(name === "kube-public"
                ? { annotations: { "kubernetes.io/description": "Public namespace for cluster information." } }
                : {}),
            },
            spec: { finalizers: ["kubernetes"] },
            status: { phase: "Active" },
          });
        } catch (error) {
          if (!(error instanceof ApiError) || error.reason !== "AlreadyExists") throw error;
        }
      }
    }
    if (namespaces !== undefined) {
      for (const name of ["default", "kube-node-lease", "kube-public", "kube-system"]) {
        await this.serviceAccountController.ensureDefaultServiceAccount(name);
      }
    }
    await this.bootstrapSystemPriorityClasses();
    await this.bootstrapKubernetesService();
    await this.bootstrapSystemDnsService();
    await bootstrapSystemRbac(this.store, this.registry, {
      emulationVersion: this.emulationVersion,
      genericWorkload: this.genericWorkload,
      compositePodGroup: this.compositePodGroup,
    });
    await this.syncAuthenticationConfigMap();
    await this.bootstrapCustomResourceDefinitions();
    this.watchCustomResourceDefinitions();
    await bootstrapApiPriorityAndFairness(this.store, this.registry);
    this.bootstrapped = true;
  }

  private async syncAuthenticationConfigMap(): Promise<void> {
    const resource = this.registry.getByPlural("configmaps", "", "v1");
    if (resource === undefined) return;
    const name = "extension-apiserver-authentication";
    const data: Record<string, string> = { ...this.authenticationConfigHeaders };
    if (this.clientCaFile !== undefined) data["client-ca-file"] = readFileSync(this.clientCaFile, "utf8");
    if (this.requestHeaderClientCaFile !== undefined) data["requestheader-client-ca-file"] = readFileSync(this.requestHeaderClientCaFile, "utf8");
    const current = await this.store.get(resource, "kube-system", name);
    try {
      if (current === undefined) {
        await this.store.create(resource, { apiVersion: resource.apiVersion, kind: resource.kind,
          metadata: { name, namespace: "kube-system", uid: randomUUID(), creationTimestamp: new Date().toISOString() }, data });
      } else if (!isDeepStrictEqual(current.data ?? {}, data)) {
        await this.store.update(resource, { ...current, data }, current.metadata.resourceVersion);
      }
    } catch (error) {
      if (!(error instanceof ApiError) || !["AlreadyExists", "Conflict"].includes(error.reason)) throw error;
    }
  }

  private async bootstrapKubernetesService(): Promise<void> {
    const resource = this.registry.getByPlural("services");
    if (resource === undefined || await this.store.get(resource, "default", "kubernetes") !== undefined) return;
    try {
      await this.serviceAllocator.create({
        apiVersion: "v1",
        kind: "Service",
        metadata: { name: "kubernetes", namespace: "default", uid: randomUUID(), creationTimestamp: new Date().toISOString() },
        spec: {
          type: "ClusterIP",
          clusterIP: this.serviceAllocator.kubernetesServiceClusterIP(),
          ports: [{ name: "https", protocol: "TCP", port: 443, targetPort: 443 }],
        },
      });
    } catch (error) {
      if (!(error instanceof ApiError) || error.reason !== "AlreadyExists") throw error;
    }
  }

  private async bootstrapSystemDnsService(): Promise<void> {
    const serviceResource = this.registry.getByPlural("services");
    if (serviceResource === undefined) return;
    if (await this.store.get(serviceResource, "kube-system", "kube-dns") !== undefined) return;
    const now = new Date().toISOString();
    try {
      await this.serviceAllocator.create({
        apiVersion: "v1",
        kind: "Service",
        metadata: {
          name: "kube-dns",
          namespace: "kube-system",
          uid: randomUUID(),
          creationTimestamp: now,
          labels: { "k8s-app": "kube-dns" },
        },
        spec: {
          type: "ClusterIP",
          ipFamilyPolicy: "PreferDualStack",
          ports: [
            { name: "dns-udp", port: 53, targetPort: "dns-udp", protocol: "UDP" },
            { name: "dns-tcp", port: 53, targetPort: "dns-tcp", protocol: "TCP" },
          ],
        },
      });
    } catch (error) {
      if (!(error instanceof ApiError) || error.reason !== "AlreadyExists") throw error;
    }
  }

  private async bootstrapSystemPriorityClasses(): Promise<void> {
    const resource = this.registry.getByPlural("priorityclasses", "scheduling.k8s.io", "v1");
    if (resource === undefined) return;
    const now = new Date().toISOString();
    for (const [name, value, description] of [
      ["system-cluster-critical", 2_000_000_000, "Used for critical cluster services."],
      ["system-node-critical", 2_000_001_000, "Used for critical node services."],
    ] as const) {
      if (await this.store.get(resource, undefined, name) !== undefined) continue;
      try {
        await this.store.create(resource, {
          apiVersion: "scheduling.k8s.io/v1",
          kind: "PriorityClass",
          metadata: { name, uid: randomUUID(), creationTimestamp: now },
          value,
          globalDefault: false,
          description,
        });
      } catch (error) {
        if (!(error instanceof ApiError) || error.reason !== "AlreadyExists") throw error;
      }
    }
  }

  private customResourceDefinitionResource(): ResourceDefinition | undefined {
    return this.registry.getByPlural("customresourcedefinitions", "apiextensions.k8s.io", "v1");
  }

  private async relocateLegacyBuiltinVersions(): Promise<void> {
    for (const beta of this.registry.list()) {
      const storageVersion = builtinStorageVersion(beta);
      if (storageVersion === undefined || beta.version === storageVersion) continue;
      const current = this.registry.getByPlural(beta.plural, beta.group, storageVersion);
      if (current === undefined) continue;
      const legacy = { ...beta, storageVersion: beta.version };
      for (const object of (await this.backingStore.list(legacy)).items) {
        const name = object.metadata.name, revision = object.metadata.resourceVersion;
        if (name === undefined || revision === undefined) throw new Error("legacy " + beta.kind + " has no identity or revision");
        try {
          await this.backingStore.transact([
            { type: "create", resource: current, object: convertBuiltinVersion(object, current, storageVersion) },
            { type: "delete", resource: legacy, object, expectedResourceVersion: revision },
          ]);
        } catch (error) {
          if (error instanceof ApiError && ["Conflict", "AlreadyExists", "NotFound"].includes(error.reason) &&
            await this.backingStore.get(legacy, undefined, name) === undefined) continue;
          throw error;
        }
      }
    }
  }

  private async bootstrapCustomResourceDefinitions(): Promise<void> {
    const resource = this.customResourceDefinitionResource();
    if (resource === undefined) return;
    const snapshot = await this.store.list(resource);
    for (const definition of snapshot.items) {
      try {
        await this.relocateLegacyCustomResources(definition);
        if (typeof definition.metadata.name === "string") await this.reconcileCustomResourceDefinition(definition.metadata.name);
      } catch (error) {
        const name = definition.metadata.name ?? "<unnamed>";
        console.error("CustomResourceDefinition could not be registered", name, error instanceof Error ? error.message : String(error));
      }
    }
  }

  private watchCustomResourceDefinitions(): void {
    const resource = this.customResourceDefinitionResource();
    if (resource === undefined) return;
    const reconcile = async (name: string): Promise<void> => {
      try {
        await this.reconcileCustomResourceDefinition(name);
      } catch (error) {
        console.error("CustomResourceDefinition could not be reconciled", name, error instanceof Error ? error.message : String(error));
      }
    };
    this.definitionWatch = runWatchLoop(this.store, { resource, includeInitialState: true }, this.definitionWatchAbort.signal, {
      onInitial: async (changes) => {
        const names = new Set(changes.map((change) => change.object.metadata.name).filter((name): name is string => typeof name === "string"));
        for (const name of new Set([...names, ...this.registeredDefinitions])) await reconcile(name);
      },
      onChange: async (change) => {
        if (typeof change.object.metadata.name === "string") await reconcile(change.object.metadata.name);
      },
      onError: (error) => console.error("CustomResourceDefinition watch failed", error),
    });
  }

  private async relocateLegacyCustomResources(definition: KubernetesObject): Promise<void> {
    const [resource] = this.registry.validateCustomResourceDefinition(definition);
    const versions = Array.isArray(definition.spec?.versions) ? definition.spec.versions.filter(isRecord) : [];
    if (resource === undefined) return;
    for (const version of versions) {
      if (typeof version.name !== "string") continue;
      const legacy = { ...resource, customResourceDefinition: undefined, storageVersion: version.name };
      for (let attempt = 0; attempt < 5; attempt += 1) {
        const snapshot = await this.store.list(legacy);
        if (snapshot.items.length === 0) break;
        try {
          for (const object of snapshot.items) {
            const name = object.metadata.name;
            const revision = object.metadata.resourceVersion;
            if (name === undefined || revision === undefined) throw new Error("legacy custom resource has no identity or revision");
            const existing = await this.store.get(resource, object.metadata.namespace, name);
            if (existing !== undefined) {
              if (await this.store.get(legacy, object.metadata.namespace, name) === undefined) continue;
              throw new Error("legacy custom resource conflicts with existing object " + name);
            } else {
              await this.store.transact([
                { type: "create", resource, object },
                { type: "delete", resource: legacy, object, expectedResourceVersion: revision },
              ]);
            }
          }
          break;
        } catch (error) {
          if (!(error instanceof ApiError) || !["Conflict", "AlreadyExists", "NotFound"].includes(error.reason) || attempt === 4) throw error;
        }
      }
    }
  }

  private validateCustomResourceDefinitionWrite(definition: KubernetesObject, previous?: KubernetesObject): void {
    this.registry.validateCustomResourceDefinition(definition);
    const causes = [
      ...definitionNameCauses(definition, previous),
      ...customResourceDefinitionSchemaCauses(definition, previous),
      ...definitionApprovalCauses(definition, previous),
    ];
    if (causes.length > 0) throw invalid(definition.kind, definition.metadata.name, causes);
    validateCustomResourceCELSchema(definition);
  }

  /** Definitions of one group compete for names, so they are handled one at a time. */
  private serializeDefinitionWork<T>(work: () => Promise<T>): Promise<T> {
    const result = this.definitionWork.then(work);
    this.definitionWork = result.catch(() => undefined);
    return result;
  }

  private async definitionWithStatus(definition: KubernetesObject): Promise<KubernetesObject> {
    const resource = this.customResourceDefinitionResource();
    const definitions = resource === undefined ? [] : (await this.store.list(resource)).items;
    const others = definitions.filter((other) =>
      other.metadata.name !== definition.metadata.name && definitionGroup(other) === definitionGroup(definition));
    return { ...structuredClone(definition), status: definitionStatus(definition, others) };
  }

  private async establishCustomResourceDefinition(name: string): Promise<KubernetesObject | undefined> {
    const resource = this.customResourceDefinitionResource();
    if (resource === undefined) return undefined;
    return this.serializeDefinitionWork(async () => {
      const established = await this.updateDefinitionStatus(resource, name);
      if (established?.namesChanged) await this.reconsiderDefinitionNames(resource, established.definition);
      return established?.definition;
    });
  }

  /** Accepts names, saves the status and serves the definition once it is established. */
  private async updateDefinitionStatus(
    resource: ResourceDefinition,
    name: string,
  ): Promise<{ definition: KubernetesObject; namesChanged: boolean } | undefined> {
    for (let attempt = 0; ; attempt += 1) {
      const current = await this.store.get(resource, undefined, name);
      if (current === undefined) return undefined;
      if (current.metadata.deletionTimestamp !== undefined) {
        this.serveCustomResourceDefinition(current);
        return { definition: current, namesChanged: false };
      }
      this.registry.validateCustomResourceDefinition(current);
      const next = await this.definitionWithStatus(current);
      try {
        const definition = isDeepStrictEqual(current.status, next.status)
          ? current : await this.store.update(resource, next, current.metadata.resourceVersion);
        this.serveCustomResourceDefinition(definition);
        return { definition, namesChanged: !isDeepStrictEqual(current.status?.acceptedNames, definition.status?.acceptedNames) };
      } catch (error) {
        if (!(error instanceof ApiError) || !["Conflict", "NotFound"].includes(error.reason) || attempt >= 15) throw error;
      }
    }
  }

  /** Gives names that a definition no longer uses to the definitions of its group that wait for them. */
  private async reconsiderDefinitionNames(resource: ResourceDefinition, changed: KubernetesObject): Promise<void> {
    if (this.shuttingDown) return;
    for (const waiting of (await this.store.list(resource)).items) {
      const name = waiting.metadata.name;
      if (name === undefined || name === changed.metadata.name || waiting.metadata.deletionTimestamp !== undefined ||
          definitionGroup(waiting) !== definitionGroup(changed) || definitionConditionIsTrue(waiting, "NamesAccepted")) continue;
      await this.updateDefinitionStatus(resource, name);
    }
  }

  private serveCustomResourceDefinition(definition: KubernetesObject): void {
    const name = definition.metadata.name;
    if (name === undefined) return;
    if (definition.metadata.deletionTimestamp === undefined) this.forgetTerminatingDefinition(name);
    else if (!this.terminatingDefinitions.has(name)) this.terminatingDefinitions.set(name, undefined);
    if (definitionConditionIsTrue(definition, "Established")) {
      this.registry.registerCustomResourceDefinition(servedDefinition(definition));
      this.registeredDefinitions.add(name);
    } else this.unregisterCustomResourceDefinition(name);
  }

  private unregisterCustomResourceDefinition(name: string): void {
    this.registry.removeCustomResourceDefinition(name);
    this.registeredDefinitions.delete(name);
  }

  private async reconcileCustomResourceDefinition(name: string): Promise<void> {
    const definition = await this.establishCustomResourceDefinition(name);
    if (definition === undefined) {
      this.unregisterCustomResourceDefinition(name);
      this.forgetTerminatingDefinition(name);
    } else if (definition.metadata.deletionTimestamp !== undefined) await this.finalizeCustomResourceDefinition(name);
  }

  private forgetTerminatingDefinition(name: string): void {
    clearTimeout(this.terminatingDefinitions.get(name)?.timer);
    this.terminatingDefinitions.delete(name);
  }

  /**
   * Deletes the custom resources of a definition that is being deleted, and then removes its cleanup finalizer.
   * Custom resources with finalizers of their own keep the definition until their controllers are done.
   */
  private async finalizeCustomResourceDefinition(name: string): Promise<void> {
    const resource = this.customResourceDefinitionResource();
    if (resource === undefined) return;
    await this.serializeDefinitionWork(async () => {
      for (let attempt = 0; !this.shuttingDown; attempt += 1) {
        const current = await this.store.get(resource, undefined, name);
        if (current?.metadata.deletionTimestamp === undefined ||
            !current.metadata.finalizers?.includes(customResourceCleanupFinalizer)) return;
        const established = definitionConditionIsTrue(current, "Established");
        const remaining = established ? await this.deleteCustomResourcesForDefinition(name) : 0;
        const updated = structuredClone(current);
        if (remaining > 0) setTerminating(updated, "True", "InstanceDeletionInProgress", "CustomResource deletion is in progress");
        else {
          if (established) setTerminating(updated, "False", "InstanceDeletionCompleted", "removed all instances");
          else setTerminating(updated, "False", "NeverEstablished", "resource was never established");
          updated.metadata.finalizers = current.metadata.finalizers.filter((finalizer) => finalizer !== customResourceCleanupFinalizer);
        }
        try {
          if (updated.metadata.finalizers?.length === 0) await this.deleteStoredObject(resource, undefined, name, current);
          else if (!isDeepStrictEqual(current, updated)) await this.store.update(resource, updated, current.metadata.resourceVersion);
        } catch (error) {
          if (!(error instanceof ApiError) || !["Conflict", "NotFound"].includes(error.reason) || attempt >= 15) throw error;
          continue;
        }
        if (remaining > 0) this.scheduleDefinitionFinalization(name);
        return;
      }
    });
  }

  /**
   * Looks for remaining custom resources again, by default after a while because controllers can also remove
   * them through the store. An earlier check that is already planned stays, since it may be for a removal
   * that the caller has not seen.
   */
  private scheduleDefinitionFinalization(name: string, delay = 5_000): void {
    if (this.shuttingDown || !this.terminatingDefinitions.has(name)) return;
    const planned = this.terminatingDefinitions.get(name), due = performance.now() + delay;
    if (planned !== undefined && planned.due <= due) return;
    clearTimeout(planned?.timer);
    const timer = setTimeout(() => {
      if (this.shuttingDown || !this.terminatingDefinitions.has(name)) return;
      this.terminatingDefinitions.set(name, undefined);
      void this.finalizeCustomResourceDefinition(name).catch((error: unknown) => {
        if (this.shuttingDown) return;
        console.error("CustomResourceDefinition could not be finalized", name, error instanceof Error ? error.message : String(error));
        this.scheduleDefinitionFinalization(name);
      });
    }, delay);
    timer.unref();
    this.terminatingDefinitions.set(name, { timer, due });
  }

  /** Requests deletion of every custom resource of the definition and returns how many are left. */
  private async deleteCustomResourcesForDefinition(name: string): Promise<number> {
    const [resource] = this.registry.customResourceDefinitionResources(name);
    if (resource === undefined) return 0;
    for (const object of (await this.store.list(resource)).items) {
      const objectName = object.metadata.name;
      if (objectName === undefined || object.metadata.deletionTimestamp !== undefined) continue;
      try {
        await this.requestStoredDeletion(resource, resource.namespaced ? object.metadata.namespace : undefined, objectName, object, {}, undefined, false);
      } catch (error) {
        if (!(error instanceof ApiError) || !["Conflict", "NotFound"].includes(error.reason)) throw error;
      }
    }
    // Pages come from the store and not from the cache, which may not know what another API server created.
    const page = await this.store.listPage(resource, undefined, { limit: 1 });
    return page.totalCount ?? page.items.length;
  }

  private async refreshCustomResourceDefinition(
    value: KubernetesObject,
    dryRun: boolean,
    statusOnly: boolean,
  ): Promise<KubernetesObject> {
    if (value.kind !== "CustomResourceDefinition" || dryRun || statusOnly || value.metadata.name === undefined ||
        this.customResourceDefinitionResource() === undefined) return value;
    return await this.establishCustomResourceDefinition(value.metadata.name) ?? value;
  }

  private async admissionObjectVersion(
    object: KubernetesObject,
    source: ResourceDefinition,
    target: ResourceDefinition,
    namespace: string | undefined,
    route?: ParsedRoute,
  ): Promise<KubernetesObject> {
    if (object.kind === proxyConnectKind(source, route?.subresource) ||
        (source.group === "" && source.plural === "pods" && object.kind === podConnectKind(route?.subresource))) {
      return structuredClone(object);
    }
    if (route?.subresource === "eviction" && object.kind === "Eviction") {
      return { ...structuredClone(object), apiVersion: "policy/v1", kind: "Eviction" };
    }
    if (source.apiVersion === target.apiVersion) return structuredClone(object);
    if (source.storageVersion !== undefined && target.storageVersion !== undefined) {
      return (await this.convertCustomResourceObjects([object], source, target))[0] ?? object;
    }
    return { ...structuredClone(object), apiVersion: target.apiVersion, kind: target.kind };
  }

  private async callAdmissionWebhook(
    webhook: Record<string, unknown>,
    resource: ResourceDefinition,
    matchedResource: ResourceDefinition,
    route: ParsedRoute,
    operation: "CREATE" | "UPDATE" | "DELETE" | "CONNECT",
    object: KubernetesObject | undefined,
    oldObject: KubernetesObject | undefined,
    user: UserInfo,
    dryRun: boolean,
    options: unknown,
    requestUid: string,
    mutating: boolean,
    admissionWarnings: string[],
  ): Promise<KubernetesObject | undefined> {
    const versions = Array.isArray(webhook.admissionReviewVersions)
      ? webhook.admissionReviewVersions.filter((version): version is string => typeof version === "string")
      : [];
    const reviewVersion = versions.find((version) => version === "v1" || version === "v1beta1");
    if (reviewVersion === undefined) throw new Error("webhook has no supported AdmissionReview version");
    if (!isRecord(webhook.clientConfig)) throw new Error("webhook clientConfig is missing");
    const requestObject = object === undefined
      ? undefined
      : await this.admissionObjectVersion(object, resource, matchedResource, route.namespace, route);
    const requestOldObject = oldObject === undefined
      ? undefined
      : await this.admissionObjectVersion(oldObject, resource, matchedResource, route.namespace, route);
    if (operation === "CREATE" && requestObject !== undefined) {
      delete requestObject.metadata.uid;
      delete requestObject.metadata.resourceVersion;
      delete requestObject.metadata.creationTimestamp;
      delete requestObject.metadata.generation;
    }
    const request: Record<string, unknown> = {
      uid: requestUid,
      kind: admissionKind(matchedResource, route),
      resource: { group: matchedResource.group, version: matchedResource.version, resource: matchedResource.plural },
      requestKind: admissionKind(resource, route),
      requestResource: { group: resource.group, version: resource.version, resource: resource.plural },
      operation,
      ...(route.name === undefined ? {} : { name: route.name }),
      ...(route.namespace === undefined ? {} : { namespace: route.namespace }),
      ...(route.subresource === undefined ? {} : { subResource: route.subresource, requestSubResource: route.subresource }),
      object: operation === "CONNECT" && requestObject !== undefined ? connectWireObject(requestObject) : requestObject ?? null,
      oldObject: requestOldObject ?? null,
      userInfo: {
        username: user.username,
        ...(user.uid === undefined ? {} : { uid: user.uid }),
        groups: user.groups,
        extra: user.extra ?? {},
      },
      dryRun,
      ...(options === undefined ? {} : { options }),
    };
    const timeoutSeconds = typeof webhook.timeoutSeconds === "number" ? webhook.timeoutSeconds : 10;
    if (!Number.isInteger(timeoutSeconds) || timeoutSeconds < 1 || timeoutSeconds > 30) {
      throw new Error("webhook timeoutSeconds must be between 1 and 30");
    }
    const target = await this.webhookClient.target(webhook.clientConfig as unknown as WebhookClientConfig);
    const rawReview = await this.webhookClient.postReview(target, {
      apiVersion: "admission.k8s.io/" + reviewVersion,
      kind: "AdmissionReview",
      request,
    }, timeoutSeconds);
    if (
      !isRecord(rawReview) ||
      rawReview.apiVersion !== "admission.k8s.io/" + reviewVersion ||
      rawReview.kind !== "AdmissionReview" ||
      !isRecord(rawReview.response)
    ) {
      throw new Error("webhook returned an invalid AdmissionReview");
    }
    const response = rawReview.response;
    if (response.uid !== requestUid) throw new Error("webhook returned a mismatched request UID");
    if (typeof response.allowed !== "boolean") throw new Error("webhook response is missing allowed");
    if (!response.allowed) {
      const status = isRecord(response.status) ? response.status : {};
      const name = typeof webhook.name === "string" ? webhook.name : "";
      const explanation = typeof status.message === "string" && status.message !== "" ? status.message :
        typeof status.reason === "string" && status.reason !== "" ? status.reason : undefined;
      const message = `admission webhook "${name}" denied the request` +
        (explanation === undefined ? " without explanation" : ": " + explanation);
      const code = typeof status.code === "number" && Number.isInteger(status.code) && status.code >= 400 && status.code <= 599
        ? status.code
        : 400;
      const reason = code === 400 ? "BadRequest" : code === 401 ? "Unauthorized" : code === 404 ? "NotFound" :
        code === 409 ? "Conflict" : code === 422 ? "Invalid" : code === 429 ? "TooManyRequests" :
          code >= 500 ? "InternalError" : "Forbidden";
      throw new AdmissionRejection(new ApiError(reason, message, {}, code,
        typeof status.reason === "string" && status.reason !== "" ? status.reason : undefined));
    }
    if (response.warnings !== undefined) {
      if (!Array.isArray(response.warnings) || response.warnings.some((warning) => typeof warning !== "string")) {
        throw new Error("webhook returned invalid warnings");
      }
      admissionWarnings.push(...(response.warnings as string[]).map((warning) => warning.slice(0, 120)));
    }
    if (!mutating && (Object.hasOwn(response, "patch") || Object.hasOwn(response, "patchType"))) {
      throw new Error("validating webhook returned a mutation patch");
    }
    if (!mutating) return object;
    if (response.patch === undefined && response.patchType === undefined) return object;
    if (typeof response.patch !== "string" || response.patchType !== "JSONPatch" || requestObject === undefined) {
      throw new Error("mutating webhook must return a JSONPatch patchType and patch");
    }
    let patch: unknown;
    try {
      patch = JSON.parse(Buffer.from(response.patch, "base64").toString("utf8")) as unknown;
    } catch {
      throw new Error("mutating webhook returned an invalid JSONPatch");
    }
    if (operation === "CONNECT") {
      const patched = applyJsonPatch(connectWireObject(requestObject), patch);
      if (!isRecord(patched) || patched.apiVersion !== requestObject.apiVersion || patched.kind !== requestObject.kind ||
        Object.hasOwn(patched, "metadata")) throw new Error("mutating webhook changed connection options identity");
      return { ...patched, metadata: {} } as KubernetesObject;
    }
    const patched = applyJsonPatch(requestObject, patch);
    if (!isRecord(patched) || !isRecord(patched.metadata)) {
      throw new Error("mutating webhook patch did not return an object with metadata");
    }
    if (
      patched.apiVersion !== (route.subresource === "eviction" ? "policy/v1" : matchedResource.apiVersion) ||
      patched.kind !== (route.subresource === "eviction" ? "Eviction" : matchedResource.kind) ||
      patched.metadata.name !== requestObject.metadata.name ||
      patched.metadata.namespace !== requestObject.metadata.namespace
    ) {
      throw new Error("mutating webhook changed object identity");
    }
    const converted = await this.admissionObjectVersion(patched as unknown as KubernetesObject, matchedResource, resource, route.namespace, route);
    return converted;
  }

  private async admissionConditionsMatch(
    webhook: Record<string, unknown>,
    resource: ResourceDefinition,
    matchedResource: ResourceDefinition,
    route: ParsedRoute,
    operation: "CREATE" | "UPDATE" | "DELETE" | "CONNECT",
    object: KubernetesObject | undefined,
    oldObject: KubernetesObject | undefined,
    user: UserInfo,
    dryRun: boolean,
    options: unknown,
    requestUid: string,
  ): Promise<boolean> {
    const conditions = Array.isArray(webhook.matchConditions) ? webhook.matchConditions : [];
    if (conditions.length === 0) return true;
    if (conditions.length > 64) throw new Error("webhook has more than 64 match conditions");
    const requestObject = object === undefined
      ? undefined
      : await this.admissionObjectVersion(object, resource, matchedResource, route.namespace, route);
    const requestOldObject = oldObject === undefined
      ? undefined
      : await this.admissionObjectVersion(oldObject, resource, matchedResource, route.namespace, route);
    if (operation === "CREATE" && requestObject !== undefined) {
      delete requestObject.metadata.uid;
      delete requestObject.metadata.resourceVersion;
      delete requestObject.metadata.creationTimestamp;
      delete requestObject.metadata.generation;
    }
    const request: Record<string, unknown> = {
      uid: requestUid,
      kind: admissionKind(matchedResource, route),
      resource: { group: matchedResource.group, version: matchedResource.version, resource: matchedResource.plural },
      requestKind: admissionKind(resource, route),
      requestResource: { group: resource.group, version: resource.version, resource: resource.plural },
      operation,
      ...(route.name === undefined ? {} : { name: route.name }),
      ...(route.namespace === undefined ? {} : { namespace: route.namespace }),
      ...(route.subresource === undefined ? {} : { subResource: route.subresource, requestSubResource: route.subresource }),
      userInfo: {
        username: user.username,
        ...(user.uid === undefined ? {} : { uid: user.uid }),
        groups: user.groups,
        extra: user.extra ?? {},
      },
      dryRun,
      ...(options === undefined ? {} : { options }),
    };
    let namespaceObject: KubernetesObject | undefined;
    if (resource.namespaced && route.namespace !== undefined) {
      const namespaceResource = this.registry.getByPlural("namespaces");
      namespaceObject = namespaceResource === undefined
        ? undefined
        : await this.store.get(namespaceResource, undefined, route.namespace);
    }
    const context: Record<string, unknown> = {
      object: operation === "CONNECT" && requestObject !== undefined ? connectWireObject(requestObject) : requestObject ?? null,
      oldObject: requestOldObject ?? null,
      request,
      authorizer: new AdmissionPolicyAuthorizer(this.authorizer, user, {
        group: resource.group, resource: resource.plural,
        ...(route.subresource === undefined ? {} : { subresource: route.subresource }),
        ...(route.namespace === undefined ? {} : { namespace: route.namespace }),
        ...(route.name === undefined ? {} : { name: route.name }),
      }),
      namespaceObject: namespaceObject ?? null,
    };
    shareCelBudget(context, new CelCostBudget(celMatchConditionCostBudget));
    const failures: string[] = [];
    for (const rawCondition of conditions) {
      if (!isRecord(rawCondition) || typeof rawCondition.expression !== "string") {
        failures.push("condition is missing an expression");
        continue;
      }
      const name = typeof rawCondition.name === "string" ? rawCondition.name : "unnamed condition";
      try {
        const result: unknown = await evaluatePolicyExpression(rawCondition.expression, context);
        if (typeof result !== "boolean") throw new Error("CEL match condition must evaluate to a boolean");
        if (!result) return false;
      } catch (error) {
        const detail = error instanceof Error ? error.message : String(error);
        failures.push(name + ": " + detail);
      }
    }
    if (failures.length > 0) throw new Error("CEL match condition evaluation failed: " + failures.join("; "));
    return true;
  }

  private async admissionNamespaceSelectorMatches(
    selector: unknown,
    resource: ResourceDefinition,
    route: ParsedRoute,
    object: KubernetesObject | undefined,
    oldObject: KubernetesObject | undefined,
  ): Promise<boolean> {
    if (selector === undefined || selector === null) return true;
    if (resource.kind === "Namespace") {
      const namespaceObject = object ?? oldObject;
      return namespaceObject !== undefined && labelSelectorMatches(selector, stringLabels(namespaceObject.metadata.labels));
    }
    if (!resource.namespaced) return true;
    if (route.namespace === undefined) return false;
    const namespaceResource = this.registry.getByPlural("namespaces");
    if (namespaceResource === undefined) return false;
    const namespace = await this.store.get(namespaceResource, undefined, route.namespace);
    return namespace !== undefined && labelSelectorMatches(selector, stringLabels(namespace.metadata.labels));
  }

  private async runAdmissionWebhooks(
    configurationPlural: "mutatingwebhookconfigurations" | "validatingwebhookconfigurations",
    resource: ResourceDefinition,
    route: ParsedRoute,
    operation: "CREATE" | "UPDATE" | "DELETE" | "CONNECT",
    object: KubernetesObject | undefined,
    oldObject: KubernetesObject | undefined,
    user: UserInfo,
    dryRun: boolean,
    options: unknown,
    admissionWarnings: string[],
  ): Promise<KubernetesObject | undefined> {
    if (
      resource.group === "admissionregistration.k8s.io" &&
      (resource.plural === "mutatingwebhookconfigurations" || resource.plural === "validatingwebhookconfigurations")
    ) return object;
    const configResource = this.registry.getByPlural(configurationPlural, "admissionregistration.k8s.io", "v1");
    if (configResource === undefined) return object;
    const configurations = (await this.store.list(configResource)).items;
    const mutating = configurationPlural === "mutatingwebhookconfigurations";
    let current = object;
    const reinvocation: Array<{ webhook: Record<string, unknown>; matchedResource: ResourceDefinition; after: KubernetesObject }> = [];

    const invoke = async (
      webhook: Record<string, unknown>,
      matchedResource: ResourceDefinition,
    ): Promise<boolean> => {
      const requestUid = randomUUID();
      let conditionsMatch: boolean;
      try {
        conditionsMatch = await this.admissionConditionsMatch(
          webhook,
          resource,
          matchedResource,
          route,
          operation,
          current,
          oldObject,
          user,
          dryRun,
          options,
          requestUid,
        );
      } catch (error) {
        if (webhook.failurePolicy === "Ignore") return false;
        const name = typeof webhook.name === "string" ? webhook.name : "unnamed admission webhook";
        const detail = error instanceof Error ? error.message : String(error);
        throw new ApiError("InternalError", name + " failed: " + detail);
      }
      if (!conditionsMatch) return false;
      if (
        dryRun &&
        webhook.sideEffects !== "None" &&
        webhook.sideEffects !== "NoneOnDryRun"
      ) {
        const name = typeof webhook.name === "string" ? webhook.name : "unnamed admission webhook";
        throw new ApiError("BadRequest", "dry-run request is incompatible with " + name + " sideEffects");
      }
      try {
        current = await this.callAdmissionWebhook(
          webhook,
          resource,
          matchedResource,
          route,
          operation,
          current,
          oldObject,
          user,
          dryRun,
          options,
          requestUid,
          mutating,
          admissionWarnings,
        );
        return true;
      } catch (error) {
        if (error instanceof AdmissionRejection) throw error.response;
        if (webhook.failurePolicy === "Ignore") return false;
        const name = typeof webhook.name === "string" ? webhook.name : "unnamed admission webhook";
        const detail = error instanceof Error ? error.message : String(error);
        throw new ApiError("InternalError", name + " failed: " + detail);
      }
    };

    for (const configuration of configurations) {
      const webhooks = Array.isArray(configuration.webhooks) ? configuration.webhooks.filter(isRecord) : [];
      for (const webhook of webhooks) {
        const rules = Array.isArray(webhook.rules) ? webhook.rules : [];
        let matchedResource: ResourceDefinition | undefined;
        for (const rule of rules) {
          matchedResource = admissionRuleMatches(rule, resource, route.subresource, operation, webhook.matchPolicy, this.registry);
          if (matchedResource !== undefined) break;
        }
        if (matchedResource === undefined) continue;
        if (!(await this.admissionNamespaceSelectorMatches(webhook.namespaceSelector, resource, route, current, oldObject))) continue;
        if (webhook.objectSelector !== undefined && webhook.objectSelector !== null) {
          if (operation === "CONNECT") {
            if (!connectObjectSelectorMatches(webhook.objectSelector)) continue;
          } else {
            const objectMatches = current !== undefined && labelSelectorMatches(webhook.objectSelector, stringLabels(current.metadata.labels));
            const oldObjectMatches = oldObject !== undefined && labelSelectorMatches(webhook.objectSelector, stringLabels(oldObject.metadata.labels));
            if (!objectMatches && !oldObjectMatches) continue;
          }
        }
        const invoked = await invoke(webhook, matchedResource);
        if (invoked && mutating && current !== undefined && webhook.reinvocationPolicy === "IfNeeded") {
          reinvocation.push({ webhook, matchedResource, after: structuredClone(current) });
        }
      }
    }

    if (mutating) {
      for (const entry of reinvocation) {
        if (current !== undefined && !isDeepStrictEqual(entry.after, current)) {
          await invoke(entry.webhook, entry.matchedResource);
        }
      }
    }
    return current;
  }

  private async runMutatingAdmissionPolicies(
    request: IncomingMessage | undefined, resource: ResourceDefinition, route: ParsedRoute, operation: "CREATE" | "UPDATE" | "CONNECT",
    object: KubernetesObject, oldObject: KubernetesObject | undefined, user: UserInfo, dryRun: boolean,
    admissionWarnings: string[], reinvocable: Set<string>, reinvocation = false,
  ): Promise<KubernetesObject> {
    const result = await this.mutatingAdmissionPolicies.mutate({
      uid: randomUUID(), resource, route, operation, object, oldObject, user, dryRun, admissionWarnings,
      convertParameter: (parameter, parameterResource, namespace) => this.objectForRequest(parameter, parameterResource, namespace),
      evaluateExpression: evaluatePolicyExpression,
      addAuditAnnotation: (key, value) => { if (request !== undefined) captureAuditAnnotation(request, key, value); },
    }, reinvocable, reinvocation);
    if (result === undefined) throw new ApiError("InternalError", "admission removed the object");
    return result;
  }

  private async runValidatingAdmissionPolicies(
    request: IncomingMessage | undefined,
    resource: ResourceDefinition,
    route: ParsedRoute,
    operation: "CREATE" | "UPDATE" | "DELETE" | "CONNECT",
    object: KubernetesObject | undefined,
    oldObject: KubernetesObject | undefined,
    user: UserInfo,
    dryRun: boolean,
    options: unknown,
    admissionWarnings: string[],
  ): Promise<void> {
    await this.validatingAdmissionPolicies.admit({
      uid: randomUUID(),
      resource,
      route,
      operation,
      object,
      oldObject,
      user,
      dryRun,
      options,
      admissionWarnings,
      convertParameter: (object, parameterResource, namespace) => this.objectForRequest(object, parameterResource, namespace),
      evaluateExpression: evaluatePolicyExpression,
      addAuditAnnotation: (key, value) => { if (request !== undefined) captureAuditAnnotation(request, key, value); },
    });
  }

  /** Runs mutating policies, then mutating webhooks, then the policies that ask to see the changes of the webhooks. */
  private async runMutatingAdmission(
    request: IncomingMessage | undefined, resource: ResourceDefinition, route: ParsedRoute, operation: "CREATE" | "UPDATE",
    object: KubernetesObject, oldObject: KubernetesObject | undefined, user: UserInfo, dryRun: boolean, admissionWarnings: string[],
    applyDefaults?: (object: KubernetesObject) => Promise<void>,
  ): Promise<KubernetesObject> {
    const reinvocable = new Set<string>();
    const policyMutated = await this.runMutatingAdmissionPolicies(request, resource, route, operation, object, oldObject,
      user, dryRun, admissionWarnings, reinvocable);
    let mutated = await this.runAdmissionWebhooks("mutatingwebhookconfigurations", resource, route, operation, policyMutated, oldObject,
      user, dryRun, undefined, admissionWarnings);
    if (applyDefaults !== undefined && mutated !== undefined && !isDeepStrictEqual(object, mutated)) {
      // Policies and webhooks can add containers that need the built-in defaults too.
      mutated = structuredClone(mutated);
      await applyDefaults(mutated);
    }
    if (mutated !== undefined && reinvocable.size > 0 && !isDeepStrictEqual(policyMutated, mutated)) {
      mutated = await this.runMutatingAdmissionPolicies(request, resource, route, operation, mutated, oldObject,
        user, dryRun, admissionWarnings, reinvocable, true);
    }
    if (mutated === undefined) throw new ApiError("InternalError", "admission removed the object being written");
    return mutated;
  }

  private async runValidatingAdmission(
    request: IncomingMessage | undefined, resource: ResourceDefinition, route: ParsedRoute, operation: "CREATE" | "UPDATE" | "DELETE",
    object: KubernetesObject | undefined, oldObject: KubernetesObject | undefined, user: UserInfo, dryRun: boolean, options: unknown,
    admissionWarnings: string[],
  ): Promise<void> {
    await this.runValidatingAdmissionPolicies(request, resource, route, operation, object, oldObject, user, dryRun, options, admissionWarnings);
    await this.runAdmissionWebhooks("validatingwebhookconfigurations", resource, route, operation, object, oldObject, user, dryRun,
      options, admissionWarnings);
  }

  /** Policies and webhooks for a component that writes to the store directly, under the name it would use as a client. */
  private dynamicAdmissionFor(username: string): DynamicAdmission {
    const user: UserInfo = { username, groups: ["system:authenticated"] };
    const configurations = ["validatingadmissionpolicybindings", "mutatingadmissionpolicybindings",
      "validatingwebhookconfigurations", "mutatingwebhookconfigurations"];
    const routeOf = (resource: ResourceDefinition, object: KubernetesObject, subresource?: string): ParsedRoute => ({
      resource, group: resource.group, version: resource.version,
      ...(resource.namespaced && object.metadata.namespace !== undefined ? { namespace: object.metadata.namespace } : {}),
      ...(object.metadata.name === undefined ? {} : { name: object.metadata.name }),
      ...(subresource === undefined ? {} : { subresource }),
    });
    const admit = async (
      resource: ResourceDefinition, object: KubernetesObject, current: KubernetesObject | undefined, subresource: string | undefined,
      applyDefaults?: (object: KubernetesObject) => Promise<void>,
    ): Promise<KubernetesObject> => {
      const route = routeOf(resource, object, subresource), operation = current === undefined ? "CREATE" : "UPDATE";
      const mutated = await this.runMutatingAdmission(undefined, resource, route, operation, object, current, user, false, [], applyDefaults);
      const prepared = isDeepStrictEqual(object, mutated) ? object
        : this.finalizeAdmissionObject(mutated, resource, route, object, current, subresource === "status", operation, []);
      await this.runValidatingAdmission(undefined, resource, route, operation, prepared, current, user, false, undefined, []);
      return prepared;
    };
    return {
      enabled: async () => {
        for (const plural of configurations) {
          const resource = this.registry.getByPlural(plural, "admissionregistration.k8s.io", "v1");
          if (resource !== undefined && (await this.store.list(resource)).items.length > 0) return true;
        }
        return false;
      },
      admitCreate: (resource, object, applyDefaults) => admit(resource, object, undefined, undefined, applyDefaults),
      admitUpdate: (resource, object, current, subresource) => admit(resource, object, current, subresource),
      admitBinding: async (resource, pod) => {
        const { name, namespace, uid } = pod.metadata;
        await this.runValidatingAdmission(undefined, resource, routeOf(resource, pod, "binding"), "CREATE", {
          apiVersion: "v1", kind: "Binding",
          metadata: { ...(name === undefined ? {} : { name }), ...(namespace === undefined ? {} : { namespace }), ...(uid === undefined ? {} : { uid }) },
          target: { kind: "Node", name: pod.spec?.nodeName },
        }, undefined, user, false, undefined, []);
      },
      admitDelete: (resource, current) => this.runValidatingAdmission(undefined, resource, routeOf(resource, current), "DELETE",
        undefined, current, user, false, { apiVersion: "meta.k8s.io/v1", kind: "DeleteOptions" }, []),
    };
  }

  /** Asks policies and webhooks before a controller deletes an object that is not being deleted yet. */
  private async admitControllerDelete(resource: ResourceDefinition, current: KubernetesObject): Promise<void> {
    if (current.metadata.deletionTimestamp === undefined && await this.controllerAdmission.enabled()) {
      await this.controllerAdmission.admitDelete(resource, current);
    }
  }

  /** A Pod that names its Node gets the labels that others get when they are bound. */
  private async addNodeTopologyLabels(resource: ResourceDefinition, pod: KubernetesObject): Promise<void> {
    const nodes = this.registry.getByPlural("nodes"), nodeName = pod.spec?.nodeName;
    if (resource.group !== "" || resource.plural !== "pods" || nodes === undefined || typeof nodeName !== "string" || nodeName === "") return;
    const labels = nodeTopologyLabels(await this.store.get(nodes, undefined, nodeName));
    if (Object.keys(labels).length > 0) pod.metadata.labels = { ...pod.metadata.labels, ...labels };
  }

  private finalizeAdmissionObject(
    value: KubernetesObject,
    resource: ResourceDefinition,
    route: ParsedRoute,
    baseline: KubernetesObject,
    oldObject: KubernetesObject | undefined,
    statusOnly: boolean,
    operation: "CREATE" | "UPDATE",
    warnings: string[],
  ): KubernetesObject {
    if (!isRecord(value) || !isRecord(value.metadata)) {
      throw new ApiError("BadRequest", "admission webhook returned an invalid object");
    }
    if (
      value.apiVersion !== baseline.apiVersion ||
      value.kind !== baseline.kind ||
      value.metadata.name !== baseline.metadata.name ||
      value.metadata.namespace !== baseline.metadata.namespace
    ) {
      throw new ApiError("BadRequest", "admission webhook changed object identity");
    }
    let normalized: KubernetesObject;
    const oldStrategy = isRecord(oldObject?.spec?.updateStrategy) ? oldObject.spec.updateStrategy : undefined;
    const allowStatefulSetRecreateStrategy = oldStrategy?.type === "Recreate";
    const oldRolling = isRecord(oldStrategy?.rollingUpdate) ? oldStrategy.rollingUpdate : undefined;
    const preserveStatefulSetMaxUnavailable = oldRolling?.maxUnavailable != null;
    if (statusOnly && operation === "UPDATE" && resource.apiVersion === "v1" && resource.kind === "Pod" &&
        resource.customResourceDefinition === undefined && value === baseline && oldObject !== undefined) {
      // The prepared spec has already been normalized. Recheck the fields restored by status handling.
      const fields: KubernetesObject = {
        apiVersion: value.apiVersion, kind: value.kind,
        metadata: statusUpdateMetadata(resource, value.metadata, oldObject.metadata),
      };
      if (Object.hasOwn(value, "status")) fields.status = structuredClone(value.status);
      defaultPodStatus(fields, resource.schemaVersion ?? "1.37");
      const checked = validateResourceSchema(fields, resource, resource.kind, fields.metadata.name, {
        fieldValidation: "Ignore",
      }) as KubernetesObject;
      normalized = { ...value, metadata: checked.metadata };
      if (Object.hasOwn(checked, "status")) normalized.status = checked.status;
      else delete normalized.status;
      const causes = [...metadataCauses(normalized, resource.namespaced, oldObject), ...podNetworkStatusCauses(normalized, oldObject)];
      if (causes.length) throw invalid(resource.kind, normalized.metadata.name, causes);
      resource.validate?.(normalized);
    } else if (statusOnly) {
      if (oldObject === undefined) throw new ApiError("InternalError", "status update is missing the current object");
      // Normalization copies the object before modifying its fields.
      const statusObject = { ...oldObject };
      statusObject.metadata = statusUpdateMetadata(resource, value.metadata, oldObject.metadata);
      if (Object.hasOwn(value, "status")) statusObject.status = structuredClone(value.status) as Record<string, unknown>;
      else delete statusObject.status;
      normalized = normalizeObject(statusObject, resource, route.namespace, {
        fieldValidation: "Ignore", allowStatefulSetRecreateStrategy, preserveStatefulSetMaxUnavailable, previous: oldObject,
        statusOnly: true, warnings,
      });
    } else {
      normalized = normalizeObject(value, resource, route.namespace, {
        fieldValidation: "Ignore", allowStatefulSetRecreateStrategy, preserveStatefulSetMaxUnavailable, previous: oldObject, warnings,
      });
    }
    this.dropDisabledWorkloadFields(normalized, oldObject, statusOnly);
    validateAdmissionWebhookConfiguration(resource, normalized);
    validateAdmissionPolicyConfiguration(resource, normalized, checkAdmissionPolicyExpression);
    if (resource.group === "admissionregistration.k8s.io" && resource.plural === "mutatingadmissionpolicies") {
      normalized.spec ??= {};
      normalized.spec.failurePolicy ??= "Fail";
    }
    validateMutatingAdmissionPolicyConfiguration(resource, normalized);

    const protectedMetadata = [
      "uid",
      "resourceVersion",
      "creationTimestamp",
      "generation",
      "managedFields",
      "deletionTimestamp",
      "deletionGracePeriodSeconds",
    ] as const;
    for (const key of protectedMetadata) {
      if (Object.hasOwn(baseline.metadata, key)) {
        normalized.metadata[key] = copyPlainObject(baseline.metadata[key]) as never;
      } else {
        delete normalized.metadata[key];
      }
    }
    if (resource.subresources?.includes("status")) {
      if (operation === "CREATE") {
        if (baseline.status === undefined) delete normalized.status;
        else normalized.status = structuredClone(baseline.status);
      } else if (!statusOnly) {
        if (baseline.status === undefined) delete normalized.status;
        else normalized.status = structuredClone(baseline.status);
      }
    }
    if (operation === "UPDATE" && oldObject !== undefined) {
      updateResourceGeneration(resource, normalized, oldObject, statusOnly);
    } else initializeResourceGeneration(resource, normalized);
    return normalized;
  }

  private async convertCustomResourceObjects(
    objects: KubernetesObject[],
    source: ResourceDefinition,
    target: ResourceDefinition,
  ): Promise<KubernetesObject[]> {
    if (objects.length === 0 || objects.every((object) => object.apiVersion === target.apiVersion)) return objects;
    const alreadyConverted = objects.map((object) => object.apiVersion === target.apiVersion);
    if (alreadyConverted.some(Boolean)) {
      const converted = await this.convertCustomResourceObjects(objects.filter((_object, index) => !alreadyConverted[index]), source, target);
      let index = 0;
      return objects.map((object, position) => alreadyConverted[position] ? object : converted[index++]!);
    }
    if (source.conversion?.strategy !== "Webhook") {
      return objects.map((object) => ({ ...structuredClone(object), apiVersion: target.apiVersion, kind: target.kind }));
    }
    const requestUid = randomUUID();
    const conversionReviewVersion = source.conversion?.webhook?.conversionReviewVersions.find(
      (version) => version === "v1" || version === "v1beta1",
    );
    if (conversionReviewVersion === undefined) {
      throw new ApiError("ServiceUnavailable", "custom resource conversion webhook has no supported ConversionReview version");
    }
    let rawReview: unknown;
    try {
      const clientConfig = source.conversion?.webhook?.clientConfig;
      if (clientConfig === undefined) throw new Error("conversion webhook client configuration is missing");
      const targetInfo = await this.webhookClient.target(clientConfig);
      rawReview = await this.webhookClient.postReview(targetInfo, {
        apiVersion: "apiextensions.k8s.io/" + conversionReviewVersion,
        kind: "ConversionReview",
        request: {
          uid: requestUid,
          desiredAPIVersion: target.apiVersion,
          objects: structuredClone(objects),
        },
      });
    } catch (error) {
      const detail = error instanceof Error ? error.message : String(error);
      throw new ApiError("ServiceUnavailable", "custom resource conversion webhook failed: " + detail);
    }
    if (!isRecord(rawReview) || rawReview.apiVersion !== "apiextensions.k8s.io/" + conversionReviewVersion || rawReview.kind !== "ConversionReview" || !isRecord(rawReview.response)) {
      throw new ApiError("ServiceUnavailable", "custom resource conversion webhook returned an invalid ConversionReview");
    }
    const conversionResponse = rawReview.response;
    if (conversionResponse.uid !== requestUid) {
      throw new ApiError("ServiceUnavailable", "custom resource conversion webhook returned a mismatched request UID");
    }
    const result = isRecord(conversionResponse.result) ? conversionResponse.result : undefined;
    if (result?.status !== "Success") {
      const message = typeof result?.message === "string" ? ": " + result.message : "";
      throw new ApiError("ServiceUnavailable", "custom resource conversion webhook reported failure" + message);
    }
    const convertedObjects = conversionResponse.convertedObjects;
    if (!Array.isArray(convertedObjects) || convertedObjects.length !== objects.length) {
      throw new ApiError("ServiceUnavailable", "custom resource conversion webhook returned the wrong number of objects");
    }
    return convertedObjects.map((converted, index) => {
      const original = objects[index];
      if (original === undefined || !isRecord(converted) || !isRecord(converted.metadata)) {
        throw new ApiError("ServiceUnavailable", "custom resource conversion webhook returned an invalid object");
      }
      if (
        converted.apiVersion !== target.apiVersion || converted.kind !== original.kind ||
        converted.metadata.name !== original.metadata.name ||
        converted.metadata.namespace !== original.metadata.namespace ||
        converted.metadata.uid !== original.metadata.uid
      ) {
        throw new ApiError("ServiceUnavailable", "custom resource conversion webhook changed object identity or returned the wrong API version");
      }
      const metadata = structuredClone(original.metadata);
      for (const key of ["labels", "annotations"] as const) {
        if (Object.hasOwn(converted.metadata, key)) {
          const values = converted.metadata[key];
          if (isRecord(values)) metadata[key] = structuredClone(values) as Record<string, string>;
          else delete metadata[key];
        }
      }
      return {
        ...structuredClone(converted),
        apiVersion: target.apiVersion,
        kind: target.kind,
        metadata,
      } as KubernetesObject;
    });
  }

  private async objectForRequest(
    value: KubernetesObject,
    resource: ResourceDefinition,
    namespace: string | undefined,
  ): Promise<KubernetesObject> {
    return (await this.objectsForRequest([value], resource, namespace))[0] ?? value;
  }

  private async objectsForRequest(
    values: KubernetesObject[],
    resource: ResourceDefinition,
    namespace: string | undefined,
  ): Promise<KubernetesObject[]> {
    if (builtinStorageVersion(resource) !== undefined) return values.map((object) => convertBuiltinVersion(object, resource, resource.version));
    if (isCoreEvent(resource)) return values.map(coreEventForResponse);
    if (resource.storageVersion === undefined) return values;
    const storageResource = this.registry.customStorageResource(resource);
    if (storageResource === undefined) throw new Error("custom resource storage version is not registered");
    const versions = new Map(this.registry.customResourceDefinitionResources(resource.customResourceDefinition ?? "")
      .map((version) => [version.apiVersion, version]));
    const batches = new Map<ResourceDefinition, { index: number; object: KubernetesObject }[]>();
    for (const [index, object] of values.entries()) {
      const source = versions.get(object.apiVersion);
      if (source === undefined) {
        throw new ApiError("ServiceUnavailable", "stored custom resource has an unregistered API version: " + object.apiVersion);
      }
      const batch = batches.get(source) ?? [];
      batch.push({ index, object: source.openApiSchema === undefined ? object :
        defaultCustomResource(pruneCustomResource(object, source.openApiSchema), source.openApiSchema) as KubernetesObject });
      batches.set(source, batch);
    }
    const converted = new Array<KubernetesObject>(values.length);
    for (const [source, batch] of batches) {
      const objects = await this.convertCustomResourceObjects(batch.map((entry) => entry.object), source, resource);
      for (const [position, entry] of batch.entries()) converted[entry.index] = objects[position]!;
    }
    return converted.map((object) => normalizeObject(
      resource.openApiSchema === undefined ? object : pruneCustomResource(object, resource.openApiSchema), resource, namespace, {
      fieldValidation: "Ignore",
      validateSchema: false,
    }));
  }

  private async objectForStorage(
    value: KubernetesObject,
    resource: ResourceDefinition,
    namespace: string | undefined,
  ): Promise<KubernetesObject> {
    const builtinVersion = builtinStorageVersion(resource);
    if (builtinVersion !== undefined) {
      const converted = convertBuiltinToStorage(value, resource, builtinVersion);
      if (resource.group === "resource.k8s.io" && resource.version !== builtinVersion) {
        this.registry.getByPlural(resource.plural, resource.group, builtinVersion)?.validate?.(converted);
      }
      return converted;
    }
    if (resource.storageVersion === undefined) return value;
    const storageResource = this.registry.customStorageResource(resource);
    if (storageResource === undefined) throw new Error("custom resource storage version is not registered");
    const converted = await this.convertCustomResourceObjects([value], resource, storageResource);
    return normalizeObject(converted[0], storageResource, namespace, { fieldValidation: "Ignore" });
  }

  private apiServiceFor(group: string, version: string): Promise<KubernetesObject | undefined> {
    return this.apiServiceProxy.forGroupVersion(group, version);
  }

  async fetchAutoscalingMetric(group: string, pathSuffix: string): Promise<unknown> {
    return this.apiServiceProxy.fetchAutoscalingMetric(group, pathSuffix);
  }

  async checkApiService(apiService: KubernetesObject): Promise<ApiServiceProbeResult> {
    return this.apiServiceProxy.checkApiService(apiService);
  }

  get namespaceResourceClient(): NamespaceResourceClient {
    return this.apiServiceProxy;
  }

  get scaleResourceClient(): ScaleResourceClient {
    return this.apiServiceProxy;
  }

  private async proxyApiServiceRequest(
    request: IncomingMessage,
    response: ServerResponse,
    url: URL,
    user: UserInfo,
    apiService: KubernetesObject,
    onResponseStart?: () => void,
  ): Promise<void> {
    await this.apiServiceProxy.proxyRequest(request, response, url.pathname, user, apiService, (target, message) => {
      const failure = new ApiError("ServiceUnavailable", message);
      sendJson(target, failure.code, failure.toStatus());
    }, onResponseStart);
  }

  private async handleAggregatedApiRequest(
    request: IncomingMessage,
    response: ServerResponse,
    url: URL,
    segments: string[],
    user: UserInfo,
    attributes: AuthorizationAttributes,
    releaseRequestSeat: () => void,
  ): Promise<boolean> {
    if (segments[0] !== "apis" || segments.length < 4 || segments[1] === undefined || segments[2] === undefined) {
      return false;
    }
    const apiService = await this.apiServiceFor(segments[1], segments[2]);
    if (apiService === undefined) return false;
    let unregisterWatch: (() => void) | undefined;
    if (attributes.verb === "watch" && attributes.group !== undefined && attributes.resource !== undefined) {
      const tail = segments.slice(3);
      const namespaced = tail[0] === "namespaces" && tail.length >= 3;
      const namespace = namespaced ? tail[1] : undefined;
      const name = namespaced ? tail[3] : tail[1];
      const exactPodNodeName = attributes.resource === "pods"
        ? exactFieldSelectorValue(url.searchParams.get("fieldSelector"), "spec.nodeName")
        : undefined;
      unregisterWatch = this.apiPriorityAndFairness.registerWatch(
        attributes.group,
        attributes.resource,
        namespace,
        name,
        exactPodNodeName,
      );
    }
    try {
      await this.proxyApiServiceRequest(
        request,
        response,
        url,
        user,
        apiService,
        attributes.verb === "watch" ? releaseRequestSeat : undefined,
      );
    } finally {
      unregisterWatch?.();
    }
    return true;
  }

  private async handleResource(
    request: IncomingMessage,
    response: ServerResponse,
    url: URL,
    route: ParsedRoute,
    user: UserInfo,
    releaseRequestSeat: () => void,
  ): Promise<void> {
    const resource = route.resource;
    if (resource === undefined) throw new ApiError("NotFound", "resource not found");
    const method = request.method ?? "GET";
    if (route.legacyWatch === true && method !== "GET" && method !== "HEAD") {
      throw new ApiError("MethodNotAllowed", "legacy watch accepts GET requests");
    }
    const connects = ["proxy", "exec", "attach", "portforward"].includes(route.subresource ?? "");
    const writes = !connects && ["POST", "PUT", "PATCH"].includes(method);
    if (writes) validateInputMediaType(request, resource);
    const { dryRun, fieldValidation } = writes ? writeRequestOptions(request, url) : { dryRun: false, fieldValidation: "Warn" as const };
    if (!connects && route.subresource !== "log" && ["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE"].includes(method)) {
      const watch = (method === "GET" || method === "HEAD") && (route.legacyWatch === true ||
        (route.name === undefined && isTruthy(url.searchParams.get("watch"))));
      const list = (method === "GET" || method === "HEAD") && route.name === undefined && !watch;
      const kind = list ? resource.listKind ?? resource.kind + "List" : resource.kind;
      const representation = negotiateResponseRepresentation(request.headers.accept, list, watch,
        resource.customResourceDefinition === undefined && supportsKubernetesProtobuf(resource.apiVersion, kind),
        route.subresource === undefined && supportsTableResponse(resource));
      if (representation !== undefined) {
        responseRepresentations.set(response, representation);
        if (representation.kind === "Table") tableRepresentations.set(response, { resource, includeObject: tableIncludeObject(url) });
      }
    }

    if (resource.group === "metrics.k8s.io") {
      await this.resourceMetrics.handleMetricsResource(response, url, route, resource, method);
      return;
    }
    if (await this.handleResourceReview(request, response, route, resource, user, method, fieldValidation)) return;
    if (await this.handleResourceSubresource(request, response, url, route, resource, user, method, dryRun, fieldValidation, releaseRequestSeat)) return;

    switch (method) {
      case "GET":
      case "HEAD":
        await this.handleResourceGet(request, response, url, route, resource, releaseRequestSeat);
        return;
      case "POST":
        await this.handleResourcePost(request, response, url, route, resource, user, dryRun, fieldValidation);
        return;
      case "PUT":
        await this.handleResourcePut(request, response, route, resource, user, dryRun, fieldValidation);
        return;
      case "PATCH":
        await this.handleResourcePatch(request, response, url, route, resource, user, dryRun, fieldValidation);
        return;
      case "DELETE":
        await this.handleResourceDelete(request, response, url, route, resource, user);
        return;
      default:
        throw new ApiError("MethodNotAllowed", "method " + method + " is not allowed");
    }
  }

  private async handleResourceReview(
    request: IncomingMessage,
    response: ServerResponse,
    route: ParsedRoute,
    resource: ResourceDefinition,
    user: UserInfo,
    method: string,
    fieldValidation: FieldValidationMode,
  ): Promise<boolean> {
    if (resource.group === "authentication.k8s.io" && ["tokenreviews", "selfsubjectreviews"].includes(resource.plural)) {
      const kind = resource.plural === "tokenreviews" ? "TokenReview" : "SelfSubjectReview";
      if (method !== "POST") throw new ApiError("MethodNotAllowed", "method " + method + " is not allowed for " + kind);
      if (route.name !== undefined || route.namespace !== undefined) {
        throw new ApiError("BadRequest", kind + " requests use a cluster-scoped collection path");
      }
      const warnings: string[] = [];
      const normalized = normalizeObject(await parseBody(request), resource, undefined, { fieldValidation, warnings });
      const review = resource.plural === "tokenreviews"
        ? await this.createTokenReview(normalized)
        : this.createSelfSubjectReview(normalized, user);
      sendJson(response, 201, review, warningHeaders(warnings));
      return true;
    }
    if (resource.group !== "authorization.k8s.io" || ![
      "localsubjectaccessreviews", "selfsubjectaccessreviews", "selfsubjectrulesreviews", "subjectaccessreviews",
    ].includes(resource.plural)) return false;
    if (method !== "POST") throw new ApiError("MethodNotAllowed", "method " + method + " is not allowed for authorization reviews");
    if (route.name !== undefined || route.subresource !== undefined) {
      throw new ApiError("BadRequest", "authorization reviews use a collection path");
    }
    const localReview = resource.plural === "localsubjectaccessreviews";
    if (localReview !== (route.namespace !== undefined)) {
      throw new ApiError("BadRequest", localReview
        ? "LocalSubjectAccessReview requires a namespace path"
        : resource.kind + " is cluster-scoped");
    }
    const warnings: string[] = [];
    const normalized = normalizeObject(await parseBody(request), resource, route.namespace, { fieldValidation, warnings });
    const review = resource.plural === "selfsubjectrulesreviews"
      ? await this.createSelfSubjectRulesReview(normalized, user)
      : resource.plural === "selfsubjectaccessreviews"
        ? await this.createSelfSubjectAccessReview(normalized, user)
        : await this.createSubjectAccessReview(normalized, route.namespace);
    sendJson(response, 201, review, warningHeaders(warnings));
    return true;
  }

  private async handleResourceSubresource(
    request: IncomingMessage,
    response: ServerResponse,
    url: URL,
    route: ParsedRoute,
    resource: ResourceDefinition,
    user: UserInfo,
    method: string,
    dryRun: boolean,
    fieldValidation: FieldValidationMode,
    releaseRequestSeat: () => void,
  ): Promise<boolean> {
    const subresource = route.subresource;
    if (subresource === undefined) return false;
    if (!resource.subresources?.includes(subresource)) {
      throw new ApiError("NotFound", resource.kind + " subresource " + subresource + " not found");
    }
    if (subresource === "proxy") {
      if (!["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"].includes(method)) {
        throw new ApiError("MethodNotAllowed", "method " + method + " is not allowed for proxy");
      }
      const admittedRoute = await this.admitProxyConnect(request, route, user);
      const target = await this.coreProxyTarget(admittedRoute, url);
      if ((method === "GET" || method === "HEAD") && (admittedRoute.proxyPath?.length ?? 0) === 0 && !url.pathname.endsWith("/")) {
        response.writeHead(301, { location: url.pathname + "/" + url.search });
        response.end();
        return true;
      }
      await forwardCoreProxy(request, response, target, releaseRequestSeat);
      return true;
    }
    if (subresource === "log" && resource.group === "" && resource.kind === "Pod") {
      await this.handlePodLogs(response, url, route, method, releaseRequestSeat);
      return true;
    }
    if (subresource === "scale") {
      await this.handleScaleSubresource(request, response, url, route, resource, user, dryRun, fieldValidation);
      return true;
    }
    if (["exec", "attach", "portforward"].includes(subresource)) {
      if (resource.plural !== "pods") throw new ApiError("NotFound", resource.kind + " streaming subresource not found");
      if (method !== "GET" && method !== "POST") throw new ApiError("MethodNotAllowed", "Pod streaming accepts GET and POST requests");
      throw new ApiError("BadRequest", "Pod streaming requires an HTTP connection upgrade");
    }
    this.validateResourceSubresourceMethod(route, resource, method);
    if (subresource !== "token") return false;
    if (resource.plural !== "serviceaccounts") throw new ApiError("NotFound", resource.kind + " token subresource not found");
    if (this.serviceAccountTokens === undefined) throw new ApiError("NotFound", "ServiceAccount token issuance is not configured");
    if (method !== "POST") throw new ApiError("MethodNotAllowed", "method " + method + " is not allowed for token");
    if (route.namespace === undefined || route.name === undefined) {
      throw new ApiError("BadRequest", "ServiceAccount token requests require a namespaced object path");
    }
    const warnings: string[] = [];
    const normalized = validateOpenApiObject(
      await parseBody(request), "io.k8s.api.authentication.v1.TokenRequest", "TokenRequest", route.name,
      { fieldValidation, warnings },
    );
    await this.authorizer.nodeRestriction.token(user, route.namespace, route.name, normalized,
      (attributes) => this.authorizer.isAllowed(user, attributes));
    const tokenRequest = await this.serviceAccountTokens.createTokenRequest(route.namespace, route.name, normalized);
    sendJson(response, 201, tokenRequest, warningHeaders(warnings));
    return true;
  }

  private validateResourceSubresourceMethod(route: ParsedRoute, resource: ResourceDefinition, method: string): void {
    const subresource = route.subresource;
    if (subresource === "status" && !["GET", "PUT", "PATCH"].includes(method)) {
      throw new ApiError("MethodNotAllowed", "method " + method + " is not allowed for status");
    }
    if (subresource === "approval") {
      if (resource.group !== "certificates.k8s.io" || resource.kind !== "CertificateSigningRequest") {
        throw new ApiError("NotFound", resource.kind + " approval subresource not found");
      }
      if (!["GET", "PUT", "PATCH"].includes(method)) {
        throw new ApiError("MethodNotAllowed", "method " + method + " is not allowed for approval");
      }
    }
    if (subresource === "ephemeralcontainers") {
      if (resource.kind !== "Pod") throw new ApiError("NotFound", resource.kind + " ephemeralcontainers subresource not found");
      if (!["GET", "PUT", "PATCH"].includes(method)) {
        throw new ApiError("MethodNotAllowed", "ephemeral container updates accept GET, PUT, and PATCH requests");
      }
      if (route.namespace === undefined || route.name === undefined) {
        throw new ApiError("BadRequest", "ephemeral container updates require a namespaced Pod path");
      }
    }
    if (subresource === "resize") {
      if (resource.kind !== "Pod") throw new ApiError("NotFound", resource.kind + " resize subresource not found");
      if (!["GET", "PUT", "PATCH"].includes(method)) {
        throw new ApiError("MethodNotAllowed", "Pod resize accepts GET, PUT, and PATCH requests");
      }
      if (route.namespace === undefined || route.name === undefined) {
        throw new ApiError("BadRequest", "Pod resize requires a namespaced Pod path");
      }
    }
    if (subresource === "finalize" && (resource.kind !== "Namespace" || method !== "PUT")) {
      throw new ApiError("MethodNotAllowed", "namespace finalization accepts PUT requests");
    }
    if (subresource === "binding" && method !== "POST") {
      throw new ApiError("MethodNotAllowed", "method " + method + " is not allowed for binding");
    }
    if (subresource === "eviction" && (resource.kind !== "Pod" || method !== "POST")) {
      throw new ApiError("MethodNotAllowed", "Pod eviction accepts POST requests");
    }
  }

  private async handleResourceGet(
    request: IncomingMessage,
    response: ServerResponse,
    url: URL,
    route: ParsedRoute,
    resource: ResourceDefinition,
    releaseRequestSeat: () => void,
  ): Promise<void> {
    // Kubernetes ignores the watch parameter when the path names an object.
    if (route.legacyWatch === true || (route.name === undefined && isTruthy(url.searchParams.get("watch")))) {
      if (!resource.verbs.includes("watch")) throw new ApiError("MethodNotAllowed", "watch is not supported for " + resource.plural);
      await this.streamWatch(request, response, url, route, resource, releaseRequestSeat);
    } else if (route.name !== undefined) {
      const object = await this.getResourceForRead(request, response, url, resource, route.namespace, route.name);
      if (object === undefined) throw notFound(resource.kind, route.name, route.namespace);
      sendJson(response, 200, await this.objectForRequest(object, resource, route.namespace));
    } else {
      const controller = new AbortController();
      const abort = (): void => controller.abort();
      request.once("aborted", abort);
      response.once("close", abort);
      if (request.aborted || response.destroyed) abort();
      try { await this.listResources(response, url, route, resource, controller.signal); }
      finally {
        request.removeListener("aborted", abort);
        response.removeListener("close", abort);
      }
    }
  }

  private async getResourceForRead(
    request: IncomingMessage, response: ServerResponse, url: URL, resource: ResourceDefinition,
    namespace: string | undefined, name: string,
  ): Promise<KubernetesObject | undefined> {
    const value = url.searchParams.get("resourceVersion");
    if (value === null || value === "") return this.store.get(resource, namespace, name);
    const minimum = parseStorageRevision(value);
    if (minimum === 0n) return this.store.get(resource, namespace, name);
    const controller = new AbortController();
    const abort = (): void => controller.abort();
    request.once("aborted", abort);
    response.once("close", abort);
    if (request.aborted || response.destroyed) abort();
    const deadline = new AbortController();
    const signal = AbortSignal.any([controller.signal, deadline.signal]);
    let timer: ReturnType<typeof setTimeout> | undefined;
    let lastTooLarge: ApiError | undefined;
    let retryMs = 100;
    try {
      while (true) {
        try {
          return await this.store.get(resource, namespace, name, { minimumRevision: minimum.toString(), signal });
        } catch (error) {
          if (!(error instanceof ApiError) || !error.details.causes?.some((cause) => cause.reason === "ResourceVersionTooLarge")) throw error;
          lastTooLarge = error;
          timer ??= setTimeout(() => deadline.abort(), 3_000);
          await delay(retryMs, undefined, { signal });
          retryMs = Math.min(retryMs * 2, 1_000);
        }
      }
    } catch (error) {
      if (deadline.signal.aborted && !controller.signal.aborted && lastTooLarge !== undefined) throw lastTooLarge;
      throw error;
    } finally {
      if (timer !== undefined) clearTimeout(timer);
      request.removeListener("aborted", abort);
      response.removeListener("close", abort);
    }
  }

  private async handleResourcePost(
    request: IncomingMessage,
    response: ServerResponse,
    url: URL,
    route: ParsedRoute,
    resource: ResourceDefinition,
    user: UserInfo,
    dryRun: boolean,
    fieldValidation: FieldValidationMode,
  ): Promise<void> {
    if (route.subresource === "eviction") {
      await this.handlePodEviction(request, response, url, route, user, dryRun, fieldValidation);
      return;
    }
    if (route.subresource === "binding" || resource.group === "" && resource.plural === "bindings") {
      await this.handlePodBinding(request, response, route, user, dryRun);
      return;
    }
    if (route.name !== undefined || route.subresource !== undefined) {
      throw new ApiError("MethodNotAllowed", "POST is supported on resource collections");
    }
    await this.createResource(request, response, route, resource, user, dryRun, fieldValidation, await parseBody(request));
  }

  private async handlePodEviction(
    request: IncomingMessage,
    response: ServerResponse,
    url: URL,
    route: ParsedRoute,
    user: UserInfo,
    dryRun: boolean,
    fieldValidation: FieldValidationMode,
  ): Promise<void> {
    const admissionWarnings: string[] = [];
    const pods = this.registry.getByPlural("pods");
    if (pods !== undefined && route.name !== undefined && route.namespace !== undefined) {
      await this.authorizer.nodeRestriction.write(user, pods, {
        apiVersion: "v1", kind: "Pod", metadata: { name: route.name, namespace: route.namespace },
      }, undefined, "eviction", "create");
    }
    await evictPodRequest({
      request, response, url, route, user, dryRun, fieldValidation, admissionWarnings,
      store: this.store, registry: this.registry, readBody: parseBody,
      runAdmissionWebhooks: (configuration, targetResource, targetRoute, operation, object, oldObject, requestUser, isDryRun, options, warnings) =>
        this.runAdmissionWebhooks(configuration, targetResource, targetRoute, operation, object, oldObject, requestUser, isDryRun, options, warnings),
      runValidatingAdmissionPolicies: (targetRequest, targetResource, targetRoute, operation, object, oldObject, requestUser, isDryRun, options, warnings) =>
        this.runValidatingAdmissionPolicies(targetRequest, targetResource, targetRoute, operation, object, oldObject, requestUser, isDryRun, options, warnings),
      consumeDisruptionBudget: (budgetResource, namespace, budgetName, podName, isDryRun) =>
        this.consumeDisruptionBudget(budgetResource, namespace, budgetName, podName, isDryRun),
      validateDeletePreconditions, deletionPropagationPolicy,
      requestStoredDeletion: (targetResource, namespace, name, object, options, policy, isDryRun) =>
        this.requestStoredDeletion(targetResource, namespace, name, object, options, policy, isDryRun),
      sendAccepted: (targetResponse, warnings, admissionWarnings) =>
        sendJson(targetResponse, 201, { kind: "Status", apiVersion: "v1", metadata: {}, status: "Success", code: 201 }, warningHeaders(warnings, admissionWarnings)),
    });
  }

  /** Handles pods/<name>/binding, and the older bindings collection that names the Pod in the body only. */
  private async handlePodBinding(
    request: IncomingMessage,
    response: ServerResponse,
    route: ParsedRoute,
    user: UserInfo,
    dryRun: boolean,
  ): Promise<void> {
    const { namespace } = route, pods = this.registry.getByPlural("pods");
    if (pods === undefined || namespace === undefined) throw new ApiError("BadRequest", "Pod binding requires a namespaced Pod path");
    const body = await parseBody(request);
    if (!isRecord(body) || !isRecord(body.target)) throw new ApiError("BadRequest", "Binding target is required");
    const metadata = isRecord(body.metadata) ? body.metadata : {}, { target } = body, name = route.name ?? metadata.name;
    if (body.apiVersion !== "v1" || body.kind !== "Binding") throw new ApiError("BadRequest", "binding apiVersion and kind must be v1 and Binding");
    if (typeof name !== "string" || name === "") throw new ApiError("BadRequest", "binding metadata.name is required");
    if (metadata.name !== name) throw new ApiError("BadRequest", "binding metadata.name must match the Pod name");
    if (metadata.namespace !== undefined && metadata.namespace !== namespace) {
      throw new ApiError("BadRequest", "binding metadata.namespace must match the request namespace");
    }
    // Schedulers leave out what is obvious. The one of Kubernetes sends no apiVersion.
    if (!["v1", "", undefined, null].includes(target.apiVersion as string) || !["Node", "", undefined, null].includes(target.kind as string) ||
        typeof target.name !== "string" || target.name.length === 0) {
      throw new ApiError("BadRequest", "binding target must identify a core v1 Node");
    }
    const nodeResource = this.registry.getByPlural("nodes");
    if (nodeResource === undefined) throw new Error("core Node API is not registered");
    const node = await this.store.get(nodeResource, undefined, target.name);
    if (node !== undefined && target.uid !== undefined && target.uid !== "" && target.uid !== node.metadata.uid) {
      throw new ApiError("Conflict", "binding target UID does not match the Node");
    }
    const admissionWarnings: string[] = [];
    await this.runValidatingAdmission(request, pods, { ...route, resource: pods, name, subresource: "binding" }, "CREATE", {
      ...body, apiVersion: "v1", kind: "Binding", metadata: { ...metadata, name, namespace },
    }, undefined, user, dryRun, undefined, admissionWarnings);
    const text = (value: unknown): string | undefined => typeof value === "string" ? value : undefined;
    const texts = (value: unknown): Record<string, string> => Object.fromEntries(Object.entries(isRecord(value) ? value : {})
      .filter((entry): entry is [string, string] => typeof entry[1] === "string"));
    await this.podBinder.bind(namespace, name, target.name, {
      dryRun, uid: text(metadata.uid), resourceVersion: text(metadata.resourceVersion),
      annotations: texts(metadata.annotations), labels: texts(metadata.labels),
    });
    sendJson(response, 201, { kind: "Status", apiVersion: "v1", metadata: {}, status: "Success", code: 201 },
      warningHeaders([], admissionWarnings));
  }

  private async handleResourcePut(
    request: IncomingMessage,
    response: ServerResponse,
    route: ParsedRoute,
    resource: ResourceDefinition,
    user: UserInfo,
    dryRun: boolean,
    fieldValidation: FieldValidationMode,
  ): Promise<void> {
    if (route.name === undefined) throw new ApiError("MethodNotAllowed", "PUT is not supported on resource collections");
    if (!resource.verbs.includes("update")) throw new ApiError("MethodNotAllowed", "update is not supported for " + resource.plural);
    const body = await parseBody(request);
    if (route.subresource === undefined && allowsCreateOnUpdate(resource) &&
      await this.createMissingObject(request, response, route, resource, user, dryRun, fieldValidation, body)) return;
    const warnings: string[] = [];
    const admissionWarnings: string[] = [];
    const result = await this.updateObject(
      request, body, resource, route, dryRun, route.subresource === "status" || route.subresource === "approval",
      !allowsUnconditionalUpdate(resource),
      user, fieldValidation, warnings, admissionWarnings, route.subresource === "finalize", route.subresource === "resize",
    );
    const updated = await this.refreshCustomResourceDefinition(result, dryRun, route.subresource === "status");
    sendJson(response, 200, await this.objectForRequest(updated, resource, route.namespace), warningHeaders(warnings, admissionWarnings));
  }

  /** Creates the object that a PUT describes when there is none yet. Returns false when the PUT is an ordinary update. */
  private async createMissingObject(
    request: IncomingMessage,
    response: ServerResponse,
    route: ParsedRoute,
    resource: ResourceDefinition,
    user: UserInfo,
    dryRun: boolean,
    fieldValidation: FieldValidationMode,
    body: unknown,
  ): Promise<boolean> {
    const name = route.name!;
    if (!isRecord(body) || !isRecord(body.metadata) || await this.store.get(resource, route.namespace, name) !== undefined) return false;
    const { uid, resourceVersion: _resourceVersion, ...metadata } = body.metadata;
    if (metadata.name !== name) throw new ApiError("BadRequest", "metadata.name must match the request path");
    if (typeof uid === "string" && uid !== "") {
      throw new ApiError("Conflict", `Precondition failed: UID in precondition: ${uid}, UID in object meta: `, { name, kind: resource.kind });
    }
    await this.authorizeCreateOnWrite(route, resource, user);
    try {
      await this.createResource(request, response, route, resource, user, dryRun, fieldValidation, { ...body, metadata });
      return true;
    } catch (error) {
      // Another request created the object first, so this one updates it.
      if (error instanceof ApiError && error.reason === "AlreadyExists") return false;
      throw error;
    }
  }

  private async authorizeCreateOnWrite(route: ParsedRoute, resource: ResourceDefinition, user: UserInfo): Promise<void> {
    if (!resource.verbs.includes("create")) throw new ApiError("MethodNotAllowed", "create is not supported for " + resource.plural);
    await this.authorizer.authorize(user, {
      verb: "create", group: resource.group, resource: resource.plural,
      ...(route.namespace === undefined ? {} : { namespace: route.namespace }),
    });
  }

  private async handleResourcePatch(
    request: IncomingMessage,
    response: ServerResponse,
    url: URL,
    route: ParsedRoute,
    resource: ResourceDefinition,
    user: UserInfo,
    dryRun: boolean,
    fieldValidation: FieldValidationMode,
  ): Promise<void> {
    if (route.name === undefined) throw new ApiError("MethodNotAllowed", "PATCH is not supported on resource collections");
    if (!resource.verbs.includes("patch")) throw new ApiError("MethodNotAllowed", "patch is not supported for " + resource.plural);
    const body = await parseBody(request);
    if (isApplyRequest(request)) {
      await this.handleServerSideApply(request, response, url, route, resource, user, dryRun, fieldValidation, body);
    } else {
      await this.handleOrdinaryPatch(request, response, route, resource, user, dryRun, fieldValidation, requestMediaType(request), body);
    }
  }

  private async handleServerSideApply(
    request: IncomingMessage,
    response: ServerResponse,
    url: URL,
    route: ParsedRoute,
    resource: ResourceDefinition,
    user: UserInfo,
    dryRun: boolean,
    fieldValidation: FieldValidationMode,
    body: unknown,
  ): Promise<void> {
    if (route.name === undefined) throw new ApiError("BadRequest", "object name is required for patch");
    const fieldManager = requestFieldManager(request);
    const forceText = url.searchParams.get("force");
    if (forceText !== null && forceText !== "true" && forceText !== "false") throw new ApiError("BadRequest", "force must be true or false");
    if (!isRecord(body) || !isRecord(body.metadata) || body.metadata.name !== route.name) {
      throw new ApiError("BadRequest", "server-side apply body metadata.name must match the request path");
    }
    if (body.metadata.namespace !== undefined && body.metadata.namespace !== route.namespace) {
      throw new ApiError("BadRequest", "server-side apply body metadata.namespace must match the request path");
    }
    if (resource.customResourceDefinition !== undefined && fieldValidation === "Strict") {
      const unknown = resourceUnknownFields(body as unknown as KubernetesObject, resource);
      if (unknown.length) throw new ApiError("BadRequest", "failed to create typed patch object: " +
        unknown.map((field) => "." + field + ": field not declared in schema").join("; "));
    }
    const force = forceText === "true";
    const refuseRepeatedFields = (): void => {
      const problems = duplicateFieldProblems(duplicateFields(body)).yaml;
      if (fieldValidation !== "Strict" || problems.length === 0) return;
      throw new ApiError("BadRequest", "error strict decoding patch: error converting YAML to JSON: " + problems.join(", "));
    };
    const current = await this.store.get(resource, route.namespace, route.name);
    if (current === undefined) {
      if (route.subresource !== undefined) throw notFound(resource.kind, route.name, route.namespace);
      if (typeof body.metadata.uid === "string" && body.metadata.uid !== "") {
        throw new ApiError("Conflict", `uid mismatch: the provided object specified uid ${body.metadata.uid}, and no existing object was found`,
          { name: route.name, kind: resource.kind });
      }
      await this.authorizeCreateOnWrite(route, resource, user);
      const created = copyDuplicateFields(body, applyServerSideApply(undefined, body, resource, fieldManager, force, route.subresource));
      refuseRepeatedFields();
      await this.createResource(request, response, route, resource, user, dryRun, fieldValidation, created, created.metadata.managedFields);
      return;
    }
    const requestCurrent = await this.objectForRequest(current, resource, route.namespace);
    const apply = (object: KubernetesObject) => applyServerSideApply(object, body, resource, fieldManager, force, route.subresource);
    const applied = apply(requestCurrent);
    refuseRepeatedFields();
    await this.finishPatch(request, response, route, resource, user, dryRun, fieldValidation,
      applied, duplicateFields(body), current, apply);
  }

  private async handleOrdinaryPatch(
    request: IncomingMessage,
    response: ServerResponse,
    route: ParsedRoute,
    resource: ResourceDefinition,
    user: UserInfo,
    dryRun: boolean,
    fieldValidation: FieldValidationMode,
    contentType: string,
    body: unknown,
  ): Promise<void> {
    if (route.name === undefined) throw new ApiError("BadRequest", "object name is required for patch");
    const current = await this.store.get(resource, route.namespace, route.name);
    if (current === undefined) throw notFound(resource.kind, route.name, route.namespace);
    const requestCurrent = await this.objectForRequest(current, resource, route.namespace);
    let apply: (object: KubernetesObject) => unknown;
    if (contentType === "application/merge-patch+json") {
      apply = route.subresource === "status" || route.subresource === "approval"
        ? (object) => mergeStatusPatch(object, body)
        : (object) => mergePatch(object, body);
    }
    else if (contentType === "application/strategic-merge-patch+json") apply = (object) => applyStrategicMergePatch(object, body, resource);
    else apply = (object) => applyJsonPatch(object, body);
    await this.finishPatch(request, response, route, resource, user, dryRun, fieldValidation,
      apply(requestCurrent), duplicateFields(body), current, apply);
  }

  private async finishPatch(
    request: IncomingMessage,
    response: ServerResponse,
    route: ParsedRoute,
    resource: ResourceDefinition,
    user: UserInfo,
    dryRun: boolean,
    fieldValidation: FieldValidationMode,
    patched: unknown,
    submittedDuplicateFields: string[],
    source: KubernetesObject,
    apply: (object: KubernetesObject) => unknown,
  ): Promise<void> {
    for (let attempt = 0; ; attempt += 1) {
      const warnings: string[] = [];
      const admissionWarnings: string[] = [];
      let result: KubernetesObject;
      try {
        result = await this.updateObject(
          request, patched, resource, route, dryRun, route.subresource === "status" || route.subresource === "approval",
          !allowsUnconditionalUpdate(resource), user,
          fieldValidation, warnings, admissionWarnings, false, route.subresource === "resize", submittedDuplicateFields,
          0, source,
        );
      } catch (error) {
        if (!(error instanceof ApiError) || error.reason !== "Conflict" || attempt >= 15 || route.name === undefined) throw error;
        const latest = await this.store.get(resource, route.namespace, route.name);
        if (latest === undefined || latest.metadata.resourceVersion === source.metadata.resourceVersion) throw error;
        source = latest;
        patched = apply(await this.objectForRequest(latest, resource, route.namespace));
        continue;
      }
      const updated = await this.refreshCustomResourceDefinition(result, dryRun, route.subresource === "status");
      sendJson(response, 200, await this.objectForRequest(updated, resource, route.namespace), warningHeaders(warnings, admissionWarnings));
      return;
    }
  }

  private async handleResourceDelete(
    request: IncomingMessage,
    response: ServerResponse,
    url: URL,
    route: ParsedRoute,
    resource: ResourceDefinition,
    user: UserInfo,
  ): Promise<void> {
    if (route.subresource !== undefined) throw new ApiError("MethodNotAllowed", "DELETE is not supported for this subresource");
    const verb = route.name === undefined ? "deletecollection" : "delete";
    if (!resource.verbs.includes(verb)) throw new ApiError("MethodNotAllowed", verb + " is not supported for " + resource.plural);
    const body = await parseBody(request);
    if (body !== undefined) validateInputMediaType(request, resource);
    const { options, dryRun } = deleteRequestOptions(body, url);
    const admissionWarnings: string[] = [];
    if (isJob(resource) && deletionPropagationPolicy(options) === undefined) admissionWarnings.push(jobOrphanWarning);
    if (route.name === undefined) await this.deleteCollection(request, response, url, route, resource, options, dryRun, user, admissionWarnings);
    else await this.deleteObject(request, response, route, resource, options, dryRun, user, admissionWarnings);
  }

  private async createResource(
    request: IncomingMessage,
    response: ServerResponse,
    route: ParsedRoute,
    resource: ResourceDefinition,
    user: UserInfo,
    dryRun: boolean,
    fieldValidation: FieldValidationMode,
    body: unknown,
    managedFields?: KubernetesObject["metadata"]["managedFields"],
  ): Promise<void> {
    const fieldManager = managedFields === undefined ? requestFieldManager(request) : undefined;
    if (resource.namespaced && route.namespace === undefined) {
      throw new ApiError("BadRequest", "a namespace is required when creating " + resource.kind);
    }
    if (resource.namespaced && route.namespace !== undefined) {
      const namespaces = this.registry.getByPlural("namespaces");
      const namespace = namespaces === undefined
        ? undefined
        : await this.store.get(namespaces, undefined, route.namespace);
      if (namespace === undefined) throw notFound("Namespace", route.namespace);
      if (namespace.metadata.deletionTimestamp !== undefined || namespace.status?.phase === "Terminating") {
        throw namespaceTerminating(route.namespace);
      }
    }
    if (!resource.verbs.includes("create")) {
      throw new ApiError("MethodNotAllowed", "create is not supported for " + resource.plural);
    }
    if (resource.customResourceDefinition !== undefined && this.terminatingDefinitions.has(resource.customResourceDefinition)) {
      throw new ApiError("Forbidden", "create not allowed while custom resource definition is terminating", {
        name: isRecord(body) && isRecord(body.metadata) && typeof body.metadata.name === "string" ? body.metadata.name : undefined,
        group: resource.group,
        kind: resource.plural,
      });
    }
    if (isRecord(body) && isRecord(body.metadata) && typeof body.metadata.resourceVersion === "string" && body.metadata.resourceVersion !== "") {
      throw new ApiError("InternalError", "resourceVersion should not be set on objects to be created");
    }
    const warnings: string[] = [];
    const admissionWarnings: string[] = [];
    let prepared = this.prepareForCreate(body, resource, route.namespace, fieldValidation, warnings);
    if (managedFields !== undefined) prepared.metadata.managedFields = structuredClone(managedFields);
    const applyBuiltInMutations = async (object: KubernetesObject): Promise<void> => {
      await this.defaultIngressClassAdmission.mutateForCreate(resource, object);
      await this.serviceAccountAdmission.mutateForCreate(resource, object);
      await this.runtimeClassAdmission.mutateForCreate(resource, object);
      addDefaultTolerations(resource, object);
      await this.limitRangeAdmission.mutateForCreate(resource, object);
      await this.priorityAdmission.mutateForCreate(resource, object);
      await this.addNodeTopologyLabels(resource, object);
    };
    await applyBuiltInMutations(prepared);
    const mutated = await this.runMutatingAdmission(request, resource, route, "CREATE", prepared, undefined, user, dryRun,
      admissionWarnings, applyBuiltInMutations);
    prepared = this.finalizeAdmissionObject(mutated, resource, route, prepared, undefined, false, "CREATE", admissionWarnings);
    validateEventWrite(resource, prepared);
    if (resource.group === "certificates.k8s.io" && resource.kind === "CertificateSigningRequest") {
      prepareCertificateSigningRequestCreate(prepared, user);
      validateCertificateSigningRequest(prepared);
      restrictCertificateSubject(prepared);
    }
    if (resource.apiVersion === "v1" && resource.kind === "Pod" && podLevelDefaultsEnabled(resource) && fixedPodLevelDefaults(resource)) {
      defaultPodLevelResources(prepared, true);
    }
    if (resource.apiVersion === "v1" && resource.kind === "Pod" && resource.customResourceDefinition === undefined) {
      initializePodStatus(prepared, { podLevelResources: this.podLevelResources, fixPodLevelQosClass: this.fixPodLevelQosClass });
    }
    if (resource.group === "" && resource.kind === "PersistentVolume") initializePersistentVolumeStatus(prepared);
    if (resource.kind === "CustomResourceDefinition") {
      const versions = Array.isArray(prepared.spec?.versions) ? prepared.spec.versions.filter(isRecord) : [];
      const storage = versions.find((version) => version.storage === true)?.name;
      prepared.status = { storedVersions: typeof storage === "string" ? [storage] : [] };
    }
    if (resource.group === "storagemigration.k8s.io" && resource.kind === "StorageVersionMigration") {
      delete prepared.status;
      validateStorageVersionMigration(prepared);
    }
    validateCustomResourceListTypes(resource, prepared);
    validateCustomResourceCEL(resource, prepared);
    const flowControlCauses = validateFlowControlObject(prepared);
    if (flowControlCauses.length > 0) throw invalid(prepared.kind, prepared.metadata.name, flowControlCauses);
    if (resource.kind === "Pod") validatePodEphemeralContainersOnCreate(prepared);
    await this.serviceAccountAdmission.validateCreate(resource, prepared);
    await this.runtimeClassAdmission.validateWrite(resource, prepared, undefined, "create");
    await this.limitRangeAdmission.validateWrite(resource, prepared, undefined, "create");
    await this.priorityAdmission.validateWrite(resource, prepared, undefined, "create");
    const podSecurity = await this.podSecurityAdmission.admit(resource, prepared, undefined, user.username, undefined,
      (key, value) => captureAuditAnnotation(request, key, value));
    admissionWarnings.push(...podSecurity.warnings);
    if (
      resource.group === "batch" &&
      resource.version === "v1" &&
      resource.kind === "CronJob" &&
      typeof prepared.metadata.name === "string" &&
      prepared.metadata.name.length > 52
    ) {
      throw new ApiError("Invalid", "metadata.name must be no more than 52 characters for CronJobs", {
        name: prepared.metadata.name,
        kind: resource.kind,
        causes: [{ reason: "FieldValueInvalid", message: "must be no more than 52 characters", field: "metadata.name" }],
      });
    }
    if (resource.kind === "CustomResourceDefinition") this.validateCustomResourceDefinitionWrite(prepared);
    await this.authorizer.authorizeObjectWrite(user, resource, prepared, route.namespace, undefined, undefined, route.name);
    await this.runValidatingAdmission(request, resource, route, "CREATE", prepared, undefined, user, dryRun, undefined, admissionWarnings);
    if (fieldManager !== undefined) trackUpdateManagedFields(undefined, prepared, resource, fieldManager);
    let created: KubernetesObject;
    if (resource.kind === "CustomResourceDefinition") {
      created = dryRun
        ? await this.assignPreviewMetadata(await this.definitionWithStatus(prepared))
        : await this.refreshCustomResourceDefinition(
          await retryWithoutManagedFields(prepared, fieldManager, () => this.store.create(resource, prepared)), false, false);
    } else {
      const createStoredObject = async (): Promise<KubernetesObject> => {
        const storedObject = await this.objectForStorage(prepared, resource, route.namespace);
        if (dryRun) {
          await this.resourceQuotaController.withNamespaceLock(route.namespace, () =>
            this.resourceQuotaController.admitWrite(resource, storedObject, undefined));
        }
        if (resource.kind === "Service") {
          return dryRun
            ? this.assignPreviewMetadata(await this.serviceAllocator.previewCreate(storedObject))
            : this.serviceAllocator.create(storedObject);
        }
        return dryRun
          ? this.assignPreviewMetadata(prepared)
          : this.store.create(resource, storedObject, { ingressClassAdmissionApplied: true });
      };
      created = await retryWithoutManagedFields(prepared, fieldManager, createStoredObject);
    }
    const responseObject = await this.objectForRequest(created, resource, route.namespace);
    sendJson(response, 201, responseObject, {
      location: this.objectLocation(resource, route.namespace, responseObject.metadata.name ?? ""),
      ...warningHeaders(warnings, admissionWarnings),
    });
  }

  private async handleScaleSubresource(
    request: IncomingMessage,
    response: ServerResponse,
    url: URL,
    route: ParsedRoute,
    resource: ResourceDefinition,
    user: UserInfo,
    dryRun: boolean,
    fieldValidation: FieldValidationMode,
  ): Promise<void> {
    if (!resource.implementedSubresources?.includes("scale")) {
      throw new ApiError("NotFound", resource.kind + " scale subresource not found");
    }
    if (route.name === undefined) throw new ApiError("BadRequest", "scale subresource requires an object name");
    const method = request.method ?? "GET";
    if (method === "GET" || method === "HEAD") {
      if (isTruthy(url.searchParams.get("watch"))) throw new ApiError("BadRequest", "watch is not supported for the scale subresource");
      const object = await this.getResourceForRead(request, response, url, resource, route.namespace, route.name);
      if (object === undefined) throw notFound(resource.kind, route.name, route.namespace);
      const requestObject = await this.objectForRequest(object, resource, route.namespace);
      sendJson(response, 200, scaleObjectFor(resource, requestObject));
      return;
    }
    if (method !== "PUT" && method !== "PATCH") {
      throw new ApiError("MethodNotAllowed", "scale accepts GET, PUT, and PATCH requests");
    }

    const body = await parseBody(request);
    const contentType = (request.headers["content-type"] ?? "").split(";")[0]?.trim();
    for (let attempt = 0; ; attempt += 1) {
      const current = await this.store.get(resource, route.namespace, route.name);
      if (current === undefined) throw notFound(resource.kind, route.name, route.namespace);
      const currentForRequest = await this.objectForRequest(current, resource, route.namespace);
      const currentScale = scaleObjectFor(resource, currentForRequest);
      const warnings: string[] = [];
      const admissionWarnings: string[] = [];
      let submitted: unknown;
      if (method === "PUT") {
        submitted = body;
      } else {
        const patchBody = body;
        if (contentType === "application/merge-patch+json") submitted = mergePatch(currentScale, patchBody);
        else if (contentType === "application/strategic-merge-patch+json" && resource.customResourceDefinition === undefined) {
          submitted = applyStrategicMergePatch(currentScale, patchBody, resource);
        }
        else if (contentType === "application/json-patch+json") submitted = applyJsonPatch(currentScale, patchBody);
        else {
          throw new ApiError("UnsupportedMediaType", "unsupported scale patch type");
        }
      }
      if (!isRecord(submitted)) throw new ApiError("BadRequest", "Scale request body must be a JSON object");
      const scale = validateOpenApiObject(
        submitted,
        "io.k8s.api.autoscaling.v1.Scale",
        "Scale",
        route.name,
        { fieldValidation, warnings },
      );
      if (!isRecord(scale)) throw new ApiError("BadRequest", "Scale request body must be a JSON object");
      const expectedScaleApiVersion = scaleApiVersionFor(resource);
      if (scale.apiVersion !== undefined && scale.apiVersion !== expectedScaleApiVersion) {
        throw new ApiError("BadRequest", "scale apiVersion must be " + expectedScaleApiVersion);
      }
      if (scale.kind !== undefined && scale.kind !== "Scale") {
        throw new ApiError("BadRequest", "scale kind must be Scale");
      }
      const metadata = isRecord(scale.metadata) ? scale.metadata : {};
      if (metadata.name !== undefined && metadata.name !== route.name) {
        throw new ApiError("BadRequest", "metadata.name must match the request path");
      }
      if (metadata.namespace !== undefined && metadata.namespace !== route.namespace) {
        throw new ApiError("BadRequest", "metadata.namespace must match the request path");
      }
      if (typeof metadata.uid === "string" && metadata.uid !== currentForRequest.metadata.uid) {
        throw new ApiError("Conflict", "metadata.uid does not match the scale target UID");
      }
      const spec = isRecord(scale.spec) ? scale.spec : {};
      const replicas = spec.replicas;
      if (typeof replicas !== "number" || !Number.isSafeInteger(replicas) || replicas < 0 || replicas > 2_147_483_647) {
        throw invalid("Scale", route.name, [{
          reason: "FieldValueInvalid",
          message: "must be a non-negative int32 value",
          field: "spec.replicas",
        }]);
      }

      const updatedParent = structuredClone(currentForRequest);
      setValueAtJsonPath(updatedParent, resource.customScale?.specReplicasPath ?? ".spec.replicas", replicas);
      if (typeof metadata.resourceVersion === "string" && metadata.resourceVersion !== "" && metadata.resourceVersion !== "0") {
        updatedParent.metadata.resourceVersion = metadata.resourceVersion;
      } else {
        updatedParent.metadata.resourceVersion = current.metadata.resourceVersion;
      }
      let updated: KubernetesObject;
      try {
        updated = await this.updateObject(
          request,
          updatedParent,
          resource,
          route,
          dryRun,
          false,
          !allowsUnconditionalUpdate(resource),
          user,
          fieldValidation,
          warnings,
          admissionWarnings,
        );
      } catch (error) {
        const explicitVersion = typeof metadata.resourceVersion === "string" && metadata.resourceVersion !== "" && metadata.resourceVersion !== "0";
        if (!(error instanceof ApiError) || error.reason !== "Conflict" || attempt >= 15 || (method === "PUT" && explicitVersion)) throw error;
        const latest = await this.store.get(resource, route.namespace, route.name);
        if (latest === undefined || latest.metadata.resourceVersion === current.metadata.resourceVersion) throw error;
        continue;
      }
      const requestVersion = await this.objectForRequest(updated, resource, route.namespace);
      sendJson(response, 200, scaleObjectFor(resource, requestVersion), warningHeaders(warnings, admissionWarnings));
      return;
    }
  }

  

  async podMetricsFor(pods: KubernetesObject[]): Promise<Map<string, KubernetesObject>> {
    return this.resourceMetrics.podMetricsFor(pods);
  }

  

  

  

  

  private async createTokenReview(value: unknown): Promise<Record<string, unknown>> {
    if (!isRecord(value) || value.apiVersion !== "authentication.k8s.io/v1" || value.kind !== "TokenReview") {
      throw new ApiError("BadRequest", "the request body must be an authentication.k8s.io/v1 TokenReview");
    }
    if (!isRecord(value.spec)) throw new ApiError("BadRequest", "TokenReview spec is required");
    if (value.metadata !== undefined && !isRecord(value.metadata)) {
      throw new ApiError("BadRequest", "TokenReview metadata must be an object");
    }
    if (isRecord(value.metadata) && typeof value.metadata.namespace === "string" && value.metadata.namespace !== "") {
      throw new ApiError("BadRequest", "TokenReview is cluster-scoped");
    }
    const token = value.spec.token;
    if (typeof token !== "string" || token === "") throw new ApiError("BadRequest", "token is required for TokenReview");
    const requestedAudiences = value.spec.audiences;
    if (
      requestedAudiences !== undefined &&
      (!Array.isArray(requestedAudiences) || requestedAudiences.some((audience) => typeof audience !== "string" || audience === ""))
    ) {
      throw new ApiError("BadRequest", "TokenReview audiences must be non-empty strings");
    }
    const audiences = Array.isArray(requestedAudiences) && requestedAudiences.length > 0
      ? [...new Set(requestedAudiences as string[])]
      : this.apiAudiences;
    let authentication: Awaited<ReturnType<RequestAuthenticator["authenticateBearerToken"]>>;
    let error: string | undefined;
    try {
      authentication = await this.authenticator.authenticateBearerToken(
        token,
        audiences.length === 0 ? undefined : audiences,
      );
    } catch (cause) {
      authentication = undefined;
      error = cause instanceof Error ? cause.message : "token authentication could not be checked";
    }

    const review = structuredClone(value);
    review.metadata = isRecord(review.metadata) ? review.metadata : {};
    review.status = authentication === undefined
      ? { authenticated: false, ...(error === undefined ? {} : { error }) }
      : {
        authenticated: true,
        user: {
          username: authentication.user.username,
          ...(authentication.user.uid === undefined ? {} : { uid: authentication.user.uid }),
          groups: authentication.user.groups,
          extra: authentication.user.extra ?? {},
        },
        audiences: authentication.audiences,
      };
    return review;
  }

  private createSelfSubjectReview(value: unknown, user: UserInfo): Record<string, unknown> {
    if (!isRecord(value) || value.apiVersion !== "authentication.k8s.io/v1" || value.kind !== "SelfSubjectReview") {
      throw new ApiError("BadRequest", "the request body must be an authentication.k8s.io/v1 SelfSubjectReview");
    }
    if (value.metadata !== undefined && !isRecord(value.metadata)) {
      throw new ApiError("BadRequest", "SelfSubjectReview metadata must be an object");
    }
    if (isRecord(value.metadata) && typeof value.metadata.namespace === "string" && value.metadata.namespace !== "") {
      throw new ApiError("BadRequest", "SelfSubjectReview is cluster-scoped");
    }
    const review = structuredClone(value);
    review.metadata = isRecord(review.metadata) ? review.metadata : {};
    review.status = {
      userInfo: {
        username: user.username,
        ...(user.uid === undefined ? {} : { uid: user.uid }),
        groups: user.groups,
        extra: user.extra ?? {},
      },
    };
    return review;
  }

  private async createSelfSubjectAccessReview(value: unknown, user: UserInfo): Promise<Record<string, unknown>> {
    if (!isRecord(value) || value.apiVersion !== "authorization.k8s.io/v1" || value.kind !== "SelfSubjectAccessReview") {
      throw new ApiError("BadRequest", "the request body must be an authorization.k8s.io/v1 SelfSubjectAccessReview");
    }
    if (!isRecord(value.spec)) throw new ApiError("BadRequest", "SelfSubjectAccessReview spec is required");
    const attributes = this.authorizationReviewAttributes(value.spec);
    const allowed = await this.authorizer.isAllowed(user, attributes);
    const review = structuredClone(value);
    review.metadata = isRecord(review.metadata) ? review.metadata : {};
    review.status = {
      allowed,
      denied: false,
      ...(allowed ? { reason: "RBAC: allowed" } : {}),
    };
    return review;
  }

  private async createSubjectAccessReview(
    value: unknown,
    namespaceOverride?: string,
  ): Promise<Record<string, unknown>> {
    if (
      !isRecord(value) ||
      value.apiVersion !== "authorization.k8s.io/v1" ||
      (value.kind !== "SubjectAccessReview" && value.kind !== "LocalSubjectAccessReview")
    ) {
      throw new ApiError("BadRequest", "the request body must be an authorization.k8s.io/v1 SubjectAccessReview");
    }
    if (!isRecord(value.spec)) throw new ApiError("BadRequest", "SubjectAccessReview spec is required");
    const spec = value.spec;
    const username = typeof spec.user === "string" ? spec.user : "";
    const groups = spec.groups === undefined ? [] : this.authorizationReviewStrings(spec.groups, "spec.groups");
    if (username === "" && groups.length === 0) {
      throw new ApiError("BadRequest", "SubjectAccessReview requires a user or group");
    }
    let extra: Record<string, string[]> | undefined;
    if (spec.extra !== undefined) {
      if (!isRecord(spec.extra)) throw new ApiError("BadRequest", "SubjectAccessReview spec.extra must be an object");
      extra = {};
      for (const [key, entries] of Object.entries(spec.extra)) {
        extra[key] = this.authorizationReviewStrings(entries, "spec.extra." + key);
      }
    }
    const subject: UserInfo = {
      username,
      ...(typeof spec.uid === "string" && spec.uid !== "" ? { uid: spec.uid } : {}),
      groups,
      ...(extra === undefined ? {} : { extra }),
    };
    const attributes = this.authorizationReviewAttributes(spec, namespaceOverride);
    if (namespaceOverride !== undefined && isRecord(spec.resourceAttributes)) {
      spec.resourceAttributes.namespace = namespaceOverride;
    }
    const allowed = await this.authorizer.isAllowed(subject, attributes);
    const review = structuredClone(value);
    review.metadata = isRecord(review.metadata) ? review.metadata : {};
    review.status = {
      allowed,
      denied: false,
      ...(allowed ? { reason: "RBAC: allowed" } : {}),
    };
    return review;
  }

  private async createSelfSubjectRulesReview(value: unknown, user: UserInfo): Promise<Record<string, unknown>> {
    if (!isRecord(value) || value.apiVersion !== "authorization.k8s.io/v1" || value.kind !== "SelfSubjectRulesReview") {
      throw new ApiError("BadRequest", "the request body must be an authorization.k8s.io/v1 SelfSubjectRulesReview");
    }
    if (!isRecord(value.spec) || typeof value.spec.namespace !== "string" || value.spec.namespace === "") {
      throw new ApiError("BadRequest", "SelfSubjectRulesReview spec.namespace is required");
    }
    const rules = await this.authorizer.rulesFor(user, value.spec.namespace);
    const resourceRules: Array<Record<string, unknown>> = [];
    const nonResourceRules: Array<Record<string, unknown>> = [];
    for (const valueRule of rules) {
      if (!isRecord(valueRule)) continue;
      const verbs = this.authorizationReviewStrings(valueRule.verbs, "policyRule.verbs");
      const nonResourceURLs = valueRule.nonResourceURLs === undefined
        ? []
        : this.authorizationReviewStrings(valueRule.nonResourceURLs, "policyRule.nonResourceURLs");
      const apiGroups = valueRule.apiGroups === undefined
        ? []
        : this.authorizationReviewStrings(valueRule.apiGroups, "policyRule.apiGroups");
      const resources = valueRule.resources === undefined
        ? []
        : this.authorizationReviewStrings(valueRule.resources, "policyRule.resources");
      if (nonResourceURLs.length > 0 && verbs.length > 0) nonResourceRules.push({ verbs, nonResourceURLs });
      if (apiGroups.length > 0 && resources.length > 0 && verbs.length > 0) {
        const resourceNames = valueRule.resourceNames === undefined
          ? []
          : this.authorizationReviewStrings(valueRule.resourceNames, "policyRule.resourceNames");
        resourceRules.push({ apiGroups, resources, verbs, ...(resourceNames.length === 0 ? {} : { resourceNames }) });
      }
    }
    const review = structuredClone(value);
    review.metadata = isRecord(review.metadata) ? review.metadata : {};
    review.status = { resourceRules, nonResourceRules, incomplete: this.authorizer.rulesIncomplete(user) };
    return review;
  }

  private authorizationReviewAttributes(
    spec: Record<string, unknown>,
    namespaceOverride?: string,
  ): AuthorizationAttributes {
    const resourceAttributes = isRecord(spec.resourceAttributes) ? spec.resourceAttributes : undefined;
    const nonResourceAttributes = isRecord(spec.nonResourceAttributes) ? spec.nonResourceAttributes : undefined;
    if ((resourceAttributes === undefined) === (nonResourceAttributes === undefined)) {
      throw new ApiError("BadRequest", "exactly one of resourceAttributes and nonResourceAttributes is required");
    }
    if (resourceAttributes !== undefined) {
      if (typeof resourceAttributes.resource !== "string" || resourceAttributes.resource === "") {
        throw new ApiError("BadRequest", "resourceAttributes.resource is required");
      }
      if (typeof resourceAttributes.verb !== "string" || resourceAttributes.verb === "") {
        throw new ApiError("BadRequest", "resourceAttributes.verb is required");
      }
      const requestedNamespace = typeof resourceAttributes.namespace === "string" && resourceAttributes.namespace !== ""
        ? resourceAttributes.namespace
        : undefined;
      if (namespaceOverride !== undefined && requestedNamespace !== undefined && requestedNamespace !== namespaceOverride) {
        throw new ApiError("BadRequest", "resourceAttributes.namespace must match the LocalSubjectAccessReview namespace");
      }
      return {
        verb: resourceAttributes.verb,
        group: typeof resourceAttributes.group === "string" ? resourceAttributes.group : "",
        resource: resourceAttributes.resource,
        ...(typeof resourceAttributes.subresource === "string" && resourceAttributes.subresource !== ""
          ? { subresource: resourceAttributes.subresource }
          : {}),
        ...((namespaceOverride ?? requestedNamespace) === undefined ? {} : { namespace: namespaceOverride ?? requestedNamespace }),
        ...(typeof resourceAttributes.name === "string" && resourceAttributes.name !== "" ? { name: resourceAttributes.name } : {}),
      };
    }
    if (typeof nonResourceAttributes?.path !== "string" || nonResourceAttributes.path === "") {
      throw new ApiError("BadRequest", "nonResourceAttributes.path is required");
    }
    if (typeof nonResourceAttributes.verb !== "string" || nonResourceAttributes.verb === "") {
      throw new ApiError("BadRequest", "nonResourceAttributes.verb is required");
    }
    return { verb: nonResourceAttributes.verb, nonResourceURL: nonResourceAttributes.path };
  }

  private authorizationReviewStrings(value: unknown, field: string): string[] {
    if (!Array.isArray(value) || value.some((entry) => typeof entry !== "string")) {
      throw new ApiError("BadRequest", field + " must be an array of strings");
    }
    return value as string[];
  }

  private prepareForCreate(
    value: unknown,
    resource: ResourceDefinition,
    namespace: string | undefined,
    fieldValidation: FieldValidationMode,
    warnings: string[],
  ): KubernetesObject {
    if (!isRecord(value)) return normalizeObject(value, resource, namespace, { fieldValidation, warnings, deferNetworkingValidation: true, deferRbacValidation: true, deferServiceValidation: true, deferSecretValidation: true, deferMetadataValidation: true });
    const source = copyPlainObject(value);
    const metadata = isRecord(source.metadata) ? source.metadata : {};
    source.metadata = metadata;
    validateGenerateNameForCreate(source as unknown as KubernetesObject, resource);
    if ((metadata.name === undefined || metadata.name === "") && typeof metadata.generateName === "string") {
      metadata.name = resource.generateNameStrategy === "identity"
        ? metadata.generateName
        : simpleGeneratedName(metadata.generateName);
    }
    const object = normalizeObject(source, resource, namespace, {
      fieldValidation, warnings, duplicateFields: duplicateFields(value), deferNetworkingValidation: true, deferRbacValidation: true, deferServiceValidation: true, deferSecretValidation: true, deferMetadataValidation: true,
    });
    this.dropDisabledWorkloadFields(object);
    object.metadata.uid = randomUUID();
    if (resource.group === "batch" && resource.kind === "Job" && resource.customResourceDefinition === undefined) {
      const causes = generateJobSelector(object);
      if (causes.length > 0) throw invalid(resource.kind, object.metadata.name, causes);
    }
    object.metadata.creationTimestamp = new Date().toISOString();
    initializeResourceGeneration(resource, object);
    delete object.metadata.managedFields;
    delete object.metadata.resourceVersion;
    delete object.metadata.deletionTimestamp;
    delete object.metadata.deletionGracePeriodSeconds;
    if (resource.group === "") addVolumeProtectionFinalizer(resource.kind, object.metadata);
    if (this.genericWorkload && resource.group === "scheduling.k8s.io" &&
      (resource.kind === "PodGroup" || resource.kind === "CompositePodGroup" && this.compositePodGroup)) {
      const finalizer = resource.kind === "PodGroup" ? podGroupProtectionFinalizer : compositePodGroupProtectionFinalizer;
      object.metadata.finalizers = [...new Set([...(object.metadata.finalizers ?? []), finalizer])];
    }
    if (resource.subresources?.includes("status")) {
      const status = initialBuiltinStatus(resource);
      if (status === undefined) delete object.status;
      else if (resource.group === "" && resource.kind === "Node") object.status = { ...status, ...object.status };
      else object.status = status;
    }
    initializeApiServiceStatus(resource, object);
    if (resource.group === "apiextensions.k8s.io" && resource.kind === "CustomResourceDefinition") {
      const versions = Array.isArray(object.spec?.versions) ? object.spec.versions.filter(isRecord) : [];
      const storage = versions.find((version) => version.storage === true)?.name;
      object.status = { storedVersions: typeof storage === "string" ? [storage] : [] };
    }
    if (resource.kind === "Namespace") {
      object.metadata.labels ??= {};
      if (object.metadata.name !== undefined) {
        object.metadata.labels["kubernetes.io/metadata.name"] ??= object.metadata.name;
      }
      object.spec ??= {};
      const namespaceSpec = isRecord(object.spec) ? object.spec : {};
      const namespaceFinalizers = Array.isArray(namespaceSpec.finalizers)
        ? namespaceSpec.finalizers.filter((finalizer): finalizer is string => typeof finalizer === "string")
        : [];
      if (!namespaceFinalizers.includes(namespaceDeletionFinalizer)) {
        namespaceFinalizers.push(namespaceDeletionFinalizer);
      }
      namespaceSpec.finalizers = namespaceFinalizers;
      object.spec = namespaceSpec;
      object.status = { phase: "Active" };
    }
    if (resource.kind === "CustomResourceDefinition") {
      this.registry.validateCustomResourceDefinition(object);
    }
    return object;
  }

  private dropDisabledWorkloadFields(object: KubernetesObject, previous?: KubernetesObject, statusOnly = false): void {
    if (object.apiVersion.startsWith("autoscaling/") && object.kind === "HorizontalPodAutoscaler") {
      const causes = statusOnly ? validateHpaStatus(object) : [
        ...applyHpaToleranceGate(object, previous, this.hpaConfigurableTolerance),
        ...validateHpaSpec(object, previous, this.hpaScaleToZero),
      ];
      if (causes.length) throw invalid(object.kind, object.metadata.name, causes);
    }
    if (!this.hostnameOverride) {
      const current = workloadPodSpec(object)?.spec;
      const old = previous === undefined ? undefined : workloadPodSpec(previous)?.spec;
      if (current !== undefined && old?.hostnameOverride == null) delete current.hostnameOverride;
    }
    if (!this.atomicWriteVolumeUserFields) {
      dropDisabledVolumeUserFields(object, previous);
      const workload = workloadPodSpec(object);
      if (workload !== undefined) {
        const causes: StatusCause[] = [];
        validateVolumeUserFields(workload.spec, workload.path, causes);
        if (causes.length) throw invalid(object.kind, object.metadata.name, causes);
      }
    }
    if (object.apiVersion === "v1" && object.kind === "Node" && !this.nodeDeclaredFeatures && previous?.status?.declaredFeatures == null && object.status) {
      delete object.status.declaredFeatures;
    }
    if (!this.imageVolume) {
      const currentVolumes = workloadPodSpec(object)?.spec.volumes;
      const oldVolumes = previous === undefined ? undefined : workloadPodSpec(previous)?.spec.volumes;
      const oldUsesImage = Array.isArray(oldVolumes) && oldVolumes.some((volume) => isRecord(volume) && volume.image != null);
      if (!oldUsesImage && Array.isArray(currentVolumes)) {
        for (const volume of currentVolumes) if (isRecord(volume)) delete volume.image;
      }
    }
    const spec = object.spec;
    if (!isRecord(spec)) return;
    if (object.apiVersion === "v1" && object.kind === "Node" && !this.resizePreemption &&
      previous?.spec?.podPreemptionPolicy == null) delete spec.podPreemptionPolicy;
    if (object.apiVersion === "v1" && object.kind === "Pod") {
      if (!this.podLevelResources && previous?.spec?.resources === undefined) delete spec.resources;
      const causes = podProbeProtocolCauses(object);
      if (causes.length) throw invalid(object.kind, object.metadata.name, causes);
    }
    if (object.apiVersion === "v1" && object.kind === "Pod" && !this.genericWorkload &&
      previous?.spec?.schedulingGroup === undefined) delete spec.schedulingGroup;
    if (!object.apiVersion.startsWith("scheduling.k8s.io/")) return;
    if (!this.podGroupPreemptionPolicy) dropDisabledGroupPreemptionPolicy(object, previous);
    const old = previous?.spec;
    if (object.kind === "PodGroup") {
      if (!this.compositePodGroup && old?.parentCompositePodGroupName === undefined) delete spec.parentCompositePodGroupName;
      if (!this.topologyAwareWorkloadScheduling && old?.schedulingConstraints === undefined) delete spec.schedulingConstraints;
    }
    if (object.kind === "Workload") {
      if (!this.compositePodGroup && old?.compositePodGroupTemplates === undefined) delete spec.compositePodGroupTemplates;
      if (!this.topologyAwareWorkloadScheduling && old === undefined) {
        const clearConstraints = (templates: unknown): void => {
          if (!Array.isArray(templates)) return;
          for (const template of templates) {
            if (!isRecord(template)) continue;
            delete template.schedulingConstraints;
            clearConstraints(template.podGroupTemplates);
            clearConstraints(template.compositePodGroupTemplates);
          }
        };
        clearConstraints(spec.podGroupTemplates);
        clearConstraints(spec.compositePodGroupTemplates);
      }
    }
  }

  private async assignPreviewMetadata(object: KubernetesObject): Promise<KubernetesObject> {
    const preview = structuredClone(object);
    preview.metadata.resourceVersion = await this.store.currentRevision();
    return preview;
  }

  private async admitUpdate(prepared: KubernetesObject, context: UpdateAdmissionContext): Promise<KubernetesObject> {
    const {
      request, resource, route, current, currentForRequest, user, dryRun, statusOnly,
      ephemeralContainersOnly, resizeOnly, namespaceFinalizeOnly, namespaceFinalizersToStore, name, admissionWarnings,
    } = context;
    if (!statusOnly) this.priorityAdmission.mutateForUpdate(resource, prepared, currentForRequest);
    await this.limitRangeAdmission.mutateForUpdate(resource, prepared, currentForRequest, route.subresource);

    const mutated = await this.runMutatingAdmission(request, resource, route, "UPDATE", prepared, currentForRequest, user, dryRun,
      admissionWarnings);
    prepared = this.finalizeAdmissionObject(mutated, resource, route, prepared, currentForRequest, statusOnly, "UPDATE", admissionWarnings);
    validateEventWrite(resource, prepared, currentForRequest);
    if (statusOnly && resource.group === "" && resource.kind === "ResourceQuota") {
      validateResourceQuotaStatus(prepared);
    }
    if (resource.group === "certificates.k8s.io" && resource.kind === "CertificateSigningRequest") {
      prepareCertificateSigningRequestUpdate(prepared, currentForRequest, route.subresource);
      validateCertificateSigningRequest(prepared, currentForRequest, route.subresource);
    }
    validateCustomResourceListTypes(resource, prepared, currentForRequest);
    validateCustomResourceCEL(resource, prepared, currentForRequest);
    const flowControlCauses = validateFlowControlObject(prepared);
    if (flowControlCauses.length > 0) throw invalid(prepared.kind, name, flowControlCauses);
    if (resource.kind === "Pod" && !statusOnly && !ephemeralContainersOnly) {
      validateMirrorPodUpdate(prepared, currentForRequest);
    }
    if (resource.kind === "Pod") {
      if (!resizeOnly && podLevelDefaultsEnabled(resource) && fixedPodLevelDefaults(resource) && prepared.spec?.resources == null && currentForRequest.spec?.resources != null) {
        prepared.spec ??= {};
        prepared.spec.resources = structuredClone(currentForRequest.spec.resources);
      }
      if (statusOnly) {
        prepared.spec = isRecord(prepared.spec) ? prepared.spec : {};
        prepared.metadata.resourceVersion = currentForRequest.metadata.resourceVersion;
      } else {
        prepared = replacePodEphemeralContainers(currentForRequest, prepared, ephemeralContainersOnly);
      }
      if (ephemeralContainersOnly) {
        validatePodEphemeralContainersUpdate(prepared, currentForRequest);
        await this.serviceAccountAdmission.validateEphemeral(resource, prepared);
      }
      else if (resizeOnly) {
        prepared = mergePodResizeFields(prepared, currentForRequest);
        if (fixedPodLevelDefaults(resource) && prepared.spec?.resources == null && currentForRequest.spec?.resources != null) {
          prepared.spec ??= {};
          prepared.spec.resources = structuredClone(currentForRequest.spec.resources);
        }
        if (podLevelDefaultsEnabled(resource) && fixedPodLevelDefaults(resource)) defaultPodLevelResources(prepared, true);
        validatePodResize(prepared, currentForRequest, this.podLevelResize, {
          podLevelResources: this.podLevelResources,
          fixPodLevelQosClass: this.fixPodLevelQosClass,
        });
      } else {
        validatePodResourcesImmutable(prepared, currentForRequest);
      }
      if (this.nodeDeclaredFeatures && !statusOnly && !ephemeralContainersOnly && podLevelResizeNeedsNodeFeature(prepared, currentForRequest)) {
        const nodeName = prepared.spec!.nodeName as string;
        const nodes = this.registry.getByKind("Node");
        const node = nodes === undefined ? undefined : await this.store.get(nodes, undefined, nodeName);
        if (node === undefined) throw new ApiError("Forbidden", `node ${JSON.stringify(nodeName)} not found`);
        const features = node.status?.declaredFeatures;
        if (!Array.isArray(features) || !features.includes(podLevelResizeFeature)) {
          throw new ApiError("Forbidden", `pod update requires features ${podLevelResizeFeature} which are not available on node ${JSON.stringify(nodeName)}`);
        }
      }
    }
    if (resource.kind === "PersistentVolumeClaim" && !statusOnly) {
      const previous = structuredClone(currentForRequest);
      normalizeClaimDataSources(previous);
      validateClaimDataSourceUpdate(prepared, previous);
      validatePersistentVolumeClaimResize(prepared, currentForRequest);
      validatePersistentVolumeClaimAttributesClassUpdate(prepared, currentForRequest);
    }
    if (resource.kind === "VolumeAttributesClass" && !statusOnly) {
      if (!isDeepStrictEqual(prepared.driverName, currentForRequest.driverName)) {
        throw invalid("VolumeAttributesClass", name, [{
          reason: "FieldValueForbidden",
          message: "updates to driverName are forbidden",
          field: "driverName",
        }]);
      }
      if (!isDeepStrictEqual(prepared.parameters, currentForRequest.parameters)) {
        throw invalid("VolumeAttributesClass", name, [{
          reason: "FieldValueForbidden",
          message: "updates to parameters are forbidden",
          field: "parameters",
        }]);
      }
    }
    if (!statusOnly) await this.priorityAdmission.validateWrite(resource, prepared, currentForRequest, "update");
    if (!statusOnly) await this.runtimeClassAdmission.validateWrite(resource, prepared, currentForRequest, "update");
    if (resource.kind === "Namespace") {
      const currentSpec = isRecord(currentForRequest.spec) ? currentForRequest.spec : {};
      const namespaceSpec = namespaceFinalizeOnly
        ? structuredClone(currentSpec)
        : isRecord(prepared.spec) ? prepared.spec : {};
      const finalizersToKeep = namespaceFinalizeOnly ? namespaceFinalizersToStore ?? [] : currentSpec.finalizers;
      if (finalizersToKeep === undefined) delete namespaceSpec.finalizers;
      else namespaceSpec.finalizers = structuredClone(finalizersToKeep);
      prepared.spec = namespaceSpec;
      if (!statusOnly) prepared.status = currentForRequest.status;
    }
    if (!statusOnly && !ephemeralContainersOnly && !resizeOnly) addDefaultTolerations(resource, prepared);
    validateImmutableResourceFields(resource, prepared, currentForRequest, current, name);
    if (!statusOnly) await admitPersistentVolumeClaimResize(resource, prepared, currentForRequest, this.store, this.registry);
    if (resource.group === "" && resource.kind === "Pod" && !statusOnly && !ephemeralContainersOnly && !resizeOnly) {
      validatePodSpecUpdate(prepared, currentForRequest);
    }
    if (resource.group === "certificates.k8s.io" && resource.kind === "PodCertificateRequest" && statusOnly) {
      validatePodCertificateStatus(prepared, currentForRequest);
    }
    if (resource.kind === "CustomResourceDefinition" && !statusOnly) {
      this.validateCustomResourceDefinitionWrite(prepared, currentForRequest);
    }
    if (resource.kind === "CustomResourceDefinition" && statusOnly) validateCustomResourceStoredVersions(prepared);
    if (resource.group === "storagemigration.k8s.io" && resource.kind === "StorageVersionMigration") {
      validateStorageVersionMigration(prepared, currentForRequest, statusOnly);
    }
    if (!statusOnly) await this.limitRangeAdmission.validateWrite(resource, prepared, current, "update", route.subresource);
    if (!statusOnly) {
      const podSecurity = await this.podSecurityAdmission.admit(resource, prepared, currentForRequest, user.username, route.subresource,
        (key, value) => captureAuditAnnotation(request, key, value));
      admissionWarnings.push(...podSecurity.warnings);
    }
    await this.authorizer.authorizeObjectWrite(user, resource, prepared, route.namespace, currentForRequest, route.subresource);
    await this.runValidatingAdmission(request, resource, route, "UPDATE", prepared, currentForRequest, user, dryRun, undefined, admissionWarnings);

    return prepared;
  }

  private async updateObject(
    request: IncomingMessage,
    value: unknown,
    resource: ResourceDefinition,
    route: ParsedRoute,
    dryRun: boolean,
    statusOnly: boolean,
    requireResourceVersion: boolean,
    user: UserInfo,
    fieldValidation: FieldValidationMode,
    warnings: string[],
    admissionWarnings: string[],
    namespaceFinalizeOnly = false,
    resizeOnly = false,
    submittedDuplicateFields = duplicateFields(value),
    retryAttempt = 0,
    currentSnapshot?: KubernetesObject,
  ): Promise<KubernetesObject> {
    const name = route.name;
    if (name === undefined) throw new ApiError("BadRequest", "object name is required");
    const apply = isApplyRequest(request);
    const fieldManager = apply ? undefined : requestFieldManager(request);
    const current = currentSnapshot ?? await this.store.get(resource, route.namespace, name);
    if (current === undefined) throw notFound(resource.kind, name, route.namespace);
    const currentForRequest = await this.objectForRequest(current, resource, route.namespace);
    const { prepared: normalized, ephemeralContainersOnly, namespaceFinalizersToStore } = prepareUpdate({
      value, resource, route, current, currentForRequest, name, statusOnly, requireResourceVersion,
      fieldValidation, warnings, duplicateFields: submittedDuplicateFields, namespaceFinalizeOnly, resizeOnly, apply,
      patch: request.method === "PATCH",
    });
    let prepared = normalized;
    if (resource.group === "certificates.k8s.io" && resource.kind === "CertificateSigningRequest") {
      prepareCertificateSigningRequestUpdate(prepared, currentForRequest, route.subresource);
    }
    prepared = await this.admitUpdate(prepared, {
      request, resource, route, current, currentForRequest, user, dryRun, statusOnly,
      ephemeralContainersOnly, resizeOnly, namespaceFinalizeOnly, namespaceFinalizersToStore, name, admissionWarnings,
    });
    if (fieldManager !== undefined) trackUpdateManagedFields(currentForRequest, prepared, resource, fieldManager, route.subresource);
    keepUnchangedFieldTimes(currentForRequest, prepared);

    const persistUpdate = async (): Promise<KubernetesObject> => {
      if (dryRun) {
        return this.resourceQuotaController.withNamespaceLock(route.namespace, async () => {
          await this.resourceQuotaController.admitWrite(resource, prepared, current, route.subresource);
          prepared.metadata.resourceVersion = current.metadata.resourceVersion;
          if (resource.kind === "Service" && !statusOnly) {
            return this.serviceAllocator.previewUpdate(
              await this.objectForStorage(prepared, resource, route.namespace),
              current,
            );
          }
          return prepared;
        });
      }
      const storedObject = await this.objectForStorage(prepared, resource, route.namespace);
      if (resource.kind === "Service" && !statusOnly) {
        return this.serviceAllocator.update(storedObject, current);
      }
      return this.store.update(resource, storedObject, current.metadata.resourceVersion, { subresource: route.subresource });
    };
    const commit = async (): Promise<KubernetesObject> => {
      if (current.metadata.deletionTimestamp !== undefined && !deletionIsBlocked(resource, prepared)) {
        if (this.podDeletionGraceIsActive(resource, current)) {
          if (dryRun) return prepared;
          const stored = await persistUpdate();
          this.schedulePodDeletion(stored);
          return stored;
        }
        if (dryRun) return prepared;
        return this.deleteStoredObject(resource, route.namespace, name, current);
      }
      return persistUpdate();
    };
    try {
      return await retryWithoutManagedFields(prepared, fieldManager, commit);
    } catch (error) {
      const version = isRecord(value) && isRecord(value.metadata) ? value.metadata.resourceVersion : undefined;
      if (!(error instanceof ApiError) || error.reason !== "Conflict" || request.method === "PATCH" || retryAttempt >= 15 ||
          !allowsUnconditionalUpdate(resource) || (typeof version === "string" && version !== "" && version !== "0")) throw error;
      const latest = await this.store.get(resource, route.namespace, name);
      if (latest === undefined || latest.metadata.resourceVersion === current.metadata.resourceVersion) throw error;
      return this.updateObject(request, value, resource, route, dryRun, statusOnly, requireResourceVersion,
        user, fieldValidation, warnings, admissionWarnings, namespaceFinalizeOnly, resizeOnly, submittedDuplicateFields, retryAttempt + 1);
    }
  }

  private async listResources(
    response: ServerResponse,
    url: URL,
    route: ParsedRoute,
    resource: ResourceDefinition,
    signal: AbortSignal,
  ): Promise<void> {
    const listOptions = listWatchOptions(url.searchParams, false);
    const labels = parseLabelSelector(url.searchParams.get("labelSelector"));
    const fields = parseFieldSelector(url.searchParams.get("fieldSelector"), resource);
    const podNodeName = isCorePodResource(resource)
      ? fields.find((field) => field.key === "spec.nodeName" && field.operator === "equals")?.values[0]
      : undefined;
    const storeOptions = { podNodeName, signal };
    const directStorage = usesDirectStorage(resource);
    const exactName = directStorage ? exactNameSelector(fields) : undefined;
    const hints = {
      ...(exactName === undefined ? {} : { exactName }),
      ...(directStorage && labels.length > 0 ? { labelSelector: url.searchParams.get("labelSelector")! } : {}),
    };
    const selectRequestedVersion = (resource.customResourceDefinition !== undefined || isEventsV1(resource)) &&
      (labels.length > 0 || fields.length > 0);
    const selectItems = async (values: KubernetesObject[], consume = false): Promise<KubernetesObject[]> => {
      if (labels.length === 0 && fields.length === 0) return values;
      const candidates = selectRequestedVersion ? await this.objectsForRequest(values, resource, route.namespace) : values;
      if (!consume) return candidates.filter((object) => selected(object, labels, fields));
      if (candidates !== values) values.length = 0;
      let count = 0;
      for (const object of candidates) if (selected(object, labels, fields)) candidates[count++] = object;
      candidates.length = count;
      return candidates;
    };
    const selectorKey = JSON.stringify([url.searchParams.get("labelSelector") ?? "", url.searchParams.get("fieldSelector") ?? ""]);
    const requestedLimit = parseNonNegativeInteger(url.searchParams.get("limit"), "limit");
    const limit = requestedLimit === 0 ? undefined : requestedLimit;
    const continuation = url.searchParams.get("continue");
    let cursor: ListCursor | undefined;
    if (continuation !== null && continuation !== "") {
      cursor = this.continuationTokens.decode(continuation);
      if (cursor === undefined) throw new ApiError("BadRequest", "continue token is invalid");
      if (cursor.resource !== resource.apiVersion + "/" + resource.plural || cursor.namespace !== route.namespace ||
        cursor.selector !== selectorKey) throw new ApiError("BadRequest", "continue token does not match this list request");
      if (listOptions.resourceVersion !== "" && listOptions.resourceVersion !== "0") {
        throw new ApiError("BadRequest", "resourceVersion is forbidden when continue is provided");
      }
      validateListPage(resource, route.namespace, { limit: 1, after: { namespace: cursor.lastNamespace, name: cursor.lastName } });
    }
    const requested = listOptions.resourceVersion === "" ? 0n : parseStorageRevision(listOptions.resourceVersion);
    const exact = requested > 0n && (listOptions.resourceVersionMatch === "Exact" ||
      listOptions.resourceVersionMatch === "" && limit !== undefined);
    let resourceVersion = cursor?.resourceVersion ?? (exact ? requested.toString() : undefined);
    const representation = responseRepresentations.get(response);
    const json = representation === undefined ? !prefersKubernetesProtobuf(response.req.headers.accept) : representation.format === "json";
    const listKind = resource.listKind ?? resource.kind + "List";
    const protobufList = !json && representation?.format !== "yaml" && supportsKubernetesProtobufList(
      representation?.kind === "PartialObjectMetadataList" ? "meta.k8s.io/" + representation.version : resource.apiVersion,
      representation?.kind === "PartialObjectMetadataList" ? representation.kind : listKind,
    );
    let page: KubernetesObject[] = [];
    let more = false;
    let totalCount: number | undefined;
    try {
      if (limit === undefined && (json || protobufList) && !auditRequiresResponseObject(response)) {
        const metadataOnly = directStorage && (representation?.kind === "PartialObjectMetadataList" ||
          json && response.req.method === "HEAD" && representation?.kind === undefined) &&
          fields.every((field) => field.key === "metadata.name" || field.key === "metadata.namespace");
        const snapshot = await withAbortSignal(openStoreListSnapshot(this.backingStore, resource, route.namespace, {
          revision: resourceVersion, limit: listStreamPageSize, ...storeOptions, ...hints,
          ...(metadataOnly ? { metadataOnly: true } : {}),
          after: cursor === undefined ? undefined : { namespace: cursor.lastNamespace, name: cursor.lastName },
        }), signal);
        resourceVersion = snapshot.revision;
        if (resourceVersion === undefined) throw new Error("storage did not return a list resourceVersion");
        const current = parseStorageRevision(resourceVersion);
        if (cursor === undefined && requested > current) throw tooLargeResourceVersion(requested, current);
        const header = { apiVersion: resource.apiVersion, kind: listKind,
          metadata: { resourceVersion, continue: "" } };
        const convert = async (batch: KubernetesObject[]): Promise<KubernetesObject[]> => {
          const selected = await selectItems(batch, true);
          return selectRequestedVersion ? selected : this.objectsForRequest(selected, resource, route.namespace);
        };
        const field = representation?.kind === "Table" ? "rows" : "items";
        const format = (items: KubernetesObject[]): Record<string, unknown> => {
          const list = { ...header, items };
          const table = tableRepresentations.get(response);
          const value = representation?.kind === "Table" && table !== undefined
            ? tableResponse(list, table.resource, representation, table.includeObject)
            : representation === undefined ? list : projectOwnedPartialMetadata(list, representation);
          if (!isRecord(value) || !Array.isArray(value[field])) throw new Error("invalid list representation");
          return value;
        };
        const selectedPages = (async function* () {
          for await (const batch of snapshot.pages) {
            if (response.destroyed || response.writableEnded) return;
            yield await convert(batch);
          }
        })();
        const initial: KubernetesObject[] = [];
        try {
          while (initial.length < 128) {
            const next = await selectedPages.next();
            if (next.done) {
              if (!response.destroyed && !response.writableEnded) sendJson(response, 200, { ...header, items: initial });
              return;
            }
            initial.push(...next.value);
          }
          const wireHeader = format([]);
          delete wireHeader[field];
          const wirePages = (async function* () {
            if (json && response.req.method === "HEAD") {
              yield initial;
              yield* selectedPages;
              return;
            }
            const first = format(initial)[field] as unknown[];
            if (first !== initial) initial.length = 0;
            yield first;
            for await (const batch of selectedPages) yield format(batch)[field] as unknown[];
          })();
          if (json) {
            await writeJsonListPages(response, wireHeader, wirePages, {
              field, canonical: representation?.kind === undefined && header.kind === "ControllerRevisionList",
            });
          } else {
            const encoder = kubernetesProtobufListEncoder(wireHeader);
            if (encoder === undefined) throw new Error("Invalid Protobuf list type");
            await writeProtobufListPages(response, wireHeader, encoder, wirePages);
          }
          return;
        } finally { await selectedPages.return(undefined); }
      }
      if (limit === undefined) {
        const snapshot = await withAbortSignal(resourceVersion === undefined
          ? this.backingStore.list(resource, route.namespace, undefined, storeOptions)
          : this.store.listAtRevision(resource, route.namespace, resourceVersion, storeOptions), signal);
        resourceVersion = snapshot.revision;
        if (resourceVersion === undefined) throw new Error("storage did not return a list resourceVersion");
        const current = parseStorageRevision(resourceVersion);
        if (cursor === undefined && requested > current) {
          throw tooLargeResourceVersion(requested, current);
        }
        // The store returns caller-owned objects. Reuse the snapshot as the response is written.
        page = await selectItems(snapshot.items, true);
        if (cursor !== undefined) {
          let count = 0;
          for (const object of page) if (compareListCursor(object, cursor) > 0) page[count++] = object;
          page.length = count;
        }
      } else {
        let after = cursor === undefined ? undefined : { namespace: cursor.lastNamespace, name: cursor.lastName };
        const batchLimit = Math.min(listStreamPageSize, Math.max(labels.length > 0 || fields.length > 0 ? 64 : 1, limit + 1));
        let pageBytes = 0;
        while (true) {
          const batch = await withAbortSignal(this.store.listPage(resource, route.namespace, {
            revision: resourceVersion, after, limit: batchLimit, ...storeOptions, ...hints,
          }), signal);
          resourceVersion ??= batch.revision;
          if (resourceVersion === undefined) throw new Error("storage did not return a list resourceVersion");
          const current = parseStorageRevision(resourceVersion);
          if (cursor === undefined && requested > current) {
            throw tooLargeResourceVersion(requested, current);
          }
          totalCount ??= batch.totalCount;
          for (const object of await selectItems(batch.items)) {
            const objectBytes = storedObjectByteSize(object);
            if (page.length === limit || page.length > 0 && pageBytes + objectBytes > maxListPageBytes) { more = true; break; }
            page.push(object);
            pageBytes += objectBytes;
          }
          if (more || !batch.more) break;
          const last = batch.items.at(-1);
          if (last === undefined || last.metadata.name === undefined) throw new Error("storage returned an empty list page with more results");
          after = { namespace: last.metadata.namespace ?? "", name: last.metadata.name };
        }
      }
    } catch (error) {
      if (cursor === undefined || !(error instanceof ApiError) || error.reason !== "Gone") throw error;
      const latest = await this.store.currentRevision(signal);
      if (latest === "0") throw error;
      throw new ExpiredListContinuation(this.continuationTokens.encode({ ...cursor, resourceVersion: latest }));
    }
    if (resourceVersion === undefined) throw new Error("storage did not return a list resourceVersion");
    let nextToken = "";
    if (more) {
      const last = page.at(-1);
      if (last === undefined || last.metadata.name === undefined) throw new Error("storage returned an unnamed list item");
      nextToken = this.continuationTokens.encode({
        resource: resource.apiVersion + "/" + resource.plural, namespace: route.namespace, selector: selectorKey,
        resourceVersion, lastNamespace: last.metadata.namespace ?? "", lastName: last.metadata.name,
      });
    }
    const list = {
      apiVersion: resource.apiVersion,
      kind: resource.listKind ?? resource.kind + "List",
      metadata: {
        resourceVersion,
        continue: nextToken,
        ...(nextToken === "" || labels.length > 0 || fields.length > 0 || totalCount === undefined ? {} :
          { remainingItemCount: Math.max(0, totalCount - page.length) }),
      },
      items: selectRequestedVersion ? page : await this.objectsForRequest(page, resource, route.namespace),
    };
    if (json && representation?.kind === undefined && response.req.method !== "HEAD" && list.kind !== "ControllerRevisionList" && list.items.length >= 128) {
      await writeJsonList(response, list);
      return;
    }
    sendJson(response, 200, list);
  }

  private async streamWatch(
    request: IncomingMessage,
    response: ServerResponse,
    url: URL,
    route: ParsedRoute,
    resource: ResourceDefinition,
    releaseRequestSeat: () => void,
  ): Promise<void> {
    const labels = parseLabelSelector(url.searchParams.get("labelSelector"));
    const fields = parseFieldSelector(url.searchParams.get("fieldSelector"), resource);
    if (route.legacyWatch === true && route.name !== undefined) {
      fields.push({ key: "metadata.name", operator: "equals", values: [route.name] });
    }
    const selectRequestedVersion = (resource.customResourceDefinition !== undefined || isEventsV1(resource)) &&
      (labels.length > 0 || fields.length > 0);
    const { resourceVersion, sendInitialEvents, allowBookmarks } = listWatchOptions(url.searchParams, true);
    const requestedRevision = resourceVersion === "" ? 0n : parseStorageRevision(resourceVersion);
    const timeoutSecondsValue = parseNonNegativeInteger(url.searchParams.get("timeoutSeconds"), "timeoutSeconds");
    const timeoutSeconds = timeoutSecondsValue === 0 ? undefined : timeoutSecondsValue;
    const includeInitialState = sendInitialEvents === true;
    const podNodeName = isCorePodResource(resource)
      ? fields.find((field) => field.key === "spec.nodeName" && field.operator === "equals")?.values[0]
      : undefined;
    const opening = new AbortController();
    const abortOpening = (): void => opening.abort();
    request.once("aborted", abortOpening);
    response.once("close", abortOpening);
    if (request.aborted || response.destroyed) abortOpening();
    let subscription;
    try {
      subscription = await openWatch(this.store, {
        resource,
        namespace: route.namespace,
        exactName: usesDirectStorage(resource) ? exactNameSelector(fields) : undefined,
        resourceVersion: requestedRevision === 0n ? undefined : resourceVersion,
        includeInitialState,
        allowBookmarks,
        podNodeName,
        // Selecting on the requested version converts the events first, so such a watch works on its own copies.
        sharedEvents: !selectRequestedVersion,
      }, AbortSignal.any([opening.signal, this.definitionWatchAbort.signal]));
    } catch (error) {
      if (this.shuttingDown) throw new ApiError("ServiceUnavailable", "the API server is shutting down");
      throw error;
    } finally {
      request.removeListener("aborted", abortOpening);
      response.removeListener("close", abortOpening);
    }
    if (opening.signal.aborted || request.aborted || response.destroyed) {
      subscription.close();
      return;
    }
    if (this.shuttingDown) {
      subscription.close();
      throw new ApiError("ServiceUnavailable", "the API server is shutting down");
    }
    const exactPodNodeName = resource.plural === "pods"
      ? exactFieldSelectorValue(url.searchParams.get("fieldSelector"), "spec.nodeName")
      : undefined;
    const unregisterWatch = this.apiPriorityAndFairness.registerWatch(
      resource.group,
      resource.plural,
      route.namespace,
      route.name,
      exactPodNodeName,
    );
    if (sendInitialEvents && requestedRevision > 0n) {
      if (requestedRevision > BigInt(subscription.resourceVersion)) {
        subscription.close();
        unregisterWatch();
        throw tooLargeResourceVersion(requestedRevision, BigInt(subscription.resourceVersion));
      }
    }
    const representation = responseRepresentations.get(response);
    const table = tableRepresentations.get(response);
    let sentTableHeaders = false;
    const protobufWatch = representation !== undefined ? representation.format === "protobuf" :
      resource.customResourceDefinition === undefined && prefersKubernetesProtobuf(request.headers.accept, true) &&
      supportsKubernetesProtobuf(resource.apiVersion, resource.kind);
    const watchChunk = (type: string, object: unknown): string | Buffer => {
      if (representation?.kind === "Table" && table !== undefined && type !== "ERROR") {
        object = tableResponse(object, table.resource, representation, table.includeObject, sentTableHeaders);
        sentTableHeaders = true;
      } else if (representation !== undefined && type !== "ERROR") object = projectPartialMetadata(object, representation);
      if (!protobufWatch) {
        object = normalizeKubernetesJsonTimes(object);
        return (isRecord(object) && object.kind === "ControllerRevision"
        ? canonicalJson({ type, object }) : JSON.stringify({ type, object })) + "\n";
      }
      const frame = encodeKubernetesProtobufWatchEvent(type, object);
      if (frame === undefined) throw new Error("watch object has no Kubernetes Protobuf schema");
      return frame;
    };
    try {
      response.statusCode = 200;
      response.setHeader("content-type", protobufWatch ? "application/vnd.kubernetes.protobuf;stream=watch" :
        "application/json;stream=watch; charset=utf-8");
      response.setHeader("cache-control", "no-cache, private");
      response.setHeader("transfer-encoding", "chunked");
      response.flushHeaders();
      recordAuditResponseStarted(response);
    } catch (error) {
      subscription.close();
      unregisterWatch();
      throw error;
    }

    let closed = false;
    const watchAbort = new AbortController();
    const close = (): void => {
      if (closed) return;
      closed = true;
      watchAbort.abort();
      subscription.close();
      unregisterWatch();
      this.activeWatchClosers.delete(close);
    };
    this.activeWatchClosers.add(close);
    response.once("close", close);
    request.once("aborted", close);
    const timeout = timeoutSeconds === undefined
      ? undefined
      : setTimeout(() => {
        close();
        if (!response.writableEnded) response.end();
      }, timeoutSeconds * 1000);

    const sendEvents = async (changes: StoreChange[]): Promise<void> => {
      let candidates = changes;
      if (selectRequestedVersion && changes.length > 0) {
        const values = changes.flatMap((change) => change.previous === undefined ? [change.object] : [change.object, change.previous]);
        const converted = await this.objectsForRequest(values, resource, route.namespace);
        let index = 0;
        candidates = changes.map((change) => {
          const object = converted[index++]!;
          const previous = change.previous === undefined ? undefined : converted[index++]!;
          return { ...change, object, ...(previous === undefined ? {} : { previous }) };
        });
      }
      const events = candidates
        .map((change) => watchEventFor(change, labels, fields))
        .filter((event): event is { type: string; object: KubernetesObject } => event !== undefined);
      if (events.length === 0 || response.writableEnded) return;
      const objects = selectRequestedVersion ? events.map((event) => event.object)
        : await this.objectsForRequest(events.map((event) => event.object), resource, route.namespace);
      for (const [index, event] of events.entries()) {
        const object = objects[index];
        if (object !== undefined && !await writeWatchChunk(response, watchChunk(event.type, object), watchAbort.signal)) break;
      }
    };
    // A table starts with its columns once per watch, so its events cannot be shared.
    const sharesEncodings = !selectRequestedVersion && representation?.kind !== "Table";
    const converts = resource.storageVersion !== undefined || isCoreEvent(resource) || builtinStorageVersion(resource) !== undefined;
    const format = JSON.stringify([protobufWatch, representation]);
    const sendLiveEvent = async (change: StoreChange): Promise<void> => {
      const event = sharesEncodings ? watchEventFor(change, labels, fields) : undefined;
      // An object that leaves the selection is sent as this watch last knew it.
      if (!sharesEncodings || event !== undefined && event.object !== change.object) return sendEvents([change]);
      if (event === undefined || response.writableEnded) return;
      const chunk = await this.watchEncodings.get(event.object, resource, event.type + format, async () => {
        const own = converts ? structuredClone(event.object) : event.object;
        const [object] = await this.objectsForRequest([own], resource, route.namespace);
        return Buffer.from(watchChunk(event.type, object));
      });
      await writeWatchChunk(response, chunk, watchAbort.signal);
    };
    const writeInitialWatchEvents = async (): Promise<void> => {
      const initial: Array<StoreChange | undefined> = subscription.initial;
      subscription.initial = [];
      try {
        for (let start = 0; start < initial.length && !closed && !response.writableEnded; start += watchInitialBatchSize) {
          const end = Math.min(start + watchInitialBatchSize, initial.length);
          const batch: StoreChange[] = [];
          for (let index = start; index < end; index++) {
            const change = initial[index];
            if (change !== undefined) batch.push(change);
            initial[index] = undefined;
          }
          await sendEvents(batch);
        }
      } finally {
        initial.length = 0;
      }
    };
    const sendBookmark = async (revision: string, initial = false): Promise<void> => {
      const bookmark: KubernetesObject = {
        apiVersion: resource.apiVersion,
        kind: resource.kind,
        metadata: {
          resourceVersion: revision,
          ...(initial ? { annotations: { "k8s.io/initial-events-end": "true" } } : {}),
        },
      };
      await writeWatchChunk(response, watchChunk("BOOKMARK", bookmark), watchAbort.signal);
    };
    try {
      await writeInitialWatchEvents();
      if (sendInitialEvents && allowBookmarks) await sendBookmark(subscription.resourceVersion, true);
      releaseRequestSeat();
      for await (const change of subscription.events) {
        if (closed || response.writableEnded) break;
        if (change.type === "BOOKMARK") {
          if (allowBookmarks) await sendBookmark(change.revision);
          continue;
        }
        await sendLiveEvent(change);
      }
    } catch (error) {
      if (!response.writableEnded && !response.destroyed) {
        const status = error instanceof ApiError
          ? error.toStatus()
          : new ApiError("InternalError", "the watch stream ended unexpectedly").toStatus();
        response.write(watchChunk("ERROR", status));
      }
    } finally {
      if (timeout !== undefined) clearTimeout(timeout);
      close();
      if (!response.writableEnded && !response.destroyed) response.end();
    }
  }

  private async deleteObject(
    request: IncomingMessage,
    response: ServerResponse,
    route: ParsedRoute,
    resource: ResourceDefinition,
    options: Record<string, unknown>,
    dryRun: boolean,
    user: UserInfo,
    admissionWarnings: string[],
  ): Promise<void> {
    const name = route.name;
    if (name === undefined) throw new ApiError("BadRequest", "object name is required for delete");
    const current = await this.store.get(resource, route.namespace, name);
    if (current === undefined) throw notFound(resource.kind, name, route.namespace);
    const result = await this.deleteAdmittedObject(
      request, route, resource, current, options, deletionPropagationPolicy(options), dryRun, user, admissionWarnings,
    );
    sendJson(
      response,
      result.pending && options.orphanDependents === false ? 202 : 200,
      result.pending || returnsDeletedObject(resource)
        ? await this.objectForRequest(result.object, resource, route.namespace)
        : deletedStatus(resource, result.object),
      warningHeaders([], admissionWarnings),
    );
  }

  private async deleteAdmittedObject(
    request: IncomingMessage,
    route: ParsedRoute,
    resource: ResourceDefinition,
    initial: KubernetesObject,
    options: unknown,
    requestedPolicy: DeletionPropagationPolicy | undefined,
    dryRun: boolean,
    user: UserInfo,
    admissionWarnings: string[],
  ): Promise<{ pending: boolean; object: KubernetesObject }> {
    const name = route.name;
    if (name === undefined) throw new ApiError("BadRequest", "object name is required for delete");
    rejectProtectedNamespaceDeletion(resource, name);
    if (resource.group === "flowcontrol.apiserver.k8s.io" && isMandatoryFlowControlObject(resource.kind, name)) {
      throw new ApiError("Forbidden", `the mandatory ${resource.kind} ${name} cannot be deleted`, { name, kind: resource.kind });
    }
    let current = initial;
    for (let attempt = 0; ; attempt += 1) {
      validateDeletePreconditions(options, current);
      const oldObject = await this.objectForRequest(current, resource, route.namespace);
      await this.authorizer.nodeRestriction.write(user, resource, oldObject, current, undefined, "delete");
      await this.runValidatingAdmissionPolicies(
        request, resource, route, "DELETE", undefined, oldObject, user, dryRun, options, admissionWarnings,
      );
      await this.runAdmissionWebhooks(
        "validatingwebhookconfigurations", resource, route, "DELETE", undefined, oldObject,
        user, dryRun, options, admissionWarnings,
      );
      try {
        return await this.requestStoredDeletion(resource, route.namespace, name, current, options, requestedPolicy, dryRun);
      } catch (error) {
        if (!(error instanceof ApiError) || error.reason !== "Conflict" || attempt >= 15) throw error;
        const latest = await this.store.get(resource, route.namespace, name);
        if (latest === undefined) throw notFound(resource.kind, name, route.namespace);
        if (latest.metadata.resourceVersion === current.metadata.resourceVersion) throw error;
        current = latest;
      }
    }
  }

  private async consumeDisruptionBudget(
    resource: ResourceDefinition,
    namespace: string,
    budgetName: string,
    podName: string,
    dryRun: boolean,
  ): Promise<void> {
    for (let attempt = 0; attempt < 5; attempt++) {
      const current = await this.store.get(resource, namespace, budgetName);
      if (current === undefined) throw notFound("PodDisruptionBudget", budgetName, namespace);
      const status = isRecord(current.status) ? current.status : {};
      const generation = typeof current.metadata.generation === "number" ? current.metadata.generation : 1;
      checkBudgetAllowsEviction(budgetName, generation, status);
      if (dryRun) return;
      const remaining = (status.disruptionsAllowed as number) - 1;
      const updated = structuredClone(current);
      updated.status = disruptionCondition({
        ...status,
        disruptionsAllowed: remaining,
        disruptedPods: { ...(isRecord(status.disruptedPods) ? status.disruptedPods : {}), [podName]: new Date().toISOString() },
      }, remaining, generation);
      try {
        await this.store.update(resource, updated, current.metadata.resourceVersion);
        return;
      } catch (error) {
        if (!(error instanceof ApiError) || error.reason !== "Conflict") throw error;
      }
    }
    throw budgetBeingProcessed(budgetName);
  }

  private async deleteCollection(
    request: IncomingMessage,
    response: ServerResponse,
    url: URL,
    route: ParsedRoute,
    resource: ResourceDefinition,
    options: Record<string, unknown>,
    dryRun: boolean,
    user: UserInfo,
    admissionWarnings: string[],
  ): Promise<void> {
    const requestedPolicy = deletionPropagationPolicy(options);
    const labels = parseLabelSelector(url.searchParams.get("labelSelector"));
    const fields = parseFieldSelector(url.searchParams.get("fieldSelector"), resource);
    const listed = await listCurrent(this.store, resource, route.namespace);
    const items = listed.items;
    const candidates = (resource.customResourceDefinition !== undefined || isEventsV1(resource)) && (labels.length > 0 || fields.length > 0)
      ? await this.objectsForRequest(items, resource, route.namespace) : items;
    const selectedItems = items.filter((_, index) => selected(candidates[index]!, labels, fields));
    for (const item of selectedItems) {
      const name = item.metadata.name;
      if (name === undefined) continue;
      const namespace = resource.namespaced
        ? (typeof item.metadata.namespace === "string" ? item.metadata.namespace : route.namespace)
        : undefined;
      const itemRoute = { ...route, name, ...(namespace === undefined ? {} : { namespace }) };
      try {
        await this.deleteAdmittedObject(request, itemRoute, resource, item, options, requestedPolicy, dryRun, user, admissionWarnings);
      } catch (error) {
        if (error instanceof ApiError && error.reason === "NotFound") continue;
        throw error;
      }
    }
    const deleted = await this.objectsForRequest(selectedItems, resource, route.namespace);
    sendJson(response, 200, {
      apiVersion: resource.apiVersion,
      kind: resource.listKind ?? resource.kind + "List",
      metadata: { resourceVersion: listed.revision, continue: "" },
      items: deleted,
    }, warningHeaders([], admissionWarnings));
  }

  async updateObjectFromGarbageCollector(resource: ResourceDefinition, object: KubernetesObject): Promise<void> {
    const name = object.metadata.name;
    if (typeof name !== "string") return;
    const namespace = resource.namespaced ? object.metadata.namespace : undefined;
    const current = await this.store.get(resource, namespace, name);
    if (current === undefined || current.metadata.uid !== object.metadata.uid) return;
    if (
      object.metadata.resourceVersion !== undefined &&
      object.metadata.resourceVersion !== current.metadata.resourceVersion
    ) return;
    const updated = structuredClone(object);
    updated.metadata.resourceVersion = current.metadata.resourceVersion;
    if (current.metadata.deletionTimestamp !== undefined && !deletionIsBlocked(resource, updated)) {
      if (this.podDeletionGraceIsActive(resource, current)) {
        const stored = await this.store.update(resource, updated, current.metadata.resourceVersion);
        this.schedulePodDeletion(stored);
        return;
      }
      await this.deleteStoredObject(resource, namespace, name, current);
      return;
    }
    await this.store.update(resource, updated, current.metadata.resourceVersion);
  }

  storageMigrationPage(resource: ResourceDefinition, options: StoreListPageOptions): Promise<StoreListPage> {
    return this.backingStore.listPage(resource, undefined, options);
  }

  async rewriteObjectForStorageMigration(resource: ResourceDefinition, object: KubernetesObject): Promise<void> {
    const name = object.metadata.name;
    const namespace = resource.namespaced ? object.metadata.namespace : undefined;
    if (typeof name !== "string" || typeof object.metadata.resourceVersion !== "string") return;
    const request = new IncomingMessage(new Socket());
    request.method = "PATCH";
    request.url = "/storage-migration?fieldManager=storage-version-migrator";
    request.headers["content-type"] = "application/merge-patch+json";
    try {
      const converted = await this.objectForRequest(object, resource, namespace);
      await this.updateObject(request, converted, resource, {
        resource, group: resource.group, version: resource.version, namespace, name,
      }, false, false, true, {
        username: "system:controller:storage-version-migrator", groups: ["system:masters", "system:authenticated"],
      }, "Ignore", [], []);
    } finally {
      request.destroy();
    }
  }

  private async nominatePreemptor(
    resource: ResourceDefinition, preemptor: KubernetesObject, nodeName: string,
  ): Promise<KubernetesObject> {
    const status = isRecord(preemptor.status) ? preemptor.status : {};
    const current = status.nominatedNodeName === nodeName ? preemptor : await this.store.update(resource, {
      ...structuredClone(preemptor), status: { ...status, nominatedNodeName: nodeName },
    }, preemptor.metadata.resourceVersion);
    const allPods = await this.store.list(resource);
    for (const candidate of allPods.items) {
      const namespace = candidate.metadata.namespace, name = candidate.metadata.name;
      const candidateStatus = isRecord(candidate.status) ? candidate.status : {};
      if (typeof namespace !== "string" || typeof name !== "string" ||
        namespace === current.metadata.namespace && name === current.metadata.name ||
        candidateStatus.nominatedNodeName !== nodeName || podPriority(candidate) >= podPriority(current)) continue;
      const latest = await this.store.get(resource, namespace, name);
      if (latest === undefined || latest.metadata.uid !== candidate.metadata.uid) continue;
      const latestStatus = isRecord(latest.status) ? latest.status : {};
      if (latestStatus.nominatedNodeName !== nodeName || podPriority(latest) >= podPriority(current)) continue;
      const nextStatus = { ...latestStatus };
      delete nextStatus.nominatedNodeName;
      try {
        await this.store.update(resource, { ...structuredClone(latest), status: nextStatus }, latest.metadata.resourceVersion);
      } catch (error) {
        if (error instanceof ApiError && error.reason === "Conflict") continue;
        throw error;
      }
    }
    return current;
  }

  async preemptPods(
    preemptor: KubernetesObject,
    nodeName: string,
    victims: KubernetesObject[],
  ): Promise<void> {
    const resource = this.registry.getByPlural("pods", "", "v1");
    const preemptorName = preemptor.metadata.name;
    const preemptorNamespace = preemptor.metadata.namespace;
    if (resource === undefined || typeof preemptorName !== "string" || typeof preemptorNamespace !== "string") return;

    const currentPreemptor = await this.store.get(resource, preemptorNamespace, preemptorName);
    if (currentPreemptor === undefined || currentPreemptor.metadata.uid !== preemptor.metadata.uid ||
        currentPreemptor.metadata.deletionTimestamp !== undefined || currentPreemptor.spec?.preemptionPolicy === "Never" ||
        typeof (isRecord(currentPreemptor.spec) ? currentPreemptor.spec.nodeName : undefined) === "string") return;
    await this.nominatePreemptor(resource, currentPreemptor, nodeName);

    for (const victim of victims) {
      const namespace = victim.metadata.namespace;
      const name = victim.metadata.name;
      if (typeof namespace !== "string" || typeof name !== "string") continue;
      const current = await this.store.get(resource, namespace, name);
      if (current === undefined || current.metadata.uid !== victim.metadata.uid ||
          current.metadata.deletionTimestamp !== undefined ||
          (isRecord(current.spec) ? current.spec.nodeName : undefined) !== nodeName ||
          podPriority(current) >= podPriority(currentPreemptor)) continue;

      const schedulerName = isRecord(currentPreemptor.spec) && typeof currentPreemptor.spec.schedulerName === "string"
        ? currentPreemptor.spec.schedulerName : "default-scheduler";
      await this.markPreemptedPod(resource, current, schedulerName + ": preempting to accommodate a higher priority Pod");
    }
  }

  async evictPodForTaint(pod: KubernetesObject, node: KubernetesObject): Promise<boolean> {
    const pods = this.registry.getByPlural("pods"), nodes = this.registry.getByPlural("nodes");
    const namespace = pod.metadata.namespace, name = pod.metadata.name, nodeName = node.metadata.name;
    if (!pods || !nodes || !namespace || !name || !nodeName) return false;
    const [current, currentNode] = await Promise.all([
      this.store.get(pods, namespace, name), this.store.get(nodes, undefined, nodeName),
    ]);
    if (!current || !currentNode || current.metadata.uid !== pod.metadata.uid ||
      current.metadata.resourceVersion !== pod.metadata.resourceVersion ||
      currentNode.metadata.uid !== node.metadata.uid ||
      !isDeepStrictEqual(currentNode.spec?.taints, node.spec?.taints) || current.metadata.deletionTimestamp) return false;
    const status = isRecord(current.status) ? current.status : {};
    const conditions = Array.isArray(status.conditions) ? status.conditions.filter(isRecord) : [];
    const condition = {
      type: "DisruptionTarget", status: "True", reason: "DeletionByTaintManager",
      message: "Taint manager: deleting due to NoExecute taint", lastTransitionTime: new Date().toISOString(),
      ...(typeof current.metadata.generation === "number" ? { observedGeneration: current.metadata.generation } : {}),
    };
    const index = conditions.findIndex((item) => item.type === "DisruptionTarget");
    if (index < 0) conditions.push(condition);
    else conditions[index] = condition;
    await this.admitControllerDelete(pods, current);
    const updated = await this.store.update(pods, { ...current, status: { ...status, conditions } }, current.metadata.resourceVersion);
    await this.requestStoredDeletion(pods, namespace, name, updated, undefined, undefined, false);
    return true;
  }

  private async markPreemptedPod(resource: ResourceDefinition, current: KubernetesObject, message: string): Promise<void> {
    const namespace = current.metadata.namespace, name = current.metadata.name;
    if (namespace === undefined || name === undefined) return;
    const status = isRecord(current.status) ? current.status : {};
    const conditions = Array.isArray(status.conditions) ? status.conditions.filter(isRecord) : [];
    const condition = {
      type: "DisruptionTarget", status: "True", reason: "PreemptionByScheduler", message,
      lastTransitionTime: new Date().toISOString(),
      ...(typeof current.metadata.generation === "number" ? { observedGeneration: current.metadata.generation } : {}),
    };
    const index = conditions.findIndex((item) => item.type === "DisruptionTarget");
    if (index < 0) conditions.push(condition);
    else conditions[index] = condition;
    await this.admitControllerDelete(resource, current);
    const updated = await this.store.update(resource, {
      ...structuredClone(current), status: { ...status, conditions },
    }, current.metadata.resourceVersion);
    await this.requestStoredDeletion(resource, namespace, name, updated, undefined, undefined, false);
  }

  async preemptResizePods(preemptor: KubernetesObject, nodeName: string, victims: KubernetesObject[]): Promise<void> {
    if (this.resizePreemption) await this.preemptWorkloadPods(preemptor, victims, nodeName, true);
  }

  async preemptWorkloadPods(
    preemptor: KubernetesObject, victims: KubernetesObject[], nodeName?: string, deferredResize = false,
  ): Promise<void> {
    const pods = this.registry.getByPlural("pods", "", "v1");
    const groups = this.registry.getByPlural("podgroups", "scheduling.k8s.io", "v1beta1");
    if (pods === undefined || groups === undefined && !deferredResize) return;
    const composites = this.registry.getByPlural("compositepodgroups", "scheduling.k8s.io", "v1alpha3");
    const isGroup = preemptor.kind !== "Pod";
    const preemptorResource = preemptor.kind === "CompositePodGroup" ? composites : isGroup ? groups : pods;
    if (preemptorResource === undefined) return;
    const name = preemptor.metadata.name, namespace = preemptor.metadata.namespace;
    if (name === undefined || namespace === undefined) return;
    const current = await this.store.get(preemptorResource, namespace, name);
    if (current === undefined || current.metadata.uid !== preemptor.metadata.uid ||
      current.metadata.deletionTimestamp !== undefined ||
      (!isGroup || this.podGroupPreemptionPolicy) && current.spec?.preemptionPolicy === "Never" ||
      !deferredResize && !isGroup && typeof current.spec?.nodeName === "string") return;
    if (deferredResize) {
      const nodes = this.registry.getByPlural("nodes", "", "v1");
      if (!this.resizePreemption || isGroup || nodeName === undefined || current.spec?.nodeName !== nodeName ||
        !podResizeDeferred(current) || nodes === undefined) return;
      const node = await this.store.get(nodes, undefined, nodeName);
      if (node === undefined || nodeDisablesResizePreemption(node)) return;
    }
    const allGroups = new Map((groups === undefined ? [] : (await this.store.list(groups)).items).flatMap((group) => {
      const key = workloadGroupKey(group);
      return key === undefined ? [] : [[key, group] as const];
    }));
    const allComposites = new Map((composites === undefined ? [] : (await this.store.list(composites)).items).flatMap((group) => {
      const key = workloadGroupKey(group);
      return key === undefined ? [] : [[key, group] as const];
    }));
    const allPods = (await this.store.list(pods)).items;
    const currentPriority = podPriority(current);
    const victimIds = new Set(victims.map((pod) => pod.metadata.uid));
    const blockedGroups = new Set<string>();
    const unitKey = (group: KubernetesObject): string => group.kind + "/" + workloadGroupKey(group);
    const resizeUnits = new Set(victims.flatMap((victim) => {
      if (victim.spec?.nodeName !== nodeName) return [];
      const group = allGroups.get(podGroupKey(victim) ?? "");
      const all = group === undefined ? undefined : workloadDisruptionUnit(group, allComposites)?.all;
      return all === undefined ? [] : [unitKey(all)];
    }));
    for (const victim of victims) {
      const key = podGroupKey(victim);
      if (key === undefined) continue;
      const group = allGroups.get(key);
      const all = group === undefined ? undefined : workloadDisruptionUnit(group, allComposites)?.all;
      if (all === undefined) continue;
      if (allPods.some((pod) => {
        const member = allGroups.get(podGroupKey(pod) ?? "");
        const unit = member === undefined ? undefined : workloadDisruptionUnit(member, allComposites)?.all;
        return unit !== undefined && unitKey(unit) === unitKey(all) && typeof pod.spec?.nodeName === "string" &&
        pod.metadata.deletionTimestamp === undefined && !["Succeeded", "Failed"].includes(String(pod.status?.phase)) &&
        !victimIds.has(pod.metadata.uid);
      })) blockedGroups.add(unitKey(all));
    }
    if (!deferredResize && !isGroup && nodeName !== undefined) await this.nominatePreemptor(pods, current, nodeName);
    const disruptedGroups = new Map<string, KubernetesObject>();
    for (const victim of victims) {
      const victimName = victim.metadata.name, victimNamespace = victim.metadata.namespace;
      if (victimName === undefined || victimNamespace === undefined) continue;
      const key = podGroupKey(victim);
      const group = key === undefined ? undefined : allGroups.get(key);
      const hierarchy = group === undefined ? undefined : workloadDisruptionUnit(group, allComposites);
      if (group !== undefined && hierarchy === undefined || hierarchy?.all !== undefined && blockedGroups.has(unitKey(hierarchy.all))) continue;
      const latest = await this.store.get(pods, victimNamespace, victimName);
      if (latest === undefined || latest.metadata.uid !== victim.metadata.uid || latest.metadata.deletionTimestamp !== undefined ||
        typeof latest.spec?.nodeName !== "string" || podGroupKey(latest) !== key) continue;
      if (deferredResize && latest.spec.nodeName !== nodeName &&
        (hierarchy?.all === undefined || !resizeUnits.has(unitKey(hierarchy.all)))) continue;
      if (podPriority(hierarchy?.root ?? latest) >= currentPriority) continue;
      const message = deferredResize ? `Preempted by pod ${namespace}/${name} on node ${nodeName}` :
        "Preempting to accommodate a higher priority workload";
      await this.markPreemptedPod(pods, latest, message);
      if (hierarchy?.all !== undefined) disruptedGroups.set(unitKey(hierarchy.all), hierarchy.all);
    }
    for (const group of disruptedGroups.values()) {
      const resource = group.kind === "CompositePodGroup" ? composites : groups;
      if (resource === undefined || group.metadata.name === undefined) continue;
      const latest = await this.store.get(resource, group.metadata.namespace, group.metadata.name);
      if (latest === undefined || latest.metadata.uid !== group.metadata.uid) continue;
      const conditions = Array.isArray(latest.status?.conditions) ? latest.status.conditions.filter(isRecord) : [];
      if (conditions.some((condition) => condition.type === "DisruptionTarget" && condition.status === "True")) continue;
      await this.store.update(resource, { ...structuredClone(latest), status: { ...latest.status, conditions: [
        ...conditions.filter((condition) => condition.type !== "DisruptionTarget"),
        { type: "DisruptionTarget", status: "True", reason: "PreemptionByScheduler",
          message: "Preempting to accommodate a higher priority workload", lastTransitionTime: new Date().toISOString(),
          ...(typeof latest.metadata.generation === "number" ? { observedGeneration: latest.metadata.generation } : {}) },
      ] } }, latest.metadata.resourceVersion);
    }
  }

  async forceDeletePodFromController(resource: ResourceDefinition, candidate: KubernetesObject): Promise<void> {
    const name = candidate.metadata.name, namespace = candidate.metadata.namespace;
    if (resource.group !== "" || resource.kind !== "Pod" || name === undefined || namespace === undefined) return;
    const current = await this.store.get(resource, namespace, name);
    if (current === undefined || current.metadata.uid !== candidate.metadata.uid ||
      current.metadata.resourceVersion !== candidate.metadata.resourceVersion) return;
    await this.admitControllerDelete(resource, current);
    await this.requestStoredDeletion(resource, namespace, name, current, {
      gracePeriodSeconds: 0,
      preconditions: { uid: candidate.metadata.uid, resourceVersion: candidate.metadata.resourceVersion },
    }, undefined, false);
  }

  async deleteObjectFromGarbageCollector(
    resource: ResourceDefinition,
    candidate: KubernetesObject,
    requestedPolicy: DeletionPropagationPolicy,
    requireResourceVersion = false,
  ): Promise<void> {
    const name = candidate.metadata.name;
    if (typeof name !== "string") return;
    const namespace = resource.namespaced ? candidate.metadata.namespace : undefined;
    const current = await this.store.get(resource, namespace, name);
    if (current === undefined || current.metadata.uid !== candidate.metadata.uid ||
        requireResourceVersion && current.metadata.resourceVersion !== candidate.metadata.resourceVersion) return;
    if (!isDeepStrictEqual(current.metadata.ownerReferences ?? [], candidate.metadata.ownerReferences ?? [])) return;
    if (current.metadata.deletionTimestamp !== undefined) {
      if (!deletionIsBlocked(resource, current)) {
        if (this.podDeletionGraceIsActive(resource, current)) this.schedulePodDeletion(current);
        else await this.deleteStoredObject(resource, namespace, name, current);
      }
      return;
    }
    await this.admitControllerDelete(resource, current);
    if (resource.kind === "Pod" || resource.kind === "CustomResourceDefinition") {
      await this.requestStoredDeletion(resource, namespace, name, current, {}, requestedPolicy, false);
      return;
    }
    const nextFinalizers = deletionFinalizers(current, requestedPolicy, false);
    const deleting = structuredClone(current);
    if (nextFinalizers.length === 0) delete deleting.metadata.finalizers;
    else deleting.metadata.finalizers = nextFinalizers;
    if (nextFinalizers.length > 0 || deletionIsBlocked(resource, deleting)) {
      if (resource.kind === "Namespace") {
        const status = isRecord(deleting.status) ? deleting.status : {};
        deleting.status = { ...status, phase: "Terminating" };
      }
      deleting.metadata.deletionTimestamp = new Date().toISOString();
      deleting.metadata.deletionGracePeriodSeconds = 0;
      await this.store.update(resource, deleting, current.metadata.resourceVersion);
      return;
    }
    await this.deleteStoredObject(resource, namespace, name, current);
  }

  private async resumePodDeletions(): Promise<void> {
    const resource = this.registry.getByPlural("pods", "", "v1");
    if (resource === undefined) return;
    const pods = await this.store.list(resource);
    for (const pod of pods.items) {
      if (pod.metadata.deletionTimestamp !== undefined) this.schedulePodDeletion(pod);
    }
  }

  private clearPodDeletionTimers(): void {
    for (const timer of this.podDeletionTimers.values()) clearTimeout(timer);
    this.podDeletionTimers.clear();
    for (const planned of this.terminatingDefinitions.values()) clearTimeout(planned?.timer);
  }

  private podDeletionTimerKey(pod: KubernetesObject): string | undefined {
    const namespace = pod.metadata.namespace;
    const name = pod.metadata.name;
    const uid = pod.metadata.uid;
    return typeof namespace === "string" && typeof name === "string" && typeof uid === "string"
      ? `${namespace}/${name}/${uid}`
      : undefined;
  }

  private podDeletionDeadline(pod: KubernetesObject): number {
    const deadline = typeof pod.metadata.deletionTimestamp === "string"
      ? Date.parse(pod.metadata.deletionTimestamp)
      : Number.NaN;
    return Number.isFinite(deadline) ? deadline : Date.now();
  }

  private podDeletionGraceIsActive(resource: ResourceDefinition, pod: KubernetesObject): boolean {
    return resource.kind === "Pod" && pod.metadata.deletionTimestamp !== undefined &&
      this.podDeletionDeadline(pod) > Date.now();
  }

  private schedulePodDeletion(pod: KubernetesObject, retryDelayMs = 0): void {
    if (this.shuttingDown || pod.metadata.deletionTimestamp === undefined) return;
    const key = this.podDeletionTimerKey(pod);
    const namespace = pod.metadata.namespace;
    const name = pod.metadata.name;
    const uid = pod.metadata.uid;
    const deletionTimestamp = pod.metadata.deletionTimestamp;
    if (key === undefined || typeof namespace !== "string" || typeof name !== "string" ||
        typeof uid !== "string" || typeof deletionTimestamp !== "string") return;
    const previous = this.podDeletionTimers.get(key);
    if (previous !== undefined) clearTimeout(previous);
    const delay = Math.max(retryDelayMs, Math.min(2_147_483_647, Math.max(0, this.podDeletionDeadline(pod) - Date.now())));
    const timer = setTimeout(() => {
      if (this.podDeletionTimers.get(key) !== timer) return;
      this.podDeletionTimers.delete(key);
      void this.finishPodDeletion(namespace, name, uid, deletionTimestamp).catch((error: unknown) => {
        if (this.shuttingDown) return;
        console.error("graceful Pod deletion could not be completed", error);
        this.schedulePodDeletion(pod, 1_000);
      });
    }, delay);
    this.podDeletionTimers.set(key, timer);
  }

  private async finishPodDeletion(
    namespace: string,
    name: string,
    uid: string,
    deletionTimestamp: string,
  ): Promise<void> {
    if (this.shuttingDown) return;
    const resource = this.registry.getByPlural("pods", "", "v1");
    if (resource === undefined) return;
    const current = await this.store.get(resource, namespace, name);
    if (current === undefined || current.metadata.uid !== uid ||
        current.metadata.deletionTimestamp !== deletionTimestamp) return;
    if (this.podDeletionDeadline(current) > Date.now()) {
      this.schedulePodDeletion(current);
      return;
    }
    if (deletionIsBlocked(resource, current)) return;
    try {
      await this.deleteStoredObject(resource, namespace, name, current);
    } catch (error) {
      if (this.shuttingDown) return;
      if (error instanceof ApiError && error.reason === "NotFound") return;
      console.error("graceful Pod deletion could not be completed", error);
      this.schedulePodDeletion(current, 1_000);
    }
  }

  private async requestStoredDeletion(
    resource: ResourceDefinition,
    namespace: string | undefined,
    name: string,
    current: KubernetesObject,
    options: unknown,
    requestedPolicy: DeletionPropagationPolicy | undefined,
    dryRun: boolean,
  ): Promise<{ pending: boolean; object: KubernetesObject }> {
    validateDeletePreconditions(options, current);
    const deleting = structuredClone(current);
    const gracefulDeletionPending = current.metadata.deletionTimestamp !== undefined && (current.metadata.deletionGracePeriodSeconds ?? 0) > 0;
    if (!gracefulDeletionPending) {
      const nextFinalizers = deletionFinalizers(current, requestedPolicy, orphansDependentsByDefault(resource));
      if (nextFinalizers.length === 0) delete deleting.metadata.finalizers;
      else deleting.metadata.finalizers = nextFinalizers;
    }
    deleting.metadata.deletionTimestamp ??= new Date().toISOString();
    if (resource.kind === "Namespace") {
      const status = isRecord(deleting.status) ? deleting.status : {};
      deleting.status = { ...status, phase: "Terminating" };
    }
    const isDefinition = resource.kind === "CustomResourceDefinition" && resource.group === "apiextensions.k8s.io";
    if (isDefinition && current.metadata.deletionTimestamp === undefined) {
      deleting.metadata.finalizers = structuredClone(current.metadata.finalizers);
      markDefinitionTerminating(deleting);
    }
    const requestedGracePeriod = deletionGracePeriod(options);
    // Only Pods stop gracefully. Namespaces and definitions never record a grace period, and other objects record zero while finalizers run.
    let gracePeriod = resource.kind === "Namespace" || isDefinition ? undefined : 0;
    if (resource.kind === "Pod") {
      const podSpec = isRecord(current.spec) ? current.spec : {};
      if (current.metadata.deletionTimestamp !== undefined) {
        const currentGracePeriod = current.metadata.deletionGracePeriodSeconds;
        const existingGracePeriod = typeof currentGracePeriod === "number" && Number.isSafeInteger(currentGracePeriod)
          ? Math.max(0, currentGracePeriod)
          : 0;
        gracePeriod = requestedGracePeriod === undefined
          ? existingGracePeriod
          : Math.min(existingGracePeriod, requestedGracePeriod);
      } else {
        const configuredGracePeriod = podSpec.terminationGracePeriodSeconds;
        const defaultGracePeriod = typeof configuredGracePeriod === "number" &&
            Number.isSafeInteger(configuredGracePeriod) && configuredGracePeriod >= 0
          ? configuredGracePeriod
          : 30;
        gracePeriod = requestedGracePeriod ?? defaultGracePeriod;
      }
      const phase = isRecord(current.status) ? current.status.phase : undefined;
      if (typeof podSpec.nodeName !== "string" || podSpec.nodeName === "" || phase === "Succeeded" || phase === "Failed") {
        gracePeriod = 0;
      }
      const now = Date.now();
      if (current.metadata.deletionTimestamp === undefined) {
        deleting.metadata.deletionTimestamp = new Date(now + (gracePeriod ?? 0) * 1_000).toISOString();
      } else if (gracePeriod !== undefined) {
        const previousGrace = current.metadata.deletionGracePeriodSeconds ?? 0;
        const previousDeadline = Date.parse(current.metadata.deletionTimestamp);
        if (gracePeriod < previousGrace && Number.isFinite(previousDeadline)) {
          const deadline = Math.max(now, previousDeadline - (previousGrace - gracePeriod) * 1_000);
          deleting.metadata.deletionTimestamp = new Date(deadline).toISOString();
          if (deadline === now && gracePeriod > 0) gracePeriod = 1;
        }
      }
    }
    if (gracePeriod !== undefined) deleting.metadata.deletionGracePeriodSeconds = gracePeriod;
    updateResourceGeneration(resource, deleting, current);
    if (deletionIsBlocked(resource, deleting)) {
      const result = dryRun
        ? deleting
        : await this.store.update(resource, deleting, current.metadata.resourceVersion);
      if (!dryRun && resource.kind === "Pod" && gracePeriod !== undefined && gracePeriod > 0) {
        this.schedulePodDeletion(result);
      }
      if (!dryRun && isDefinition) {
        this.serveCustomResourceDefinition(result);
        await this.finalizeCustomResourceDefinition(name);
      }
      return { pending: true, object: result };
    }
    if (resource.kind === "Pod" && gracePeriod !== undefined && gracePeriod > 0) {
      if (dryRun) return { pending: false, object: deleting };
      const result = await this.store.update(resource, deleting, current.metadata.resourceVersion);
      this.schedulePodDeletion(result);
      return { pending: true, object: result };
    }
    if (!dryRun) await this.deleteStoredObject(resource, namespace, name, current);
    return { pending: false, object: resource.kind === "Pod" ? deleting : current };
  }

  async finalizeNamespaceFromController(candidate: KubernetesObject): Promise<void> {
    const name = candidate.metadata.name;
    const uid = candidate.metadata.uid;
    if (typeof name !== "string" || typeof uid !== "string") return;
    const resource = this.registry.getByPlural("namespaces");
    if (resource === undefined) return;
    const current = await this.store.get(resource, undefined, name);
    if (current === undefined || current.metadata.uid !== uid || current.metadata.deletionTimestamp === undefined) return;
    const currentSpec = isRecord(current.spec) ? current.spec : {};
    const currentFinalizers = Array.isArray(currentSpec.finalizers)
      ? currentSpec.finalizers.filter((finalizer): finalizer is string => typeof finalizer === "string")
      : [];
    if (!currentFinalizers.includes(namespaceDeletionFinalizer)) return;
    const updated = structuredClone(current);
    const spec = isRecord(updated.spec) ? updated.spec : {};
    spec.finalizers = currentFinalizers.filter((finalizer) => finalizer !== namespaceDeletionFinalizer);
    updated.spec = spec;
    if (!deletionIsBlocked(resource, updated)) {
      await this.deleteStoredObject(resource, undefined, name, current);
      return;
    }
    await this.store.update(resource, updated, current.metadata.resourceVersion);
  }

  private async deleteStoredObject(
    resource: ResourceDefinition,
    namespace: string | undefined,
    name: string,
    current: KubernetesObject,
  ): Promise<KubernetesObject> {
    if (resource.kind === "CustomResourceDefinition") {
      const deleted = await this.store.delete(resource, namespace, name, current.metadata.resourceVersion);
      this.unregisterCustomResourceDefinition(name);
      this.forgetTerminatingDefinition(name);
      void this.serializeDefinitionWork(() => this.reconsiderDefinitionNames(resource, deleted)).catch((error: unknown) => {
        if (!this.shuttingDown) console.error("CustomResourceDefinition names could not be reassigned", name, error);
      });
      return deleted;
    }
    if (resource.customResourceDefinition !== undefined && this.terminatingDefinitions.has(resource.customResourceDefinition)) {
      const deleted = await this.store.delete(resource, namespace, name, current.metadata.resourceVersion);
      this.scheduleDefinitionFinalization(resource.customResourceDefinition, 0);
      return deleted;
    }
    if (resource.kind === "Service") return this.serviceAllocator.delete(current);
    return this.store.delete(resource, namespace, name, current.metadata.resourceVersion);
  }

  private objectLocation(resource: ResourceDefinition, namespace: string | undefined, name: string): string {
    const groupPrefix = resource.group === ""
      ? "/api/" + resource.version + "/"
      : "/apis/" + resource.group + "/" + resource.version + "/";
    const prefix = namespace === undefined
      ? groupPrefix
      : groupPrefix + "namespaces/" + encodeURIComponent(namespace) + "/";
    return prefix + resource.plural + "/" + encodeURIComponent(name);
  }
}

export async function startApiServer(options: KubeApiServerOptions = {}): Promise<KubeApiServer> {
  const server = new KubeApiServer(options);
  try {
    await server.listen();
    return server;
  } catch (error) {
    await server.close().catch(() => undefined);
    await server.store.close?.().catch(() => undefined);
    throw error;
  }
}
