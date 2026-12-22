import { readFileSync } from "node:fs";
import { clonePlainObject } from "../util/clone.js";
import { builtinDiscoveryNames } from "./builtin-discovery-names.js";
import { isIP } from "node:net";
import { isDeepStrictEqual } from "node:util";
import { parseCronSchedule, validateTimeZone } from "./cron-schedule.js";
import { ApiError, invalid } from "./errors.js";
import { validateClusterTrustBundle } from "./cluster-trust-bundle.js";
import { validatePodCertificateProjections, validatePodCertificateRequest } from "./pod-certificate.js";
import { dropDisabledCertificateProjections } from "./certificate-projections.js";
import { defaultFlowControlObject } from "./flowcontrol-defaults.js";
import { defaultHorizontalPodAutoscaler } from "./hpa-defaults.js";
import { defaultDraRequests } from "./dra-version-conversion.js";
import { validateWorkloadConfiguration } from "./workload-validation.js";
import { buildOpenApiV3Document } from "./openapi-v3.js";
import { clearIndexedOpenApiDefinitions, hasIndexedOpenApiDefinition, indexedOpenApiDefinitions } from "./openapi-schema-index.js";
import { isRecord, type KubernetesObject, type ObjectMeta, type StatusCause } from "./types.js";
import { parseExactResourceQuantity, parseQuantityRatio, parseResourceQuantity } from "../scheduler/quantities.js";
import { compileRE2 } from "../util/re2.js";
import { taintInteger } from "./taint-toleration.js";
import type { EmulationVersion } from "../config/effective-version.js";
import { defaultWorkloadPodSpec, dropDisabledPodProbeProtocols, podProbeProtocolCauses, workloadPodSpec } from "./pod-defaults.js";
import { parsePodDeletionCost, podDeletionCostAnnotation } from "./pod-deletion-cost.js";
import { defaultPodLevelResources, fixedPodLevelDefaults, podLevelDefaultsEnabled, podLevelResourceCauses } from "./pod-level-defaults.js";
import { nodeDeclaredFeatureCauses } from "./node-declared-features.js";
import { podDnsCauses } from "./pod-dns.js";
import { podSysctlCauses } from "./pod-sysctl.js";
import { podSecurityContextCauses } from "./pod-security-context.js";
import { podHostnameCauses } from "./pod-hostnames.js";
import { normalizeClaimDataSources, validateClaimDataSources } from "./pvc-data-source.js";
import { validateVolumeUserFields } from "./volume-user-fields.js";
import { validateProjectedVolumes } from "./projected-volume.js";
import { dropDisabledContainerHandlerFields, validateContainerHandlers } from "./container-handlers.js";
import { validateContainerPortsAndVolumes } from "./container-ports-volumes.js";
import { validateFibreChannelSource } from "./fibre-channel.js";
import { validateFlexVolumeSource } from "./flex-volume.js";
import { gitRepoVolumeWarnings, validateGitRepoVolumeSource } from "./git-repo-volume.js";
import { legacyPersistentVolumeWarnings, legacyPodVolumeWarnings, validateLegacyVolumeSources } from "./legacy-volume-sources.js";
import { validateMigratedVolumeSources } from "./migrated-volume-sources.js";
import { validateVolumeNames, validateVolumeSource } from "./volume-sources.js";
import { customResourceSelectableFields } from "./custom-resource-selectable-fields.js";
import { validQualifiedName, validateDnsSubdomain } from "./validation-names.js";
import { coordinationCauses, validLeaseCandidateName } from "./coordination.js";
import { defaultCustomResource } from "./custom-resource-defaults.js";
import { dropDisabledVolumeBindMountOptions, validateVolumeMountOptions } from "./volume-mount-options.js";
import { dropDisabledEmptyDirModes, validateEmptyDirModes } from "./empty-dir-mode.js";
import { dropDisabledEnvFiles, validateEnvFiles } from "./env-files.js";
import { validateEnvironment } from "./environment-validation.js";
import { dropDisabledProcMount, dropDisabledUserNamespaces, validateUserNamespaces } from "./pod-user-namespaces.js";
import { ipAddressCauses, serviceCIDRCauses } from "./service-cidr.js";
import { defaultIngressClass, ingressCauses, ingressClassCauses, ingressStatusCauses } from "./ingress-validation.js";
import { defaultNetworkPolicy, networkPolicyCauses, networkPolicyWarnings } from "./network-policy-validation.js";
import { rbacCauses } from "./rbac-validation.js";
import { secretTypeCauses } from "./secret-validation.js";
import { metadataCauses } from "./metadata-validation.js";
import { defaultService, prepareServiceStatusConditions, prepareServiceTransition, serviceCauses, serviceStatusCauses, serviceStatusWarnings, serviceWarnings } from "./service-validation.js";

export interface ResourceDefinition {
  apiVersion: string;
  group: string;
  version: string;
  plural: string;
  singularName: string;
  kind: string;
  namespaced: boolean;
  verbs: string[];
  shortNames?: string[];
  subresources?: string[];
  implementedSubresources?: string[];
  schemaName?: string;
  schemaVersion?: EmulationVersion;
  openApiSchema?: Record<string, unknown>;
  storageVersion?: string;
  served?: boolean;
  deprecationWarning?: string;
  customResourceDefinition?: string;
  additionalPrinterColumns?: Record<string, unknown>[];
  customScale?: CustomResourceScalePaths;
  customSelectableFields?: string[];
  generateNameValidation?: "dns-subdomain" | "dns-label" | "cluster-trust-bundle" | "configmap-key" | "path-segment" | "none";
  generateNameStrategy?: "random-suffix" | "identity";
  categories?: string[];
  listKind?: string;
  conversion?: CustomResourceConversionConfiguration;
  validate?: (object: KubernetesObject) => void;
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
  podLevelResourcesFixDefaulting?: boolean;
  podDeletionCost?: boolean;
  statefulSetRecreateStrategy?: boolean;
  maxUnavailableStatefulSet?: boolean;
  hpaGeneration?: boolean;
  coordinatedLeaderElection?: boolean;
  strictIPCIDRValidation?: boolean;
  clusterTrustBundleProjection?: boolean;
  podCertificateRequest?: boolean;
}

export interface CustomResourceConversionConfiguration {
  strategy: "None" | "Webhook";
  webhook?: {
    conversionReviewVersions: string[];
    clientConfig: {
      url?: string;
      caBundle?: string;
      service?: { namespace: string; name: string; path?: string; port?: number };
    };
  };
}

export interface CustomResourceScalePaths {
  specReplicasPath: string;
  statusReplicasPath: string;
  labelSelectorPath?: string;
}

export type FieldValidationMode = "Ignore" | "Warn" | "Strict";

export interface NormalizeObjectOptions {
  previous?: KubernetesObject;
  statusOnly?: boolean;
  deferNetworkingValidation?: boolean;
  deferRbacValidation?: boolean;
  deferServiceValidation?: boolean;
  deferSecretValidation?: boolean;
  deferMetadataValidation?: boolean;
  fieldValidation?: FieldValidationMode;
  warnings?: string[];
  validateSchema?: boolean;
  duplicateFields?: string[];
  allowStatefulSetRecreateStrategy?: boolean;
  preserveStatefulSetMaxUnavailable?: boolean;
}

function validateDnsLabel(value: string): boolean {
  return value.length > 0 && value.length <= 63 && /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(value);
}

function maskTrailingDash(value: string): string {
  return value.length > 1 && value.endsWith("-") ? value.slice(0, -2) + "a" : value;
}

function validateDnsSubdomainPrefix(value: string): boolean {
  return validateDnsSubdomain(maskTrailingDash(value));
}

function validateDnsLabelPrefix(value: string): boolean {
  return validateDnsLabel(maskTrailingDash(value));
}

function objectCauses(object: KubernetesObject): StatusCause[] {
  const causes: StatusCause[] = [];
  const name = object.metadata?.name;
  if (typeof name !== "string" || name.length === 0) {
    if (typeof object.metadata?.generateName === "string" && object.metadata.generateName.length > 0) return causes;
    causes.push({
      reason: "FieldValueRequired",
      message: "name or generateName is required",
      field: "metadata.name",
    });
  } else if (!validateDnsSubdomain(name)) {
    causes.push({
      reason: "FieldValueInvalid",
      message: "must be a valid DNS subdomain name",
      field: "metadata.name",
    });
  }
  return causes;
}

function validatePodAffinityTerm(rawTerm: unknown, field: string, causes: StatusCause[]): void {
  if (!isRecord(rawTerm)) {
    causes.push({ reason: "FieldValueInvalid", message: "must be an object", field });
    return;
  }
  const topologyKey = rawTerm.topologyKey;
  if (typeof topologyKey !== "string" || topologyKey.length === 0) {
    causes.push({ reason: "FieldValueRequired", message: "can not be empty", field: `${field}.topologyKey` });
  } else if (!validQualifiedName(topologyKey)) {
    causes.push({ reason: "FieldValueInvalid", message: "must be a valid label key", field: `${field}.topologyKey` });
  }

  const selector = rawTerm.labelSelector;
  if (selector !== undefined && selector !== null && !isRecord(selector)) {
    causes.push({ reason: "FieldValueInvalid", message: "must be an object", field: `${field}.labelSelector` });
  }
  const namespaceSelector = rawTerm.namespaceSelector;
  if (namespaceSelector !== undefined && namespaceSelector !== null && !isRecord(namespaceSelector)) {
    causes.push({ reason: "FieldValueInvalid", message: "must be an object", field: `${field}.namespaceSelector` });
  }
  const namespaces = rawTerm.namespaces;
  if (namespaces !== undefined && !Array.isArray(namespaces)) {
    causes.push({ reason: "FieldValueInvalid", message: "must be an array of namespace names", field: `${field}.namespaces` });
  } else if (Array.isArray(namespaces)) {
    namespaces.forEach((namespace, index) => {
      if (typeof namespace !== "string" || namespace.length > 63 ||
        !/^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(namespace)) {
        causes.push({ reason: "FieldValueInvalid", message: "must be a valid namespace name", field: `${field}.namespaces[${index}]` });
      }
    });
  }
  const selectorObject = isRecord(selector) ? selector : undefined;
  const selectorKeys = new Set<string>(Object.keys(
    isRecord(selectorObject?.matchLabels) ? selectorObject.matchLabels : {},
  ));
  if (Array.isArray(selectorObject?.matchExpressions)) {
    for (const expression of selectorObject.matchExpressions) {
      if (isRecord(expression) && typeof expression.key === "string") selectorKeys.add(expression.key);
    }
  }

  const matchLabelKeys = rawTerm.matchLabelKeys;
  const mismatchLabelKeys = rawTerm.mismatchLabelKeys;
  const validKeys = (keys: unknown, keyField: string): string[] => {
    if (keys === undefined) return [];
    if (!Array.isArray(keys)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be an array of label keys", field: keyField });
      return [];
    }
    return keys.flatMap((key, index) => {
      if (typeof key !== "string" || !validQualifiedName(key)) {
        causes.push({ reason: "FieldValueInvalid", message: "must be a valid label key", field: `${keyField}[${index}]` });
        return [];
      }
      if (selector === undefined || selector === null) {
        causes.push({ reason: "FieldValueForbidden", message: "must not be specified when labelSelector is not set", field: keyField });
        return [];
      }
      return [key];
    });
  };
  const matchKeys = validKeys(matchLabelKeys, `${field}.matchLabelKeys`);
  const mismatchKeys = validKeys(mismatchLabelKeys, `${field}.mismatchLabelKeys`);
  for (const [index, key] of matchKeys.entries()) {
    if (selectorKeys.has(key)) {
      causes.push({ reason: "FieldValueInvalid", message: "exists in both matchLabelKeys and labelSelector", field: `${field}.matchLabelKeys[${index}]` });
    }
    if (mismatchKeys.includes(key)) {
      causes.push({ reason: "FieldValueInvalid", message: "exists in both matchLabelKeys and mismatchLabelKeys", field: `${field}.matchLabelKeys[${index}]` });
    }
  }
}

function validatePodAffinityTermList(rawTerms: unknown, field: string, causes: StatusCause[]): void {
  if (rawTerms === undefined) return;
  if (!Array.isArray(rawTerms)) {
    causes.push({ reason: "FieldValueInvalid", message: "must be an array", field });
    return;
  }
  rawTerms.forEach((term, index) => validatePodAffinityTerm(term, `${field}[${index}]`, causes));
}

function validateWeightedPodAffinityTermList(rawTerms: unknown, field: string, causes: StatusCause[]): void {
  if (rawTerms === undefined) return;
  if (!Array.isArray(rawTerms)) {
    causes.push({ reason: "FieldValueInvalid", message: "must be an array", field });
    return;
  }
  rawTerms.forEach((rawTerm, index) => {
    const termField = `${field}[${index}]`;
    if (!isRecord(rawTerm)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be an object", field: termField });
      return;
    }
    const weight = rawTerm.weight;
    if (typeof weight !== "number" || !Number.isInteger(weight) || weight < 1 || weight > 100) {
      causes.push({ reason: "FieldValueInvalid", message: "must be in the range 1-100", field: `${termField}.weight` });
    }
    validatePodAffinityTerm(rawTerm.podAffinityTerm, `${termField}.podAffinityTerm`, causes);
  });
}

function validatePodAffinity(spec: Record<string, unknown> | undefined, causes: StatusCause[]): void {
  const affinity = spec?.affinity;
  if (affinity === undefined) return;
  if (!isRecord(affinity)) {
    causes.push({ reason: "FieldValueInvalid", message: "must be an object", field: "spec.affinity" });
    return;
  }
  for (const [property, field] of [
    ["podAffinity", "spec.affinity.podAffinity"],
    ["podAntiAffinity", "spec.affinity.podAntiAffinity"],
  ] as const) {
    const configured = affinity[property];
    if (configured === undefined) continue;
    if (!isRecord(configured)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be an object", field });
      continue;
    }
    validatePodAffinityTermList(
      configured.requiredDuringSchedulingIgnoredDuringExecution,
      `${field}.requiredDuringSchedulingIgnoredDuringExecution`,
      causes,
    );
    validateWeightedPodAffinityTermList(
      configured.preferredDuringSchedulingIgnoredDuringExecution,
      `${field}.preferredDuringSchedulingIgnoredDuringExecution`,
      causes,
    );
  }
}

function validateContainerRestartPolicy(container: Record<string, unknown>, field: string, causes: StatusCause[]): void {
  const restartPolicy = container.restartPolicy;
  if (restartPolicy !== undefined && restartPolicy !== null &&
    !["Always", "Never", "OnFailure"].includes(String(restartPolicy))) {
    causes.push({
      reason: "FieldValueNotSupported",
      message: "must be Always, Never, or OnFailure",
      field: `${field}.restartPolicy`,
    });
  }

  const rules = container.restartPolicyRules;
  if (rules === undefined || rules === null) return;
  if (!Array.isArray(rules)) {
    causes.push({ reason: "FieldValueInvalid", message: "must be an array", field: `${field}.restartPolicyRules` });
    return;
  }
  if (rules.length > 20) {
    causes.push({ reason: "FieldValueInvalid", message: "must contain at most 20 rules", field: `${field}.restartPolicyRules` });
  }
  if (rules.length > 0 && (restartPolicy === undefined || restartPolicy === null)) {
    causes.push({ reason: "FieldValueRequired", message: "must specify restartPolicy when restart rules are used", field: `${field}.restartPolicy` });
  }
  rules.forEach((rawRule, index) => {
    const ruleField = `${field}.restartPolicyRules[${index}]`;
    if (!isRecord(rawRule)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be an object", field: ruleField });
      return;
    }
    if (rawRule.action !== "Restart" && rawRule.action !== "RestartAllContainers") {
      causes.push({ reason: "FieldValueNotSupported", message: "must be Restart or RestartAllContainers", field: `${ruleField}.action` });
    }
    const exitCodes = rawRule.exitCodes;
    if (!isRecord(exitCodes)) {
      causes.push({ reason: "FieldValueRequired", message: "must be specified", field: `${ruleField}.exitCodes` });
      return;
    }
    if (exitCodes.operator !== "In" && exitCodes.operator !== "NotIn") {
      causes.push({ reason: "FieldValueNotSupported", message: "must be In or NotIn", field: `${ruleField}.exitCodes.operator` });
    }
    if (exitCodes.values !== undefined && exitCodes.values !== null && !Array.isArray(exitCodes.values)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be an array", field: `${ruleField}.exitCodes.values` });
    } else if (Array.isArray(exitCodes.values) && exitCodes.values.length > 255) {
      causes.push({ reason: "FieldValueInvalid", message: "must contain at most 255 exit codes", field: `${ruleField}.exitCodes.values` });
    }
  });
}

function validatePodContainerRestartPolicies(
  spec: Record<string, unknown>,
  field: string,
  causes: StatusCause[],
): void {
  for (const containerField of ["containers", "initContainers"] as const) {
    const containers = spec[containerField];
    if (!Array.isArray(containers)) continue;
    containers.forEach((container, index) => {
      if (isRecord(container)) validateContainerRestartPolicy(container, `${field}.${containerField}[${index}]`, causes);
    });
  }
}

function hasEphemeralContainerFieldValue(value: unknown): boolean {
  if (value === undefined || value === null || value === false || value === 0 || value === "") return false;
  if (Array.isArray(value)) return true;
  if (isRecord(value)) return Object.keys(value).length > 0;
  return true;
}

function validatePodContainerNames(spec: Record<string, unknown>, causes: StatusCause[]): void {
  const names = new Set<string>();
  for (const containerField of ["containers", "initContainers", "ephemeralContainers"] as const) {
    const containers = spec[containerField];
    if (!Array.isArray(containers)) continue;
    containers.forEach((container, index) => {
      if (!isRecord(container) || typeof container.name !== "string" || container.name === "") return;
      if (names.has(container.name)) {
        causes.push({ reason: "FieldValueDuplicate", message: "must be unique across all container types",
          field: `spec.${containerField}[${index}].name` });
      }
      names.add(container.name);
    });
  }
}

function validatePodContainerResources(spec: Record<string, unknown>, causes: StatusCause[]): void {
  for (const containerField of ["containers", "initContainers", "ephemeralContainers"] as const) {
    const containers = spec[containerField];
    if (!Array.isArray(containers)) continue;
    containers.forEach((container, index) => {
      if (!isRecord(container) || !isRecord(container.resources)) return;
      const requests = isRecord(container.resources.requests) ? container.resources.requests : {};
      const limits = isRecord(container.resources.limits) ? container.resources.limits : {};
      const parsedRequests = new Map<string, NonNullable<ReturnType<typeof parseQuantityRatio>>>();
      for (const [name, rawRequest] of Object.entries(requests)) {
        const request = parseQuantityRatio(rawRequest);
        if (request === undefined) {
          causes.push({ reason: "FieldValueInvalid", message: "must be a valid resource quantity",
            field: `spec.${containerField}[${index}].resources.requests.${name}` });
          continue;
        }
        parsedRequests.set(name, request);
      }
      for (const [name, rawLimit] of Object.entries(limits)) {
        const limit = parseQuantityRatio(rawLimit);
        if (limit === undefined) {
          causes.push({ reason: "FieldValueInvalid", message: "must be a valid resource quantity",
            field: `spec.${containerField}[${index}].resources.limits.${name}` });
          continue;
        }
        const request = parsedRequests.get(name);
        if (request === undefined) continue;
        if (request.numerator * limit.denominator > limit.numerator * request.denominator) {
          causes.push({ reason: "FieldValueInvalid", message: "request must not exceed limit",
            field: `spec.${containerField}[${index}].resources.requests.${name}` });
        }
      }
    });
  }
}

function validatePodEphemeralContainers(spec: Record<string, unknown>, causes: StatusCause[]): void {
  const rawContainers = spec.ephemeralContainers;
  if (rawContainers === undefined || rawContainers === null) return;
  if (!Array.isArray(rawContainers)) {
    causes.push({ reason: "FieldValueInvalid", message: "must be an array", field: "spec.ephemeralContainers" });
    return;
  }

  const regularContainers = Array.isArray(spec.containers) ? spec.containers.filter(isRecord) : [];
  const initContainers = Array.isArray(spec.initContainers) ? spec.initContainers.filter(isRecord) : [];
  const targetNames = new Set([...regularContainers, ...initContainers]
    .map((container) => container.name)
    .filter((name): name is string => typeof name === "string"));
  const forbiddenFields = [
    "ports",
    "resources",
    "lifecycle",
    "livenessProbe",
    "readinessProbe",
    "startupProbe",
    "resizePolicy",
    "restartPolicy",
    "restartPolicyRules",
  ];

  rawContainers.forEach((rawContainer, index) => {
    const field = `spec.ephemeralContainers[${index}]`;
    if (!isRecord(rawContainer)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be an object", field });
      return;
    }
    const name = rawContainer.name;
    if (typeof name !== "string" || name === "") {
      causes.push({ reason: "FieldValueRequired", message: "name is required", field: `${field}.name` });
    } else {
      if (name.length > 63 || !/^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(name)) {
        causes.push({ reason: "FieldValueInvalid", message: "must be a valid DNS label", field: `${field}.name` });
      }
    }
    if (typeof rawContainer.image !== "string" || rawContainer.image === "") {
      causes.push({ reason: "FieldValueRequired", message: "image is required", field: `${field}.image` });
    }
    const targetName = rawContainer.targetContainerName;
    if (targetName !== undefined && targetName !== null && targetName !== "") {
      if (typeof targetName !== "string" || !targetNames.has(targetName)) {
        causes.push({ reason: "FieldValueNotFound", message: "must identify a regular or init container", field: `${field}.targetContainerName` });
      }
    }
    for (const forbiddenField of forbiddenFields) {
      if (Object.hasOwn(rawContainer, forbiddenField) && hasEphemeralContainerFieldValue(rawContainer[forbiddenField])) {
        causes.push({
          reason: "FieldValueForbidden",
          message: "cannot be set for an ephemeral container",
          field: `${field}.${forbiddenField}`,
        });
      }
    }
    if (Array.isArray(rawContainer.volumeMounts)) {
      rawContainer.volumeMounts.forEach((rawMount, mountIndex) => {
        if (!isRecord(rawMount)) return;
        for (const fieldName of ["subPath", "subPathExpr"] as const) {
          if (typeof rawMount[fieldName] === "string" && rawMount[fieldName] !== "") {
            causes.push({
              reason: "FieldValueForbidden",
              message: "cannot be set for an ephemeral container",
              field: `${field}.volumeMounts[${mountIndex}].${fieldName}`,
            });
          }
        }
      });
    }
  });
}

function validateImageVolumes(spec: Record<string, unknown>, path: string, causes: StatusCause[]): void {
  const imageVolumes = new Set<string>();
  if (Array.isArray(spec.volumes)) spec.volumes.forEach((volume: unknown, index: number) => {
    if (!isRecord(volume) || !isRecord(volume.image)) return;
    const field = `${path}.volumes[${index}].image`;
    if (typeof volume.name === "string") imageVolumes.add(volume.name);
    if (typeof volume.image.reference !== "string" || volume.image.reference === "") {
      causes.push({ reason: "FieldValueRequired", message: "reference is required", field: field + ".reference" });
    }
    if (volume.image.pullPolicy !== undefined && !["Always", "IfNotPresent", "Never"].includes(String(volume.image.pullPolicy))) {
      causes.push({ reason: "FieldValueNotSupported", message: "must be Always, IfNotPresent or Never", field: field + ".pullPolicy" });
    }
  });
  if (!imageVolumes.size) return;
  for (const key of ["containers", "initContainers", "ephemeralContainers"]) {
    const containers = spec[key];
    if (!Array.isArray(containers)) continue;
    containers.forEach((container: unknown, index: number) => {
      if (!isRecord(container) || !Array.isArray(container.volumeMounts)) return;
      container.volumeMounts.forEach((mount: unknown, mountIndex: number) => {
        if (!isRecord(mount) || typeof mount.name !== "string" || !imageVolumes.has(mount.name)) return;
        if (Array.isArray(mount.bindMountOptions) && mount.bindMountOptions.length) {
          causes.push({ reason: "FieldValueInvalid", message: "bindMountOptions may not be used with image volumes",
            field: `${path}.${key}[${index}].volumeMounts[${mountIndex}].bindMountOptions` });
        }
      });
    });
  }
}

function validatePod(object: KubernetesObject): void {
  const causes = objectCauses(object);
  const spec = isRecord(object.spec) ? object.spec : undefined;
  if (spec !== undefined) causes.push(...podDnsCauses(spec));
  if (typeof spec?.terminationGracePeriodSeconds === "number" && spec.terminationGracePeriodSeconds < 0) {
    causes.push({ reason: "FieldValueInvalid", message: "must be non-negative", field: "spec.terminationGracePeriodSeconds" });
  }
  if (spec === undefined || !Array.isArray(spec.containers) || spec.containers.length === 0) {
    causes.push({
      reason: "FieldValueRequired",
      message: "at least one container is required",
      field: "spec.containers",
    });
  } else {
    spec.containers.forEach((container, index) => {
      if (!isRecord(container)) {
        causes.push({
          reason: "FieldValueInvalid",
          message: "must be an object",
          field: "spec.containers[" + index + "]",
        });
        return;
      }
      if (typeof container.name !== "string" || container.name.length === 0) {
        causes.push({
          reason: "FieldValueRequired",
          message: "name is required",
          field: "spec.containers[" + index + "].name",
        });
      }
      if (typeof container.image !== "string" || container.image.length === 0) {
        causes.push({
          reason: "FieldValueRequired",
          message: "image is required",
          field: "spec.containers[" + index + "].image",
        });
      }
    });
  }
  const topologySpreadConstraints = spec?.topologySpreadConstraints;
  if (topologySpreadConstraints !== undefined) {
    if (!Array.isArray(topologySpreadConstraints)) {
      causes.push({
        reason: "FieldValueInvalid",
        message: "must be an array",
        field: "spec.topologySpreadConstraints",
      });
    } else {
      const seenSpreadTypes = new Set<string>();
      topologySpreadConstraints.forEach((rawConstraint, index) => {
        const field = `spec.topologySpreadConstraints[${index}]`;
        if (!isRecord(rawConstraint)) {
          causes.push({ reason: "FieldValueInvalid", message: "must be an object", field });
          return;
        }
        const { maxSkew, topologyKey, whenUnsatisfiable, minDomains } = rawConstraint;
        if (typeof maxSkew !== "number" || !Number.isInteger(maxSkew) || maxSkew < 1 || maxSkew > 2_147_483_647) {
          causes.push({ reason: "FieldValueInvalid", message: "must be a positive int32", field: `${field}.maxSkew` });
        }
        if (typeof topologyKey !== "string" || topologyKey.length === 0) {
          causes.push({ reason: "FieldValueRequired", message: "must not be empty", field: `${field}.topologyKey` });
        }
        if (whenUnsatisfiable !== "DoNotSchedule" && whenUnsatisfiable !== "ScheduleAnyway") {
          causes.push({ reason: "FieldValueNotSupported", message: "must be DoNotSchedule or ScheduleAnyway", field: `${field}.whenUnsatisfiable` });
        }
        if (typeof topologyKey === "string" && typeof whenUnsatisfiable === "string") {
          const spreadType = `${topologyKey}\u0000${whenUnsatisfiable}`;
          if (seenSpreadTypes.has(spreadType)) {
            causes.push({ reason: "FieldValueDuplicate", message: "topologyKey and whenUnsatisfiable must be unique", field });
          }
          seenSpreadTypes.add(spreadType);
        }
        if (minDomains !== undefined &&
          (typeof minDomains !== "number" || !Number.isInteger(minDomains) || minDomains < 1 || minDomains > 2_147_483_647)) {
          causes.push({ reason: "FieldValueInvalid", message: "must be a positive int32", field: `${field}.minDomains` });
        }
        if (minDomains !== undefined && whenUnsatisfiable !== "DoNotSchedule") {
          causes.push({ reason: "FieldValueInvalid", message: "can only be used when whenUnsatisfiable is DoNotSchedule", field: `${field}.minDomains` });
        }
        for (const policyField of ["nodeAffinityPolicy", "nodeTaintsPolicy"] as const) {
          const policy = rawConstraint[policyField];
          if (policy !== undefined && policy !== "Honor" && policy !== "Ignore") {
            causes.push({ reason: "FieldValueNotSupported", message: "must be Honor or Ignore", field: `${field}.${policyField}` });
          }
        }
        const selector = rawConstraint.labelSelector;
        if (selector !== undefined && !isRecord(selector)) {
          causes.push({ reason: "FieldValueInvalid", message: "must be an object", field: `${field}.labelSelector` });
        }
        const selectorObject = isRecord(selector) ? selector : undefined;
        const selectorKeys = new Set(Object.keys(isRecord(selectorObject?.matchLabels) ? selectorObject.matchLabels : {}));
        if (Array.isArray(selectorObject?.matchExpressions)) {
          for (const expression of selectorObject.matchExpressions) {
            if (isRecord(expression) && typeof expression.key === "string") selectorKeys.add(expression.key);
          }
        }
        const matchLabelKeys = rawConstraint.matchLabelKeys;
        if (matchLabelKeys !== undefined && !Array.isArray(matchLabelKeys)) {
          causes.push({ reason: "FieldValueInvalid", message: "must be an array of label keys", field: `${field}.matchLabelKeys` });
        } else if (Array.isArray(matchLabelKeys)) {
          const seenMatchLabelKeys = new Set<string>();
          matchLabelKeys.forEach((key, keyIndex) => {
            const keyField = `${field}.matchLabelKeys[${keyIndex}]`;
            if (typeof key !== "string" || !validQualifiedName(key)) {
              causes.push({ reason: "FieldValueInvalid", message: "must be a valid label key", field: keyField });
              return;
            }
            if (seenMatchLabelKeys.has(key)) {
              causes.push({ reason: "FieldValueDuplicate", message: "label key must be unique", field: keyField });
            }
            if (selectorKeys.has(key)) {
              causes.push({ reason: "FieldValueInvalid", message: "must not also appear in labelSelector", field: keyField });
            }
            seenMatchLabelKeys.add(key);
          });
        }
      });
    }
  }
  validatePodAffinity(spec, causes);
  if (spec !== undefined) {
    validatePodContainerNames(spec, causes);
    validatePodContainerResources(spec, causes);
    validatePodEphemeralContainers(spec, causes);
  }
  if (causes.length > 0) throw invalid("Pod", object.metadata?.name, causes);
}

function validBase64(value: string): boolean {
  return /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(value.replace(/[\r\n]/g, ""));
}

function validateKeyValues(
  values: Record<string, unknown>,
  field: string,
  encoded: boolean,
  causes: StatusCause[],
): number {
  let size = 0;
  for (const [key, value] of Object.entries(values)) {
    if (key.length === 0 || key.length > 253 || !/^[-._a-zA-Z0-9]+$/.test(key) || key === "." || key.startsWith("..")) {
      causes.push({ reason: "FieldValueInvalid", message: "invalid key", field: field + "[" + key + "]" });
    }
    if (typeof value !== "string") continue;
    if (encoded && !validBase64(value)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be base64 encoded", field: field + "[" + key + "]" });
    } else {
      size += encoded ? Buffer.from(value, "base64").length : Buffer.byteLength(value, "utf8");
    }
  }
  return size;
}

function validateConfigMap(object: KubernetesObject): void {
  const causes = objectCauses(object);
  if (object.data !== undefined && !isRecord(object.data)) {
    causes.push({
      reason: "FieldValueInvalid",
      message: "must be an object of string values",
      field: "data",
    });
  } else if (
    isRecord(object.data) &&
    Object.values(object.data).some((value) => typeof value !== "string")
  ) {
    causes.push({
      reason: "FieldValueInvalid",
      message: "must contain only string values",
      field: "data",
    });
  }
  const data = isRecord(object.data) ? object.data : {};
  const binary = isRecord(object.binaryData) ? object.binaryData : {};
  if (object.binaryData !== undefined && (!isRecord(object.binaryData) ||
      Object.values(object.binaryData).some((value) => typeof value !== "string"))) {
    causes.push({ reason: "FieldValueInvalid", message: "must be a map of base64-encoded strings", field: "binaryData" });
  }
  const size = validateKeyValues(data, "data", false, causes) + validateKeyValues(binary, "binaryData", true, causes);
  for (const key of Object.keys(binary)) {
    if (Object.hasOwn(data, key)) causes.push({ reason: "FieldValueDuplicate", message: "key also exists in data", field: "binaryData[" + key + "]" });
  }
  if (size > 1_048_576) causes.push({ reason: "FieldValueTooLong", message: "content exceeds 1 MiB", field: "" });
  if (causes.length > 0) throw invalid("ConfigMap", object.metadata?.name, causes);
}

function validateSecret(object: KubernetesObject): StatusCause[] {
  const causes = objectCauses(object);
  const data = isRecord(object.data) ? object.data : {};
  const size = validateKeyValues(data, "data", true, causes);
  if (size > 1_048_576) causes.push({ reason: "FieldValueTooLong", message: "content exceeds 1 MiB", field: "" });
  return causes;
}

function validateService(object: KubernetesObject): void {
  const causes = objectCauses(object);
  if (typeof object.metadata.name === "string" && !validateDnsLabel(object.metadata.name) && causes.length === 0) {
    causes.push({ reason: "FieldValueInvalid", message: "must be a valid DNS label", field: "metadata.name" });
  }
  const spec = object.spec;
  if (spec !== undefined && !isRecord(spec)) {
    causes.push({
      reason: "FieldValueInvalid",
      message: "must be an object",
      field: "spec",
    });
  }
  if (causes.length > 0) throw invalid("Service", object.metadata?.name, causes);
}

function validateNamespace(object: KubernetesObject): void {
  const causes = objectCauses(object);
  if (typeof object.metadata.name === "string" && !validateDnsLabel(object.metadata.name) && causes.length === 0) {
    causes.push({ reason: "FieldValueInvalid", message: "must be a valid DNS label", field: "metadata.name" });
  }
  if (causes.length > 0) throw invalid("Namespace", object.metadata?.name, causes);
}

function validateNode(object: KubernetesObject): void {
  const causes = objectCauses(object);
  const spec = object.spec ?? {};
  validateTaintEntries(spec.taints, "spec.taints", causes, false);
  if (spec.podPreemptionPolicy !== undefined && spec.podPreemptionPolicy !== null) {
    if (!isRecord(spec.podPreemptionPolicy)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be an object", field: "spec.podPreemptionPolicy" });
    } else {
      const owners = spec.podPreemptionPolicy.disableResizePreemption;
      if (owners !== undefined && (!Array.isArray(owners) || owners.length > 20 ||
        owners.some((owner) => typeof owner !== "string" || !validQualifiedName(owner)) || new Set(owners).size !== owners.length)) {
        causes.push({ reason: "FieldValueInvalid", message: "must contain at most 20 unique qualified names",
          field: "spec.podPreemptionPolicy.disableResizePreemption" });
      }
    }
  }
  const ranges = Array.isArray(spec.podCIDRs) ? spec.podCIDRs : [];
  const families = new Set<number>();
  for (let index = 0; index < ranges.length; index++) {
    const value = ranges[index];
    const match = typeof value === "string" ? /^([^/]+)\/(\d+)$/.exec(value) : null;
    const address = match?.[1] ?? "";
    const family = isIP(address);
    const prefix = Number(match?.[2]);
    if (match === null || address.includes("%") || family === 0 || prefix > (family === 4 ? 32 : 128) || families.has(family)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be a valid CIDR with a unique address family", field: `spec.podCIDRs[${index}]` });
    }
    families.add(family);
  }
  if (ranges.length > 2) causes.push({ reason: "FieldValueTooMany", message: "must contain at most two CIDRs", field: "spec.podCIDRs" });
  if (ranges.length > 0 && typeof spec.podCIDR === "string" && spec.podCIDR !== "" && spec.podCIDR !== ranges[0]) {
    causes.push({ reason: "FieldValueInvalid", message: "must match the first Pod CIDR", field: "spec.podCIDR" });
  }
  if (causes.length > 0) throw invalid("Node", object.metadata?.name, causes);
}

const standardQuotaResourceNames = new Set([
  "cpu", "memory", "ephemeral-storage", "requests.cpu", "requests.memory",
  "requests.storage", "requests.ephemeral-storage", "limits.cpu", "limits.memory",
  "limits.ephemeral-storage", "pods", "resourcequotas", "services",
  "replicationcontrollers", "secrets", "persistentvolumeclaims", "configmaps",
  "services.nodeports", "services.loadbalancers",
]);
const integerQuotaResourceNames = new Set([
  "pods", "resourcequotas", "services", "replicationcontrollers", "secrets",
  "configmaps", "persistentvolumeclaims", "services.nodeports", "services.loadbalancers",
]);
const standardQuotaScopeNames = new Set([
  "Terminating", "NotTerminating", "BestEffort", "NotBestEffort", "PriorityClass",
  "CrossNamespacePodAffinity", "VolumeAttributesClass",
]);
const podQuotaScopeResourceNames = new Set([
  "pods", "cpu", "memory", "limits.cpu", "limits.memory", "requests.cpu", "requests.memory",
]);
const existsOnlyQuotaScopeNames = new Set([
  "Terminating", "NotTerminating", "BestEffort", "NotBestEffort", "CrossNamespacePodAffinity",
]);

function isStandardQuotaResourceName(resourceName: string): boolean {
  return standardQuotaResourceNames.has(resourceName) ||
    resourceName.startsWith("hugepages-") ||
    resourceName.startsWith("requests.hugepages-");
}

function isValidQuotaResourceName(resourceName: string): boolean {
  return validQualifiedName(resourceName) &&
    (resourceName.includes("/") || isStandardQuotaResourceName(resourceName));
}

function isIntegerQuotaResourceName(resourceName: string): boolean {
  if (integerQuotaResourceNames.has(resourceName)) return true;
  const isNative = !resourceName.includes("/") || resourceName.includes("kubernetes.io/");
  return !isNative && !resourceName.startsWith("requests.") &&
    validQualifiedName("requests." + resourceName);
}

function isIntegerQuotaQuantity(value: string): boolean {
  const ratio = parseQuantityRatio(value)!;
  const milliValue = (ratio.numerator * 1_000n + ratio.denominator - 1n) / ratio.denominator;
  return milliValue % 1_000n === 0n;
}

function quotaQuantityResourceName(resourceName: string): string {
  const marker = ".storageclass.storage.k8s.io/";
  const markerIndex = resourceName.lastIndexOf(marker);
  if (markerIndex > 0) {
    return resourceName.slice(markerIndex + marker.length) === "requests.storage" ? "storage" : "count";
  }
  if (resourceName === "cpu" || resourceName === "requests.cpu" || resourceName === "limits.cpu") return "cpu";
  if (resourceName === "memory" || resourceName === "requests.memory" || resourceName === "limits.memory") return "memory";
  if (resourceName === "ephemeral-storage" || resourceName === "requests.ephemeral-storage" ||
    resourceName === "limits.ephemeral-storage") return "ephemeral-storage";
  if (resourceName.startsWith("requests.")) return resourceName.slice("requests.".length);
  if (resourceName.startsWith("limits.")) return resourceName.slice("limits.".length);
  return "count";
}

function quotaResourceSupportsScope(scopeName: string, resourceName: string): boolean {
  switch (scopeName) {
    case "Terminating":
    case "NotTerminating":
    case "NotBestEffort":
    case "PriorityClass":
    case "CrossNamespacePodAffinity":
      return podQuotaScopeResourceNames.has(resourceName);
    case "BestEffort":
      return resourceName === "pods";
    case "VolumeAttributesClass":
      return resourceName === "persistentvolumeclaims" || resourceName === "requests.storage";
  }
  return true;
}

function validateQuotaResourceList(value: unknown, field: string, causes: StatusCause[]): void {
  if (value === undefined) return;
  if (!isRecord(value)) {
    causes.push({ reason: "FieldValueInvalid", message: "must be a map of resource quantities", field });
    return;
  }
  for (const [resourceName, quantity] of Object.entries(value)) {
    if (!validQualifiedName(resourceName)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be a valid qualified resource name", field: field + "[" + resourceName + "]" });
    } else if (!isValidQuotaResourceName(resourceName)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be a standard resource for quota or fully qualified", field: field + "[" + resourceName + "]" });
    }
    if (typeof quantity !== "string" ||
      parseResourceQuantity(quantity, quotaQuantityResourceName(resourceName)) === undefined) {
      causes.push({
        reason: "FieldValueInvalid",
        message: "must be a valid non-negative resource quantity",
        field: field + "[" + resourceName + "]",
      });
    } else if (isIntegerQuotaResourceName(resourceName) && !isIntegerQuotaQuantity(quantity)) {
      causes.push({
        reason: "FieldValueInvalid",
        message: "must be an integer",
        field: field + "[" + resourceName + "]",
      });
    }
  }
}

function validateResourceQuota(object: KubernetesObject): void {
  const causes = objectCauses(object);
  const spec = isRecord(object.spec) ? object.spec : undefined;
  const hard = spec === undefined ? undefined : isRecord(spec.hard) ? spec.hard : undefined;
  if (spec === undefined) {
    causes.push({ reason: "FieldValueRequired", message: "spec is required", field: "spec" });
  } else if (spec.hard !== undefined && hard === undefined) {
    causes.push({ reason: "FieldValueInvalid", message: "must be a map of resource quantities", field: "spec.hard" });
  }
  validateQuotaResourceList(hard, "spec.hard", causes);
  const scopes = Array.isArray(spec?.scopes) ? spec.scopes : [];
  const scopeSelector = isRecord(spec?.scopeSelector) ? spec.scopeSelector : {};
  const scopeExpressions = Array.isArray(scopeSelector.matchExpressions) ? scopeSelector.matchExpressions : [];
  const hardResourceNames = Object.keys(hard ?? {});
  const scopeSet = new Set<string>();
  if (spec?.scopes !== undefined && !Array.isArray(spec.scopes)) {
    causes.push({ reason: "FieldValueInvalid", message: "must be an array", field: "spec.scopes" });
  }
  for (const scope of scopes) {
    if (typeof scope !== "string" || !standardQuotaScopeNames.has(scope)) {
      causes.push({ reason: "FieldValueNotSupported", message: "unsupported scope", field: "spec.scopes" });
      continue;
    }
    scopeSet.add(scope);
    for (const resourceName of hardResourceNames) {
      if (isStandardQuotaResourceName(resourceName) && !quotaResourceSupportsScope(scope, resourceName)) {
        causes.push({ reason: "FieldValueInvalid", message: "unsupported scope applied to resource", field: "spec.scopes" });
      }
    }
  }
  if ((scopeSet.has("BestEffort") && scopeSet.has("NotBestEffort")) ||
    (scopeSet.has("Terminating") && scopeSet.has("NotTerminating"))) {
    causes.push({ reason: "FieldValueInvalid", message: "conflicting scopes", field: "spec.scopes" });
  }
  if (spec?.scopeSelector !== undefined && !isRecord(spec.scopeSelector)) {
    causes.push({ reason: "FieldValueInvalid", message: "must be an object", field: "spec.scopeSelector" });
  }
  if (scopeSelector.matchExpressions !== undefined && !Array.isArray(scopeSelector.matchExpressions)) {
    causes.push({ reason: "FieldValueInvalid", message: "must be an array", field: "spec.scopeSelector.matchExpressions" });
  }
  const hasVolumeAttributesClassScope = scopes.includes("VolumeAttributesClass") ||
    scopeExpressions.some((expression) => isRecord(expression) && expression.scopeName === "VolumeAttributesClass");
  for (const [index, expression] of scopeExpressions.entries()) {
    const field = "spec.scopeSelector.matchExpressions[" + index + "]";
    if (!isRecord(expression)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be an object", field });
      continue;
    }
    const scopeName = expression.scopeName;
    const operator = expression.operator;
    const values = expression.values;
    if (typeof scopeName !== "string" || !standardQuotaScopeNames.has(scopeName)) {
      causes.push({ reason: "FieldValueNotSupported", message: "unsupported scope", field: field + ".scopeName" });
    } else {
      for (const resourceName of hardResourceNames) {
        if (isStandardQuotaResourceName(resourceName) && !quotaResourceSupportsScope(scopeName, resourceName)) {
          causes.push({ reason: "FieldValueInvalid", message: "unsupported scope applied to resource", field: "spec.scopeSelector.matchExpressions" });
        }
      }
    }
    if (existsOnlyQuotaScopeNames.has(String(scopeName)) && operator !== "Exists") {
      causes.push({ reason: "FieldValueInvalid", message: "must be Exists for this scope", field: field + ".operator" });
    }
    if (operator === "In" || operator === "NotIn") {
      if (!Array.isArray(values) || values.length === 0) {
        causes.push({ reason: "FieldValueRequired", message: "must contain at least one value for In or NotIn", field: field + ".values" });
      } else if (values.some((value) => typeof value !== "string")) {
        causes.push({ reason: "FieldValueInvalid", message: "must contain only strings", field: field + ".values" });
      }
    } else if (operator === "Exists" || operator === "DoesNotExist") {
      if (values !== undefined && values !== null && (!Array.isArray(values) || values.length > 0)) {
        causes.push({ reason: "FieldValueForbidden", message: "must be empty for Exists or DoesNotExist", field: field + ".values" });
      }
    } else {
      causes.push({ reason: "FieldValueNotSupported", message: "must be In, NotIn, Exists, or DoesNotExist", field: field + ".operator" });
    }
  }
  if (hasVolumeAttributesClassScope) {
    const supportedResources = new Set([
      "persistentvolumeclaims",
      "count/persistentvolumeclaims",
      "requests.storage",
    ]);
    for (const resourceName of hardResourceNames) {
      if (!supportedResources.has(resourceName)) {
        causes.push({
          reason: "FieldValueNotSupported",
          message: "VolumeAttributesClass scoped quotas support PVC counts and storage requests",
          field: "spec.hard[" + resourceName + "]",
        });
      }
    }
  }
  if (causes.length > 0) throw invalid("ResourceQuota", object.metadata?.name, causes);
}

export function validateResourceQuotaStatus(object: KubernetesObject): void {
  const status = isRecord(object.status) ? object.status : undefined;
  if (object.status !== undefined && status === undefined) {
    throw invalid("ResourceQuota", object.metadata?.name, [
      { reason: "FieldValueInvalid", message: "must be an object", field: "status" },
    ]);
  }
  const causes: StatusCause[] = [];
  validateQuotaResourceList(status?.hard, "status.hard", causes);
  validateQuotaResourceList(status?.used, "status.used", causes);
  if (causes.length > 0) throw invalid("ResourceQuota", object.metadata?.name, causes);
}

function validateLimitRange(object: KubernetesObject): void {
  const causes = objectCauses(object);
  const spec = isRecord(object.spec) ? object.spec : undefined;
  if (spec === undefined || !Array.isArray(spec.limits)) {
    causes.push({ reason: "FieldValueRequired", message: "must be an array", field: "spec.limits" });
  } else {
    const valueFields = ["min", "max", "default", "defaultRequest", "maxLimitRequestRatio"] as const;
    const seenTypes = new Set<string>();
    spec.limits.forEach((rawLimit, index) => {
      const field = `spec.limits[${index}]`;
      if (!isRecord(rawLimit)) {
        causes.push({ reason: "FieldValueInvalid", message: "must be an object", field });
        return;
      }
      const limitType = typeof rawLimit.type === "string" ? rawLimit.type : "";
      if (!validQualifiedName(limitType)) {
        causes.push({ reason: "FieldValueInvalid", message: "must be a valid limit type name", field: `${field}.type` });
      }
      if (seenTypes.has(limitType)) {
        causes.push({ reason: "FieldValueDuplicate", message: "must be unique", field: `${field}.type` });
      }
      seenTypes.add(limitType);
      const parsedValues = new Map<string, Map<string, bigint>>();
      const rawValueMaps = new Map<string, Record<string, unknown>>();
      for (const valueField of valueFields) {
        const rawValues = rawLimit[valueField];
        if (rawValues === undefined) continue;
        if (!isRecord(rawValues)) {
          causes.push({ reason: "FieldValueInvalid", message: "must be a resource quantity map", field: `${field}.${valueField}` });
          continue;
        }
        rawValueMaps.set(valueField, rawValues);
        const parsed = new Map<string, bigint>();
        for (const [resourceName, value] of Object.entries(rawValues)) {
          if (!validQualifiedName(resourceName)) {
            causes.push({ reason: "FieldValueInvalid", message: "must be a valid resource name", field: `${field}.${valueField}.${resourceName}` });
          }
          const quantity = parseResourceQuantity(value, resourceName);
          if (quantity === undefined) {
            causes.push({ reason: "FieldValueInvalid", message: "must be a valid non-negative resource quantity", field: `${field}.${valueField}.${resourceName}` });
            continue;
          }
          parsed.set(resourceName, quantity);
        }
        parsedValues.set(valueField, parsed);
      }
      const minimum = parsedValues.get("min") ?? new Map<string, bigint>();
      const maximum = parsedValues.get("max") ?? new Map<string, bigint>();
      const defaults = parsedValues.get("default") ?? new Map<string, bigint>();
      const defaultRequests = parsedValues.get("defaultRequest") ?? new Map<string, bigint>();
      const ratios = rawValueMaps.get("maxLimitRequestRatio") ?? {};
      if (limitType === "Pod") {
        for (const valueField of ["default", "defaultRequest"] as const) {
          if (Object.keys(rawValueMaps.get(valueField) ?? {}).length > 0) {
            causes.push({ reason: "FieldValueForbidden", message: "may not be specified when type is Pod", field: `${field}.${valueField}` });
          }
        }
      }
      if (limitType === "PersistentVolumeClaim" && minimum.has("storage") === false && maximum.has("storage") === false) {
        causes.push({ reason: "FieldValueRequired", message: "either minimum or maximum storage value is required", field: `${field}.max.storage` });
      }
      const resourceNames = new Set([
        ...minimum.keys(),
        ...maximum.keys(),
        ...defaults.keys(),
        ...defaultRequests.keys(),
        ...Object.keys(ratios),
      ]);
      for (const resourceName of resourceNames) {
        const minValue = minimum.get(resourceName);
        const maxValue = maximum.get(resourceName);
        const defaultValue = defaults.get(resourceName);
        const defaultRequestValue = defaultRequests.get(resourceName);
        if (minValue !== undefined && maxValue !== undefined && minValue > maxValue) {
          causes.push({ reason: "FieldValueInvalid", message: `min value ${minValue} is greater than max value ${maxValue}`, field: `${field}.min.${resourceName}` });
        }
        if (defaultRequestValue !== undefined && minValue !== undefined && defaultRequestValue < minValue) {
          causes.push({ reason: "FieldValueInvalid", message: `default request value ${defaultRequestValue} is less than min value ${minValue}`, field: `${field}.defaultRequest.${resourceName}` });
        }
        if (defaultRequestValue !== undefined && maxValue !== undefined && defaultRequestValue > maxValue) {
          causes.push({ reason: "FieldValueInvalid", message: `default request value ${defaultRequestValue} is greater than max value ${maxValue}`, field: `${field}.defaultRequest.${resourceName}` });
        }
        if (defaultRequestValue !== undefined && defaultValue !== undefined && defaultRequestValue > defaultValue) {
          causes.push({ reason: "FieldValueInvalid", message: `default request value ${defaultRequestValue} is greater than default limit value ${defaultValue}`, field: `${field}.defaultRequest.${resourceName}` });
        }
        if (defaultValue !== undefined && minValue !== undefined && defaultValue < minValue) {
          causes.push({ reason: "FieldValueInvalid", message: `default value ${defaultValue} is less than min value ${minValue}`, field: `${field}.default.${resourceName}` });
        }
        if (defaultValue !== undefined && maxValue !== undefined && defaultValue > maxValue) {
          causes.push({ reason: "FieldValueInvalid", message: `default value ${defaultValue} is greater than max value ${maxValue}`, field: `${field}.default.${resourceName}` });
        }
        const rawRatio = ratios[resourceName];
        if (rawRatio !== undefined) {
          const ratio = parseQuantityRatio(rawRatio);
          if (ratio === undefined || ratio.numerator === 0n) {
            causes.push({ reason: "FieldValueInvalid", message: "must be a valid positive ratio", field: `${field}.maxLimitRequestRatio.${resourceName}` });
          } else if (ratio.numerator < ratio.denominator) {
            causes.push({ reason: "FieldValueInvalid", message: "ratio must be greater than or equal to 1", field: `${field}.maxLimitRequestRatio.${resourceName}` });
          } else if (minValue !== undefined && maxValue !== undefined && minValue > 0n && ratio.numerator * minValue > maxValue * ratio.denominator) {
            causes.push({ reason: "FieldValueInvalid", message: "ratio exceeds max divided by min", field: `${field}.maxLimitRequestRatio.${resourceName}` });
          }
        }
        if (
          defaultValue !== undefined &&
          defaultRequestValue !== undefined &&
          resourceName !== "cpu" &&
          resourceName !== "memory" &&
          resourceName !== "ephemeral-storage" &&
          defaultValue !== defaultRequestValue
        ) {
          causes.push({ reason: "FieldValueInvalid", message: "default and defaultRequest must match for resources that cannot be overcommitted", field: `${field}.defaultRequest.${resourceName}` });
        }
      }
    });
  }
  if (causes.length > 0) throw invalid("LimitRange", object.metadata?.name, causes);
}

function validatePodDisruptionBudget(object: KubernetesObject): void {
  const causes = objectCauses(object);
  const spec = isRecord(object.spec) ? object.spec : {};
  if (spec.minAvailable !== undefined && spec.maxUnavailable !== undefined) {
    causes.push({ reason: "FieldValueInvalid", message: "minAvailable and maxUnavailable cannot both be set", field: "spec" });
  }
  for (const field of ["minAvailable", "maxUnavailable"] as const) {
    const value = spec[field];
    if (value === undefined) continue;
    if (typeof value === "number") {
      if (!Number.isSafeInteger(value) || value < 0) {
        causes.push({ reason: "FieldValueInvalid", message: "must be a non-negative integer or percentage", field: `spec.${field}` });
      }
      continue;
    }
    if (typeof value !== "string" || !/^\d+%$/.test(value) || Number(value.slice(0, -1)) > 100) {
      causes.push({ reason: "FieldValueInvalid", message: "must be a non-negative integer or a percentage from 0% to 100%", field: `spec.${field}` });
    }
  }
  const selector = spec.selector;
  if (selector !== undefined && selector !== null) {
    if (!isRecord(selector)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be a LabelSelector object", field: "spec.selector" });
    } else {
      if (selector.matchLabels !== undefined && !isRecord(selector.matchLabels)) {
        causes.push({ reason: "FieldValueInvalid", message: "must be a map of string values", field: "spec.selector.matchLabels" });
      } else if (isRecord(selector.matchLabels)) {
        for (const [key, value] of Object.entries(selector.matchLabels)) {
          if (typeof value !== "string") {
            causes.push({ reason: "FieldValueInvalid", message: "must be a string", field: `spec.selector.matchLabels.${key}` });
          }
        }
      }
      if (selector.matchExpressions !== undefined && !Array.isArray(selector.matchExpressions)) {
        causes.push({ reason: "FieldValueInvalid", message: "must be an array", field: "spec.selector.matchExpressions" });
      } else if (Array.isArray(selector.matchExpressions)) {
        selector.matchExpressions.forEach((rawExpression, index) => {
          const field = `spec.selector.matchExpressions[${index}]`;
          if (!isRecord(rawExpression) || typeof rawExpression.key !== "string" || rawExpression.key === "") {
            causes.push({ reason: "FieldValueRequired", message: "key is required", field: `${field}.key` });
            return;
          }
          const values = rawExpression.values;
          if (values !== undefined && (!Array.isArray(values) || values.some((value) => typeof value !== "string"))) {
            causes.push({ reason: "FieldValueInvalid", message: "must contain only strings", field: `${field}.values` });
            return;
          }
          const count = Array.isArray(values) ? values.length : 0;
          if ((rawExpression.operator === "In" || rawExpression.operator === "NotIn") && count === 0) {
            causes.push({ reason: "FieldValueRequired", message: "must contain at least one value", field: `${field}.values` });
          } else if ((rawExpression.operator === "Exists" || rawExpression.operator === "DoesNotExist") && count !== 0) {
            causes.push({ reason: "FieldValueForbidden", message: "must be empty for this operator", field: `${field}.values` });
          } else if (!new Set(["In", "NotIn", "Exists", "DoesNotExist"]).has(String(rawExpression.operator))) {
            causes.push({ reason: "FieldValueNotSupported", message: "operator must be In, NotIn, Exists, or DoesNotExist", field: `${field}.operator` });
          }
        });
      }
    }
  }
  if (
    spec.unhealthyPodEvictionPolicy !== undefined &&
    spec.unhealthyPodEvictionPolicy !== "IfHealthyBudget" &&
    spec.unhealthyPodEvictionPolicy !== "AlwaysAllow"
  ) {
    causes.push({ reason: "FieldValueNotSupported", message: "must be IfHealthyBudget or AlwaysAllow", field: "spec.unhealthyPodEvictionPolicy" });
  }
  const status = isRecord(object.status) ? object.status : undefined;
  for (const field of ["currentHealthy", "desiredHealthy", "disruptionsAllowed", "expectedPods"] as const) {
    const value = status?.[field];
    if (value !== undefined && (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be a non-negative integer", field: `status.${field}` });
    }
  }
  if (causes.length > 0) throw invalid("PodDisruptionBudget", object.metadata?.name, causes);
}

function validatePriorityClass(object: KubernetesObject): void {
  const causes = objectCauses(object);
  const name = object.metadata.name ?? "";
  const value = object.value;
  const globalDefault = object.globalDefault;
  const preemptionPolicy = object.preemptionPolicy;
  const systemPriorityClasses = new Map([
    ["system-cluster-critical", 2_000_000_000],
    ["system-node-critical", 2_000_001_000],
  ]);

  if (value !== undefined && value !== null &&
      (typeof value !== "number" || !Number.isSafeInteger(value))) {
    causes.push({ reason: "FieldValueInvalid", message: "must be an integer", field: "value" });
  } else if (name.startsWith("system-")) {
    const expectedValue = systemPriorityClasses.get(name);
    if (expectedValue === undefined || value !== expectedValue || globalDefault === true) {
      causes.push({
        reason: "FieldValueForbidden",
        message: "priority class names with the system- prefix are reserved for system use",
        field: "metadata.name",
      });
    }
  } else if (typeof value === "number" && value > 1_000_000_000) {
    causes.push({
      reason: "FieldValueForbidden",
      message: "maximum allowed value of a user-defined priority is 1000000000",
      field: "value",
    });
  }
  if (globalDefault !== undefined && typeof globalDefault !== "boolean") {
    causes.push({ reason: "FieldValueInvalid", message: "must be a boolean", field: "globalDefault" });
  }
  if (preemptionPolicy !== undefined && preemptionPolicy !== "Never" &&
      preemptionPolicy !== "PreemptLowerPriority") {
    causes.push({
      reason: "FieldValueNotSupported",
      message: "must be Never or PreemptLowerPriority",
      field: "preemptionPolicy",
    });
  }
  if (causes.length > 0) throw invalid("PriorityClass", object.metadata.name, causes);
}

function validateVolumeAttributesClass(object: KubernetesObject): void {
  const causes = objectCauses(object);
  const driverName = object.driverName;
  if (typeof driverName !== "string" || driverName === "") {
    causes.push({ reason: "FieldValueRequired", message: "must not be empty", field: "driverName" });
  } else if (!validQualifiedName(driverName.toLowerCase())) {
    causes.push({ reason: "FieldValueInvalid", message: "must be a valid CSI driver name", field: "driverName" });
  }

  const parameters = object.parameters;
  if (!isRecord(parameters)) {
    causes.push({ reason: "FieldValueRequired", message: "must contain at least one key/value pair", field: "parameters" });
  } else {
    const entries = Object.entries(parameters);
    if (entries.length === 0) {
      causes.push({ reason: "FieldValueRequired", message: "must contain at least one key/value pair", field: "parameters" });
    }
    if (entries.length > 512) {
      causes.push({ reason: "FieldValueTooLong", message: "must have no more than 512 entries", field: "parameters" });
    }
    let size = 0;
    for (const [key, value] of entries) {
      if (key.length === 0) {
        causes.push({ reason: "FieldValueInvalid", message: "key must not be empty", field: "parameters" });
      }
      if (typeof value === "string") size += Buffer.byteLength(key, "utf8") + Buffer.byteLength(value, "utf8");
    }
    if (size > 256 * 1024) {
      causes.push({ reason: "FieldValueTooLong", message: "must not exceed 256 KiB", field: "parameters" });
    }
  }
  if (causes.length > 0) throw invalid("VolumeAttributesClass", object.metadata.name, causes);
}

function validatePersistentVolume(object: KubernetesObject): void {
  const spec = isRecord(object.spec) ? object.spec : {};
  const causes: StatusCause[] = [];
  validateVolumeSource(spec, "spec", causes, true, object.metadata.name ?? "");
  validateLegacyVolumeSources(spec, "spec", causes, true);
  validateMigratedVolumeSources(spec, "spec", causes, true);
  if (isRecord(spec.nfs)) validateNfsSource(spec.nfs, "spec.nfs", causes);
  if (isRecord(spec.fc)) validateFibreChannelSource(spec.fc, "spec.fc", causes);
  if (isRecord(spec.flexVolume)) validateFlexVolumeSource(spec.flexVolume, "spec.flexVolume", causes);
  const className = spec.volumeAttributesClassName;
  if (className !== undefined && className !== null && (typeof className !== "string" || className === "")) {
    causes.push({
      reason: "FieldValueInvalid",
      message: "must be a non-empty string when specified",
      field: "spec.volumeAttributesClassName",
    });
  }
  if (causes.length > 0) throw invalid("PersistentVolume", object.metadata.name, causes);
}

function validateNfsSource(source: Record<string, unknown>, field: string, causes: StatusCause[]): void {
  if (typeof source.server !== "string" || source.server === "") {
    causes.push({ reason: "FieldValueRequired", message: "Required value", field: field + ".server" });
  }
  if (typeof source.path !== "string" || source.path === "") {
    causes.push({ reason: "FieldValueRequired", message: "Required value", field: field + ".path" });
  }
  if (typeof source.path !== "string" || !source.path.startsWith("/")) {
    causes.push({ reason: "FieldValueInvalid", message: "must be an absolute path", field: field + ".path" });
  }
}

function validLabelValue(value: unknown): boolean {
  return value === undefined || value === "" || typeof value === "string" && value.length <= 63 &&
    /^[A-Za-z0-9](?:[-A-Za-z0-9_.]*[A-Za-z0-9])?$/.test(value);
}

function validatePodVolumeSources(spec: Record<string, unknown>, field: string, causes: StatusCause[]): void {
  if (!Array.isArray(spec.volumes)) return;
  validateVolumeNames(spec.volumes, field, causes);
  for (const [index, volume] of spec.volumes.entries()) {
    if (isRecord(volume)) {
      const volumeField = field + ".volumes[" + index + "]";
      validateVolumeSource(volume, volumeField, causes, false, typeof volume.name === "string" ? volume.name : "");
      validateLegacyVolumeSources(volume, volumeField, causes, false);
      validateMigratedVolumeSources(volume, volumeField, causes, false);
    }
    if (isRecord(volume) && isRecord(volume.nfs)) validateNfsSource(volume.nfs, field + ".volumes[" + index + "].nfs", causes);
    if (isRecord(volume) && isRecord(volume.fc)) validateFibreChannelSource(volume.fc, field + ".volumes[" + index + "].fc", causes);
    if (isRecord(volume) && isRecord(volume.flexVolume)) validateFlexVolumeSource(volume.flexVolume, field + ".volumes[" + index + "].flexVolume", causes);
    if (isRecord(volume) && isRecord(volume.gitRepo)) validateGitRepoVolumeSource(volume.gitRepo, field + ".volumes[" + index + "].gitRepo", causes);
    if (!isRecord(volume) || !isRecord(volume.ephemeral)) continue;
    const path = field + ".volumes[" + index + "].ephemeral.volumeClaimTemplate";
    const template = volume.ephemeral.volumeClaimTemplate;
    if (!isRecord(template)) {
      causes.push({ reason: "FieldValueRequired", message: "is required", field: path });
      continue;
    }
    const metadata = isRecord(template.metadata) ? template.metadata : {};
    for (const [key, value] of Object.entries(metadata)) {
      if (key !== "labels" && key !== "annotations" && value !== undefined && value !== null && value !== "" &&
        !(Array.isArray(value) && value.length === 0)) {
        causes.push({ reason: "FieldValueForbidden", message: "cannot be set in a volume claim template", field: path + ".metadata." + key });
      }
    }
    for (const [key, value] of Object.entries(isRecord(metadata.labels) ? metadata.labels : {})) {
      if (!validQualifiedName(key) || !validLabelValue(value)) {
        causes.push({ reason: "FieldValueInvalid", message: "must be a valid label", field: path + ".metadata.labels" });
      }
    }
    const claim = isRecord(template.spec) ? template.spec : {};
    const modes = Array.isArray(claim.accessModes) ? claim.accessModes : [];
    const supported = ["ReadWriteOnce", "ReadOnlyMany", "ReadWriteMany", "ReadWriteOncePod"];
    if (modes.length === 0 || modes.some((mode) => !supported.includes(String(mode))) ||
      modes.includes("ReadWriteOncePod") && modes.some((mode) => mode !== "ReadWriteOncePod")) {
      causes.push({ reason: "FieldValueInvalid", message: "must contain supported access modes", field: path + ".spec.accessModes" });
    }
    const requests = isRecord(claim.resources) && isRecord(claim.resources.requests) ? claim.resources.requests : {};
    const storage = parseResourceQuantity(requests.storage, "storage");
    if (storage === undefined || storage <= 0n) {
      causes.push({ reason: "FieldValueInvalid", message: "must be a positive storage quantity", field: path + ".spec.resources.requests.storage" });
    }
    if (claim.volumeMode !== undefined && claim.volumeMode !== "Filesystem" && claim.volumeMode !== "Block") {
      causes.push({ reason: "FieldValueNotSupported", message: "must be Filesystem or Block", field: path + ".spec.volumeMode" });
    }
  }
}

function validateTaintEntries(value: unknown, field: string, causes: StatusCause[], tolerations: boolean, comparisonOperators = false): void {
  if (value === undefined || value === null) return;
  if (!Array.isArray(value)) {
    causes.push({ reason: "FieldValueInvalid", message: "must be an array", field });
    return;
  }
  const seen = new Set<string>();
  for (const [index, entry] of value.entries()) {
    const path = `${field}[${index}]`;
    if (!isRecord(entry)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be an object", field: path });
      continue;
    }
    const key = entry.key ?? "";
    const effect = entry.effect ?? "";
    const operator = entry.operator ?? "";
    if (typeof key !== "string" || (key === "" ? !tolerations : !validQualifiedName(key))) {
      causes.push({ reason: "FieldValueInvalid", message: "must be a valid label key", field: path + ".key" });
    }
    if (!["NoSchedule", "PreferNoSchedule", "NoExecute", ...(tolerations ? [""] : [])].includes(String(effect))) {
      causes.push({ reason: "FieldValueNotSupported", message: "must be a supported taint effect", field: path + ".effect" });
    }
    if (!tolerations) {
      if (!validLabelValue(entry.value)) causes.push({ reason: "FieldValueInvalid", message: "must be a valid label value", field: path + ".value" });
      const identity = String(key) + "\u0000" + String(effect);
      if (seen.has(identity)) causes.push({ reason: "FieldValueDuplicate", message: "taints must be unique by key and effect", field: path });
      seen.add(identity);
      continue;
    }
    if (key === "" && operator !== "Exists") {
      causes.push({ reason: "FieldValueInvalid", message: "operator must be Exists when key is empty", field: path + ".operator" });
    }
    if (entry.tolerationSeconds !== undefined && entry.tolerationSeconds !== null) {
      if (effect !== "NoExecute") causes.push({ reason: "FieldValueInvalid", message: "effect must be NoExecute when tolerationSeconds is set", field: path + ".effect" });
      if (!Number.isSafeInteger(entry.tolerationSeconds)) causes.push({ reason: "FieldValueInvalid", message: "must be an integer", field: path + ".tolerationSeconds" });
    }
    if (operator === "Exists") {
      if (entry.value !== undefined && entry.value !== "") causes.push({ reason: "FieldValueInvalid", message: "value must be empty for Exists", field: path + ".value" });
    } else if (operator === "" || operator === "Equal") {
      if (!validLabelValue(entry.value)) causes.push({ reason: "FieldValueInvalid", message: "must be a valid label value", field: path + ".value" });
    } else if (comparisonOperators && (operator === "Lt" || operator === "Gt")) {
      if (taintInteger(entry.value) === undefined) causes.push({ reason: "FieldValueInvalid", message: "must be a canonical 64-bit decimal integer", field: path + ".value" });
    } else {
      causes.push({ reason: "FieldValueNotSupported", message: "must be Equal or Exists", field: path + ".operator" });
    }
  }
}

function validDraQualifiedName(value: string): boolean {
  if (value.length === 0 || value.length > 317) return false;
  const parts = value.split("/");
  const name = parts[parts.length - 1]!;
  if (name.length === 0 || name.length > 63 || !/^[A-Za-z_][A-Za-z0-9_]*$/.test(name)) return false;
  return parts.length === 1 || parts.length === 2 && validateDnsSubdomain(parts[0]!);
}

type ParsedDraQuantity = NonNullable<ReturnType<typeof parseQuantityRatio>>;

function compareDraQuantities(left: ParsedDraQuantity, right: ParsedDraQuantity): number {
  const difference = left.numerator * right.denominator - right.numerator * left.denominator;
  return difference < 0n ? -1 : difference > 0n ? 1 : 0;
}

function draQuantitySum(left: ParsedDraQuantity, right: ParsedDraQuantity): ParsedDraQuantity {
  return {
    numerator: left.numerator * right.denominator + right.numerator * left.denominator,
    denominator: left.denominator * right.denominator,
  };
}

function draQuantityStepAligned(
  value: ParsedDraQuantity,
  minimum: ParsedDraQuantity,
  step: ParsedDraQuantity,
): boolean {
  const differenceNumerator = value.numerator * minimum.denominator - minimum.numerator * value.denominator;
  const differenceDenominator = value.denominator * minimum.denominator;
  return differenceNumerator >= 0n &&
    differenceNumerator * step.denominator % (differenceDenominator * step.numerator) === 0n;
}

function draQuantity(
  value: unknown,
  field: string,
  causes: StatusCause[],
): ParsedDraQuantity | undefined {
  const quantity = parseQuantityRatio(value);
  if (quantity === undefined) {
    causes.push({
      reason: "FieldValueInvalid",
      message: "must be a valid non-negative quantity",
      field,
    });
  }
  return quantity;
}

function validateDraCapacityRequests(request: Record<string, unknown>, field: string, causes: StatusCause[]): void {
  const capacity = request.capacity;
  if (capacity === undefined || capacity === null) return;
  if (!isRecord(capacity)) {
    causes.push({ reason: "FieldValueInvalid", message: "must be an object", field: `${field}.capacity` });
    return;
  }
  const requests = capacity.requests;
  if (requests === undefined || requests === null) return;
  if (!isRecord(requests)) {
    causes.push({ reason: "FieldValueInvalid", message: "must be a map of quantities", field: `${field}.capacity.requests` });
    return;
  }
  for (const [name, value] of Object.entries(requests)) {
    const requestField = `${field}.capacity.requests[${JSON.stringify(name)}]`;
    if (!validDraQualifiedName(name)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be a valid qualified name", field: requestField });
    }
    draQuantity(value, requestField, causes);
  }
}

function validateDraClaimSpecCapacityRequests(specValue: unknown, field: string, causes: StatusCause[]): void {
  const spec = isRecord(specValue) ? specValue : undefined;
  const devices = isRecord(spec?.devices) ? spec.devices : undefined;
  const requests = devices?.requests;
  if (!Array.isArray(requests)) return;
  requests.forEach((rawRequest, index) => {
    if (!isRecord(rawRequest)) return;
    const requestField = `${field}.devices.requests[${index}]`;
    // v1beta1 stores the exact request fields directly on DeviceRequest.
    const exactly = isRecord(rawRequest.exactly) ? rawRequest.exactly : undefined;
    if (exactly === undefined && !Array.isArray(rawRequest.firstAvailable) && rawRequest.capacity !== undefined) {
      validateDraCapacityRequests(rawRequest, requestField, causes);
    }
    if (exactly !== undefined) validateDraCapacityRequests(exactly, `${requestField}.exactly`, causes);
    if (Array.isArray(rawRequest.firstAvailable)) {
      rawRequest.firstAvailable.forEach((rawAlternative, alternativeIndex) => {
        if (isRecord(rawAlternative)) {
          validateDraCapacityRequests(
            rawAlternative,
            `${requestField}.firstAvailable[${alternativeIndex}]`,
            causes,
          );
        }
      });
    }
  });
}

function validateDraCapacityRequestPolicy(
  capacity: ParsedDraQuantity,
  policyValue: unknown,
  field: string,
  causes: StatusCause[],
): void {
  if (!isRecord(policyValue)) {
    causes.push({ reason: "FieldValueInvalid", message: "must be an object", field });
    return;
  }
  const policy = policyValue;
  const rawValues = policy.validValues;
  const validValues = Array.isArray(rawValues) ? rawValues : [];
  const hasRange = policy.validRange !== undefined && policy.validRange !== null;
  if (rawValues !== undefined && rawValues !== null && !Array.isArray(rawValues)) {
    causes.push({ reason: "FieldValueInvalid", message: "must be an array", field: `${field}.validValues` });
  }
  if (validValues.length > 10) {
    causes.push({ reason: "FieldValueTooLong", message: "must contain at most 10 values", field: `${field}.validValues` });
  }
  if (validValues.length > 0 && hasRange) {
    causes.push({
      reason: "FieldValueForbidden",
      message: "cannot specify both validValues and validRange",
      field,
    });
    return;
  }

  const defaultValue = policy.default === undefined || policy.default === null
    ? undefined
    : draQuantity(policy.default, `${field}.default`, causes);
  if (validValues.length > 0) {
    if (defaultValue === undefined && (policy.default === undefined || policy.default === null)) {
      causes.push({ reason: "FieldValueRequired", message: "required when validValues is defined", field: `${field}.default` });
    }
    let previous: ParsedDraQuantity | undefined;
    let foundDefault = false;
    validValues.forEach((rawValue, index) => {
      const valueField = `${field}.validValues[${index}]`;
      const value = draQuantity(rawValue, valueField, causes);
      if (value === undefined) return;
      if (previous !== undefined && compareDraQuantities(previous, value) >= 0) {
        causes.push({ reason: "FieldValueInvalid", message: "values must be unique and sorted in ascending order", field: valueField });
      }
      if (compareDraQuantities(value, capacity) > 0) {
        causes.push({ reason: "FieldValueInvalid", message: "must not exceed the device capacity", field: valueField });
      }
      if (defaultValue !== undefined && compareDraQuantities(defaultValue, value) === 0) foundDefault = true;
      previous = value;
    });
    if (defaultValue !== undefined && !foundDefault) {
      causes.push({ reason: "FieldValueInvalid", message: "default value must be included in validValues", field: `${field}.default` });
    }
    return;
  }

  if (!hasRange) return;
  if (defaultValue === undefined && (policy.default === undefined || policy.default === null)) {
    causes.push({ reason: "FieldValueRequired", message: "required when validRange is defined", field: `${field}.default` });
  }
  if (!isRecord(policy.validRange)) {
    causes.push({ reason: "FieldValueInvalid", message: "must be an object", field: `${field}.validRange` });
    return;
  }
  const range = policy.validRange;
  const rangeField = `${field}.validRange`;
  const minimum = range.min === undefined || range.min === null
    ? undefined
    : draQuantity(range.min, `${rangeField}.min`, causes);
  if (minimum === undefined) {
    if (range.min === undefined || range.min === null) {
      causes.push({ reason: "FieldValueRequired", message: "is required", field: `${rangeField}.min` });
    }
    return;
  }
  if (compareDraQuantities(minimum, capacity) > 0) {
    causes.push({ reason: "FieldValueInvalid", message: "must not exceed the device capacity", field: `${rangeField}.min` });
  }
  if (defaultValue !== undefined && compareDraQuantities(defaultValue, minimum) < 0) {
    causes.push({ reason: "FieldValueInvalid", message: "must be greater than or equal to min", field: `${field}.default` });
  }

  let maximum: ParsedDraQuantity | undefined;
  if (range.max !== undefined && range.max !== null) {
    maximum = draQuantity(range.max, `${rangeField}.max`, causes);
    if (maximum !== undefined) {
      if (compareDraQuantities(minimum, maximum) > 0) {
        causes.push({ reason: "FieldValueInvalid", message: "must be greater than or equal to min", field: `${rangeField}.max` });
      }
      if (compareDraQuantities(maximum, capacity) > 0) {
        causes.push({ reason: "FieldValueInvalid", message: "must not exceed the device capacity", field: `${rangeField}.max` });
      }
      if (defaultValue !== undefined && compareDraQuantities(defaultValue, maximum) > 0) {
        causes.push({ reason: "FieldValueInvalid", message: "must not exceed max", field: `${field}.default` });
      }
    }
  }

  if (range.step !== undefined && range.step !== null) {
    const step = draQuantity(range.step, `${rangeField}.step`, causes);
    if (step !== undefined) {
      if (step.numerator <= 0n) {
        causes.push({ reason: "FieldValueInvalid", message: "must be greater than zero", field: `${rangeField}.step` });
        return;
      }
      if (compareDraQuantities(draQuantitySum(minimum, step), capacity) > 0) {
        causes.push({ reason: "FieldValueInvalid", message: "min plus one step must not exceed the device capacity", field: `${rangeField}.step` });
      }
      if (defaultValue !== undefined && !draQuantityStepAligned(defaultValue, minimum, step)) {
        causes.push({ reason: "FieldValueInvalid", message: "default must align to a step from min", field: `${field}.default` });
      }
      if (maximum !== undefined && !draQuantityStepAligned(maximum, minimum, step)) {
        causes.push({ reason: "FieldValueInvalid", message: "max must align to a step from min", field: `${rangeField}.max` });
      }
    }
  }
}

function validateResourceClaimCapacityRequests(object: KubernetesObject): void {
  const causes = objectCauses(object);
  validateDraClaimSpecCapacityRequests(object.spec, "spec", causes);
  if (causes.length > 0) throw invalid("ResourceClaim", object.metadata?.name, causes);
}

function validateResourceClaimTemplateCapacityRequests(object: KubernetesObject): void {
  const causes = objectCauses(object);
  const spec = isRecord(object.spec) ? object.spec : undefined;
  validateDraClaimSpecCapacityRequests(spec?.spec, "spec.spec", causes);
  if (causes.length > 0) throw invalid("ResourceClaimTemplate", object.metadata?.name, causes);
}

function validateResourceSliceCapacities(object: KubernetesObject): void {
  const causes = objectCauses(object);
  const spec = isRecord(object.spec) ? object.spec : undefined;
  const devices = spec?.devices;
  if (Array.isArray(devices)) {
    devices.forEach((rawDevice, deviceIndex) => {
      if (!isRecord(rawDevice) || !isRecord(rawDevice.capacity)) return;
      const deviceField = `spec.devices[${deviceIndex}]`;
      for (const [name, rawCapacity] of Object.entries(rawDevice.capacity)) {
        const capacityField = `${deviceField}.capacity[${JSON.stringify(name)}]`;
        if (!validDraQualifiedName(name)) {
          causes.push({ reason: "FieldValueInvalid", message: "must be a valid qualified name", field: capacityField });
        }
        if (!isRecord(rawCapacity)) continue;
        const capacity = draQuantity(rawCapacity.value, `${capacityField}.value`, causes);
        const policy = rawCapacity.requestPolicy;
        if (policy === undefined || policy === null) continue;
        if (rawDevice.allowMultipleAllocations !== true) {
          causes.push({ reason: "FieldValueForbidden", message: "allowMultipleAllocations must be true", field: `${capacityField}.requestPolicy` });
          continue;
        }
        if (capacity !== undefined) {
          validateDraCapacityRequestPolicy(capacity, policy, `${capacityField}.requestPolicy`, causes);
        }
      }
    });
  }
  if (causes.length > 0) throw invalid("ResourceSlice", object.metadata?.name, causes);
}

function validateGeneric(object: KubernetesObject): void {
  const causes = objectCauses(object);
  if (causes.length > 0) throw invalid(object.kind, object.metadata?.name, causes);
}

function validateRequiredName(object: KubernetesObject): void {
  const name = object.metadata?.name;
  if (typeof name === "string" && name.length > 0) return;
  if (typeof object.metadata?.generateName === "string" && object.metadata.generateName.length > 0) return;
  throw invalid(object.kind, name, [{
    reason: "FieldValueRequired",
    message: "name or generateName is required",
    field: "metadata.name",
  }]);
}

function validateIPAddress(object: KubernetesObject): void {
  const causes = ipAddressCauses(object);
  if (causes.length) throw invalid("IPAddress", object.metadata.name, causes);
}

function validateServiceCIDR(object: KubernetesObject): void {
  const causes = [...objectCauses(object), ...serviceCIDRCauses(object)];
  if (causes.length) throw invalid("ServiceCIDR", object.metadata.name, causes);
}

const metadataOptionalReviewResources = new Set([
  "authentication.k8s.io/TokenReview",
  "authentication.k8s.io/SelfSubjectReview",
  "authorization.k8s.io/LocalSubjectAccessReview",
  "authorization.k8s.io/SelfSubjectAccessReview",
  "authorization.k8s.io/SelfSubjectRulesReview",
  "authorization.k8s.io/SubjectAccessReview",
]);

function upstreamResourceValidator(group: string, kind: string): ((object: KubernetesObject) => void) | undefined {
  if (group === "rbac.authorization.k8s.io" && ["Role", "ClusterRole", "RoleBinding", "ClusterRoleBinding"].includes(kind)) return validateRequiredName;
  if (group === "coordination.k8s.io" && kind === "LeaseCandidate") return undefined;
  if (group === "certificates.k8s.io" && kind === "ClusterTrustBundle") return undefined;
  if (group === "certificates.k8s.io" && kind === "CertificateSigningRequest") return validateRequiredName;
  if (group === "networking.k8s.io" && kind === "IPAddress") return validateIPAddress;
  if (group === "networking.k8s.io" && kind === "ServiceCIDR") return validateServiceCIDR;
  if (metadataOptionalReviewResources.has(`${group}/${kind}`)) return undefined;
  return validateGeneric;
}

function upstreamGenerateNameValidation(
  group: string,
  kind: string,
): ResourceDefinition["generateNameValidation"] {
  if (group === "rbac.authorization.k8s.io" && ["Role", "ClusterRole", "RoleBinding", "ClusterRoleBinding"].includes(kind)) return "path-segment";
  if (group === "coordination.k8s.io" && kind === "LeaseCandidate") return "configmap-key";
  if (group === "certificates.k8s.io" && kind === "ClusterTrustBundle") return "cluster-trust-bundle";
  if (group === "networking.k8s.io" && kind === "IPAddress") return "none";
  if (group === "certificates.k8s.io" && kind === "CertificateSigningRequest") return "none";
  if (metadataOptionalReviewResources.has(`${group}/${kind}`)) return "none";
  return "dns-subdomain";
}

export function validateGenerateNameForCreate(object: KubernetesObject, resource: ResourceDefinition): void {
  const generateName: unknown = object.metadata?.generateName;
  if (generateName === undefined || generateName === null || generateName === "") return;
  if (typeof generateName !== "string") {
    throw invalid(resource.kind, object.metadata?.name, [{
      reason: "FieldValueInvalid",
      message: "must be a string",
      field: "metadata.generateName",
    }]);
  }

  const rule = resource.generateNameValidation ?? "dns-subdomain";
  let valid = true;
  if (rule === "dns-subdomain") valid = validateDnsSubdomainPrefix(generateName);
  else if (rule === "dns-label") valid = validateDnsLabelPrefix(generateName);
  else if (rule === "configmap-key") valid = validLeaseCandidateName(generateName);
  else if (rule === "path-segment") valid = !/[/%]/.test(generateName);
  else if (rule === "cluster-trust-bundle") {
    const spec = isRecord(object.spec) ? object.spec : {};
    const signerName = typeof spec.signerName === "string" ? spec.signerName : "";
    const signerPrefix = signerName === "" ? "" : signerName.replaceAll("/", ":") + ":";
    const namePrefix = signerName === "" || generateName.startsWith(signerPrefix)
      ? generateName.slice(signerPrefix.length)
      : "";
    valid = (signerName !== "" || !generateName.includes(":")) &&
      (signerName === "" || generateName.startsWith(signerPrefix)) &&
      validateDnsSubdomainPrefix(namePrefix);
  }

  if (!valid) {
    const message = rule === "path-segment"
      ? "must be a valid path segment prefix"
      : rule === "dns-label"
      ? "must be a valid DNS label name prefix"
      : rule === "configmap-key"
        ? "must be a valid ConfigMap key prefix"
      : rule === "cluster-trust-bundle"
        ? "must be a valid DNS name with the signer prefix"
        : "must be a valid DNS subdomain name prefix";
    throw invalid(resource.kind, object.metadata?.name, [{
      reason: "FieldValueInvalid",
      message,
      field: "metadata.generateName",
    }]);
  }
}

function validateReplicaController(object: KubernetesObject): void {
  const spec = isRecord(object.spec) ? object.spec : {};
  const template = isRecord(spec.template) ? spec.template : undefined;
  const podSpec = isRecord(template?.spec) ? template.spec : undefined;
  const labels = isRecord(template?.metadata) && isRecord(template.metadata.labels) ? template.metadata.labels : {};
  const causes: StatusCause[] = [];
  if (template === undefined) causes.push({ reason: "FieldValueRequired", message: "template is required", field: "spec.template" });
  else if (podSpec === undefined || !Array.isArray(podSpec.containers) || podSpec.containers.length === 0) {
    causes.push({ reason: "FieldValueRequired", message: "at least one container is required", field: "spec.template.spec.containers" });
  }
  const selector = isRecord(spec.selector) ? spec.selector : undefined;
  const replicaSet = object.kind === "ReplicaSet";
  const matchLabels = replicaSet && isRecord(selector?.matchLabels) ? selector.matchLabels : replicaSet ? {} : selector ?? {};
  const expressions = replicaSet && Array.isArray(selector?.matchExpressions) ? selector.matchExpressions : [];
  if (selector === undefined || Object.keys(matchLabels).length === 0 && expressions.length === 0) {
    causes.push({ reason: "FieldValueRequired", message: "a non-empty selector is required", field: "spec.selector" });
  } else if (template !== undefined) {
    const matchesLabels = Object.entries(matchLabels).every(([key, value]) => labels[key] === value);
    const matchesExpressions = expressions.every((expression) => {
      if (!isRecord(expression) || typeof expression.key !== "string") return false;
      const actual = labels[expression.key];
      const values = Array.isArray(expression.values) ? expression.values : [];
      switch (expression.operator) {
        case "In": return actual !== undefined && values.includes(actual);
        case "NotIn": return actual === undefined || !values.includes(actual);
        case "Exists": return actual !== undefined;
        case "DoesNotExist": return actual === undefined;
        default: return false;
      }
    });
    if (!matchesLabels || !matchesExpressions) {
      causes.push({ reason: "FieldValueInvalid", message: "selector does not match template labels", field: "spec.template.metadata.labels" });
    }
  }
  if (podSpec?.restartPolicy !== undefined && podSpec.restartPolicy !== "Always") {
    causes.push({ reason: "FieldValueNotSupported", message: "must be Always", field: "spec.template.spec.restartPolicy" });
  }
  if (podSpec?.activeDeadlineSeconds != null) {
    causes.push({ reason: "FieldValueForbidden", message: "must not be specified", field: "spec.template.spec.activeDeadlineSeconds" });
  }
  if (causes.length > 0) throw invalid(object.kind, object.metadata.name, causes);
}

function validateDeployment(object: KubernetesObject): void {
  const causes = objectCauses(object);
  const spec = isRecord(object.spec) ? object.spec : undefined;
  const selector = isRecord(spec?.selector) ? spec.selector : undefined;
  const template = isRecord(spec?.template) ? spec.template : undefined;
  const templateMetadata = isRecord(template?.metadata) ? template.metadata : undefined;
  const templateSpec = isRecord(template?.spec) ? template.spec : undefined;
  if (spec === undefined) {
    causes.push({ reason: "FieldValueRequired", message: "spec is required", field: "spec" });
  } else {
    if (typeof spec.replicas === "number" && (!Number.isSafeInteger(spec.replicas) || spec.replicas < 0)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be a non-negative integer", field: "spec.replicas" });
    }
    if (typeof spec.minReadySeconds === "number" && (!Number.isSafeInteger(spec.minReadySeconds) || spec.minReadySeconds < 0)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be a non-negative integer", field: "spec.minReadySeconds" });
    }
    if (typeof spec.progressDeadlineSeconds === "number" && (!Number.isSafeInteger(spec.progressDeadlineSeconds) || spec.progressDeadlineSeconds < 1)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be greater than zero", field: "spec.progressDeadlineSeconds" });
    }
    if (typeof spec.revisionHistoryLimit === "number" && (!Number.isSafeInteger(spec.revisionHistoryLimit) || spec.revisionHistoryLimit < 0)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be a non-negative integer", field: "spec.revisionHistoryLimit" });
    }
  }
  if (selector === undefined) {
    causes.push({ reason: "FieldValueRequired", message: "selector is required", field: "spec.selector" });
  } else {
    const matchLabels = isRecord(selector.matchLabels) ? selector.matchLabels : {};
    const expressions = selector.matchExpressions;
    if (Object.keys(matchLabels).length === 0 && (!Array.isArray(expressions) || expressions.length === 0)) {
      causes.push({ reason: "FieldValueRequired", message: "must not be empty", field: "spec.selector" });
    }
    for (const [key, value] of Object.entries(matchLabels)) {
      if (typeof value !== "string") {
        causes.push({ reason: "FieldValueInvalid", message: "must be a string", field: "spec.selector.matchLabels." + key });
      }
    }
    if (expressions !== undefined && !Array.isArray(expressions)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be an array", field: "spec.selector.matchExpressions" });
    } else if (Array.isArray(expressions)) {
      expressions.forEach((value, index) => {
        if (!isRecord(value) || typeof value.key !== "string" || value.key === "") {
          causes.push({ reason: "FieldValueRequired", message: "key is required", field: "spec.selector.matchExpressions[" + index + "].key" });
          return;
        }
        const operator = value.operator;
        const values = value.values;
        if (values !== undefined && (!Array.isArray(values) || values.some((entry) => typeof entry !== "string"))) {
          causes.push({ reason: "FieldValueInvalid", message: "must contain strings", field: "spec.selector.matchExpressions[" + index + "].values" });
          return;
        }
        const count = Array.isArray(values) ? values.length : 0;
        if (operator === "In" || operator === "NotIn") {
          if (count === 0) causes.push({ reason: "FieldValueRequired", message: "must contain at least one value", field: "spec.selector.matchExpressions[" + index + "].values" });
        } else if (operator === "Exists" || operator === "DoesNotExist") {
          if (count !== 0) causes.push({ reason: "FieldValueForbidden", message: "must be empty for this operator", field: "spec.selector.matchExpressions[" + index + "].values" });
        } else {
          causes.push({ reason: "FieldValueNotSupported", message: "operator must be In, NotIn, Exists, or DoesNotExist", field: "spec.selector.matchExpressions[" + index + "].operator" });
        }
      });
    }
  }
  if (template === undefined) {
    causes.push({ reason: "FieldValueRequired", message: "template is required", field: "spec.template" });
  } else if (selector !== undefined) {
    const labels = isRecord(templateMetadata?.labels) ? templateMetadata.labels : {};
    const matchesLabels = Object.entries(isRecord(selector.matchLabels) ? selector.matchLabels : {})
      .every(([key, value]) => labels[key] === value);
    const expressions = Array.isArray(selector.matchExpressions) ? selector.matchExpressions : [];
    const matchesExpressions = expressions.every((entry) => {
      if (!isRecord(entry) || typeof entry.key !== "string") return false;
      const actual = labels[entry.key];
      const values = Array.isArray(entry.values) ? entry.values : [];
      switch (entry.operator) {
        case "In": return actual !== undefined && values.includes(actual);
        case "NotIn": return actual === undefined || !values.includes(actual);
        case "Exists": return actual !== undefined;
        case "DoesNotExist": return actual === undefined;
        default: return false;
      }
    });
    if (!matchesLabels || !matchesExpressions) {
      causes.push({ reason: "FieldValueInvalid", message: "selector does not match template labels", field: "spec.template.metadata.labels" });
    }
  }
  if (templateSpec !== undefined && templateSpec.restartPolicy !== undefined && templateSpec.restartPolicy !== "Always") {
    causes.push({ reason: "FieldValueNotSupported", message: "must be Always for a Deployment", field: "spec.template.spec.restartPolicy" });
  }
  if (spec !== undefined) {
    const strategy = spec.strategy as Record<string, unknown>;
    const strategyType = strategy.type;
    if (strategyType !== undefined && strategyType !== "RollingUpdate" && strategyType !== "Recreate") {
      causes.push({ reason: "FieldValueNotSupported", message: "must be RollingUpdate or Recreate", field: "spec.strategy.type" });
    }
    if (strategyType === "Recreate" && strategy.rollingUpdate !== undefined) {
      causes.push({ reason: "FieldValueForbidden", message: "rollingUpdate is only valid for the RollingUpdate strategy", field: "spec.strategy.rollingUpdate" });
    }
    const rolling = isRecord(strategy.rollingUpdate) ? strategy.rollingUpdate : undefined;
    const validateIntOrPercent = (value: unknown, field: string): boolean => {
      if (typeof value === "number" && Number.isSafeInteger(value) && value >= 0) return true;
      if (typeof value === "string" && /^\d+%$/.test(value)) return true;
      causes.push({ reason: "FieldValueInvalid", message: "must be a non-negative integer or percentage", field });
      return false;
    };
    const surgeValid = rolling?.maxSurge === undefined || validateIntOrPercent(rolling.maxSurge, "spec.strategy.rollingUpdate.maxSurge");
    const unavailableValid = rolling?.maxUnavailable === undefined || validateIntOrPercent(rolling.maxUnavailable, "spec.strategy.rollingUpdate.maxUnavailable");
    const bothZero = (value: unknown): boolean => value === 0 || value === "0%";
    if (rolling !== undefined && surgeValid && unavailableValid &&
      bothZero(rolling.maxSurge) && bothZero(rolling.maxUnavailable)) {
      causes.push({ reason: "FieldValueInvalid", message: "maxSurge and maxUnavailable cannot both be zero", field: "spec.strategy.rollingUpdate" });
    }
  }
  if (causes.length > 0) throw invalid("Deployment", object.metadata?.name, causes);
}

function defaultDeployment(object: KubernetesObject): void {
  const spec = isRecord(object.spec) ? object.spec : undefined;
  if (spec === undefined) return;
  if (spec.replicas === undefined || spec.replicas === null) spec.replicas = 1;
  if (spec.minReadySeconds === undefined || spec.minReadySeconds === null) spec.minReadySeconds = 0;
  if (spec.progressDeadlineSeconds === undefined || spec.progressDeadlineSeconds === null) spec.progressDeadlineSeconds = 600;
  if (spec.revisionHistoryLimit === undefined || spec.revisionHistoryLimit === null) spec.revisionHistoryLimit = 10;
  if (spec.paused === undefined || spec.paused === null) spec.paused = false;
  const strategy = isRecord(spec.strategy) ? spec.strategy : {};
  if (strategy.type === undefined || strategy.type === null) strategy.type = "RollingUpdate";
  if (strategy.type === "RollingUpdate") {
    const rollingUpdate = isRecord(strategy.rollingUpdate) ? strategy.rollingUpdate : {};
    if (rollingUpdate.maxSurge === undefined || rollingUpdate.maxSurge === null) rollingUpdate.maxSurge = "25%";
    if (rollingUpdate.maxUnavailable === undefined || rollingUpdate.maxUnavailable === null) rollingUpdate.maxUnavailable = "25%";
    strategy.rollingUpdate = rollingUpdate;
  }
  spec.strategy = strategy;
}

function validateDaemonSet(object: KubernetesObject): void {
  const causes = objectCauses(object);
  const spec = isRecord(object.spec) ? object.spec : undefined;
  const selector = isRecord(spec?.selector) ? spec.selector : undefined;
  const template = isRecord(spec?.template) ? spec.template : undefined;
  const templateMetadata = isRecord(template?.metadata) ? template.metadata : undefined;
  const templateSpec = isRecord(template?.spec) ? template.spec : undefined;
  if (spec === undefined) {
    causes.push({ reason: "FieldValueRequired", message: "spec is required", field: "spec" });
  } else {
    if (typeof spec.minReadySeconds === "number" && (!Number.isSafeInteger(spec.minReadySeconds) || spec.minReadySeconds < 0)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be a non-negative integer", field: "spec.minReadySeconds" });
    }
    if (typeof spec.revisionHistoryLimit === "number" && (!Number.isSafeInteger(spec.revisionHistoryLimit) || spec.revisionHistoryLimit < 0)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be a non-negative integer", field: "spec.revisionHistoryLimit" });
    }
  }
  if (selector === undefined) {
    causes.push({ reason: "FieldValueRequired", message: "selector is required", field: "spec.selector" });
  } else {
    const matchLabels = isRecord(selector.matchLabels) ? selector.matchLabels : {};
    const expressions = selector.matchExpressions;
    if (Object.keys(matchLabels).length === 0 && (!Array.isArray(expressions) || expressions.length === 0)) {
      causes.push({ reason: "FieldValueRequired", message: "must not be empty", field: "spec.selector" });
    }
    for (const [key, value] of Object.entries(matchLabels)) {
      if (typeof value !== "string") {
        causes.push({ reason: "FieldValueInvalid", message: "must be a string", field: "spec.selector.matchLabels." + key });
      }
    }
    if (expressions !== undefined && !Array.isArray(expressions)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be an array", field: "spec.selector.matchExpressions" });
    } else if (Array.isArray(expressions)) {
      expressions.forEach((entry, index) => {
        if (!isRecord(entry) || typeof entry.key !== "string" || entry.key === "") {
          causes.push({ reason: "FieldValueRequired", message: "key is required", field: "spec.selector.matchExpressions[" + index + "].key" });
          return;
        }
        const values = entry.values;
        if (values !== undefined && (!Array.isArray(values) || values.some((value) => typeof value !== "string"))) {
          causes.push({ reason: "FieldValueInvalid", message: "must contain strings", field: "spec.selector.matchExpressions[" + index + "].values" });
          return;
        }
        const count = Array.isArray(values) ? values.length : 0;
        if ((entry.operator === "In" || entry.operator === "NotIn") && count === 0) {
          causes.push({ reason: "FieldValueRequired", message: "must contain at least one value", field: "spec.selector.matchExpressions[" + index + "].values" });
        } else if ((entry.operator === "Exists" || entry.operator === "DoesNotExist") && count !== 0) {
          causes.push({ reason: "FieldValueForbidden", message: "must be empty for this operator", field: "spec.selector.matchExpressions[" + index + "].values" });
        } else if (entry.operator !== "In" && entry.operator !== "NotIn" && entry.operator !== "Exists" && entry.operator !== "DoesNotExist") {
          causes.push({ reason: "FieldValueNotSupported", message: "operator must be In, NotIn, Exists, or DoesNotExist", field: "spec.selector.matchExpressions[" + index + "].operator" });
        }
      });
    }
  }
  if (template === undefined) {
    causes.push({ reason: "FieldValueRequired", message: "template is required", field: "spec.template" });
  } else if (selector !== undefined) {
    const labels = isRecord(templateMetadata?.labels) ? templateMetadata.labels : {};
    const matchesLabels = Object.entries(isRecord(selector.matchLabels) ? selector.matchLabels : {})
      .every(([key, value]) => labels[key] === value);
    const expressions = Array.isArray(selector.matchExpressions) ? selector.matchExpressions : [];
    const matchesExpressions = expressions.every((entry) => {
      if (!isRecord(entry) || typeof entry.key !== "string") return false;
      const actual = labels[entry.key];
      const values = Array.isArray(entry.values) ? entry.values : [];
      switch (entry.operator) {
        case "In": return actual !== undefined && values.includes(actual);
        case "NotIn": return actual === undefined || !values.includes(actual);
        case "Exists": return actual !== undefined;
        case "DoesNotExist": return actual === undefined;
        default: return false;
      }
    });
    if (!matchesLabels || !matchesExpressions) {
      causes.push({ reason: "FieldValueInvalid", message: "selector does not match template labels", field: "spec.template.metadata.labels" });
    }
  }
  if (templateSpec !== undefined && templateSpec.restartPolicy !== undefined && templateSpec.restartPolicy !== "Always") {
    causes.push({ reason: "FieldValueNotSupported", message: "must be Always for a DaemonSet", field: "spec.template.spec.restartPolicy" });
  }
  if (spec !== undefined) {
    const strategy = spec.updateStrategy as Record<string, unknown>;
    const strategyType = strategy.type;
    if (strategyType !== undefined && strategyType !== "RollingUpdate" && strategyType !== "OnDelete") {
      causes.push({ reason: "FieldValueNotSupported", message: "must be RollingUpdate or OnDelete", field: "spec.updateStrategy.type" });
    }
    if (strategyType === "OnDelete" && strategy.rollingUpdate !== undefined) {
      causes.push({ reason: "FieldValueForbidden", message: "rollingUpdate is only valid for the RollingUpdate strategy", field: "spec.updateStrategy.rollingUpdate" });
    }
    const rolling = isRecord(strategy.rollingUpdate) ? strategy.rollingUpdate : undefined;
    const validateIntOrPercent = (value: unknown, field: string): boolean => {
      if (typeof value === "number" && Number.isSafeInteger(value) && value >= 0) return true;
      if (typeof value === "string" && /^\d+%$/.test(value)) return true;
      causes.push({ reason: "FieldValueInvalid", message: "must be a non-negative integer or percentage", field });
      return false;
    };
    const unavailableValid = rolling?.maxUnavailable === undefined || validateIntOrPercent(rolling.maxUnavailable, "spec.updateStrategy.rollingUpdate.maxUnavailable");
    const surgeValid = rolling?.maxSurge === undefined || validateIntOrPercent(rolling.maxSurge, "spec.updateStrategy.rollingUpdate.maxSurge");
    const bothZero = (value: unknown): boolean => value === 0 || value === "0%";
    if (rolling !== undefined && unavailableValid && surgeValid &&
      bothZero(rolling.maxUnavailable) && bothZero(rolling.maxSurge)) {
      causes.push({ reason: "FieldValueInvalid", message: "maxUnavailable and maxSurge cannot both be zero", field: "spec.updateStrategy.rollingUpdate" });
    }
  }
  if (causes.length > 0) throw invalid("DaemonSet", object.metadata?.name, causes);
}

function defaultDaemonSet(object: KubernetesObject): void {
  const spec = isRecord(object.spec) ? object.spec : undefined;
  if (spec === undefined) return;
  if (spec.minReadySeconds === undefined || spec.minReadySeconds === null) spec.minReadySeconds = 0;
  if (spec.revisionHistoryLimit === undefined || spec.revisionHistoryLimit === null) spec.revisionHistoryLimit = 10;
  const strategy = isRecord(spec.updateStrategy) ? spec.updateStrategy : {};
  if (strategy.type === undefined || strategy.type === null) strategy.type = "RollingUpdate";
  if (strategy.type === "RollingUpdate") {
    const rolling = isRecord(strategy.rollingUpdate) ? strategy.rollingUpdate : {};
    if (rolling.maxUnavailable === undefined || rolling.maxUnavailable === null) rolling.maxUnavailable = 1;
    if (rolling.maxSurge === undefined || rolling.maxSurge === null) rolling.maxSurge = 0;
    strategy.rollingUpdate = rolling;
  }
  spec.updateStrategy = strategy;
}

function defaultStatefulSet(object: KubernetesObject, maxUnavailableEnabled: boolean): void {
  const spec = isRecord(object.spec) ? object.spec : undefined;
  if (spec === undefined) return;
  if (spec.replicas === undefined || spec.replicas === null) spec.replicas = 1;
  if (spec.minReadySeconds === undefined || spec.minReadySeconds === null) spec.minReadySeconds = 0;
  if (spec.revisionHistoryLimit === undefined || spec.revisionHistoryLimit === null) spec.revisionHistoryLimit = 10;
  if (spec.podManagementPolicy === undefined || spec.podManagementPolicy === null) spec.podManagementPolicy = "OrderedReady";
  const ordinals = isRecord(spec.ordinals) ? spec.ordinals : {};
  if (ordinals.start === undefined || ordinals.start === null) ordinals.start = 0;
  spec.ordinals = ordinals;
  const retention = isRecord(spec.persistentVolumeClaimRetentionPolicy)
    ? spec.persistentVolumeClaimRetentionPolicy
    : {};
  if (retention.whenDeleted === undefined || retention.whenDeleted === null) retention.whenDeleted = "Retain";
  if (retention.whenScaled === undefined || retention.whenScaled === null) retention.whenScaled = "Retain";
  spec.persistentVolumeClaimRetentionPolicy = retention;
  const strategy = isRecord(spec.updateStrategy) ? spec.updateStrategy : {};
  if (strategy.type === undefined || strategy.type === null || strategy.type === "") {
    strategy.type = "RollingUpdate";
    if (!isRecord(strategy.rollingUpdate)) strategy.rollingUpdate = {};
  }
  if (strategy.type === "RollingUpdate" && isRecord(strategy.rollingUpdate)) {
    const rolling = strategy.rollingUpdate;
    if (rolling.partition === undefined || rolling.partition === null) rolling.partition = 0;
    if (maxUnavailableEnabled && (rolling.maxUnavailable === undefined || rolling.maxUnavailable === null)) rolling.maxUnavailable = 1;
  }
  spec.updateStrategy = strategy;
}

function validateStatefulSet(object: KubernetesObject, allowRecreateStrategy: boolean): void {
  const causes = objectCauses(object);
  const spec = isRecord(object.spec) ? object.spec : undefined;
  const selector = isRecord(spec?.selector) ? spec.selector : undefined;
  const template = isRecord(spec?.template) ? spec.template : undefined;
  const templateMetadata = isRecord(template?.metadata) ? template.metadata : undefined;
  const templateSpec = isRecord(template?.spec) ? template.spec : undefined;
  if (spec === undefined) {
    causes.push({ reason: "FieldValueRequired", message: "spec is required", field: "spec" });
  } else {
    for (const field of ["replicas", "minReadySeconds", "revisionHistoryLimit"] as const) {
      const value = spec[field];
      if (value !== undefined && (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0)) {
        causes.push({ reason: "FieldValueInvalid", message: "must be a non-negative integer", field: "spec." + field });
      }
    }
    const policy = spec.podManagementPolicy;
    if (policy !== undefined && policy !== "OrderedReady" && policy !== "Parallel") {
      causes.push({ reason: "FieldValueNotSupported", message: "must be OrderedReady or Parallel", field: "spec.podManagementPolicy" });
    }
    const ordinals = spec.ordinals as Record<string, unknown>;
    if (ordinals.start !== undefined && (typeof ordinals.start !== "number" || !Number.isSafeInteger(ordinals.start) || ordinals.start < 0)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be a non-negative integer", field: "spec.ordinals.start" });
    }
    const retention = spec.persistentVolumeClaimRetentionPolicy as Record<string, unknown>;
    for (const field of ["whenDeleted", "whenScaled"] as const) {
      const value = retention[field];
      if (value !== undefined && value !== "Retain" && value !== "Delete") {
        causes.push({ reason: "FieldValueNotSupported", message: "must be Retain or Delete", field: "spec.persistentVolumeClaimRetentionPolicy." + field });
      }
    }
    const strategy = spec.updateStrategy as Record<string, unknown>;
    const strategyType = strategy.type;
    if (strategyType !== undefined && strategyType !== "RollingUpdate" && strategyType !== "OnDelete" &&
        !(allowRecreateStrategy && strategyType === "Recreate")) {
      const allowed = allowRecreateStrategy ? "RollingUpdate, OnDelete, or Recreate" : "RollingUpdate or OnDelete";
      causes.push({ reason: "FieldValueNotSupported", message: "must be " + allowed, field: "spec.updateStrategy.type" });
    }
    const rolling = isRecord(strategy.rollingUpdate) ? strategy.rollingUpdate : undefined;
    if ((strategyType === "OnDelete" || (allowRecreateStrategy && strategyType === "Recreate")) && rolling !== undefined) {
      causes.push({ reason: "FieldValueForbidden", message: "rollingUpdate is only valid for the RollingUpdate strategy", field: "spec.updateStrategy.rollingUpdate" });
    }
    if (strategyType === "RollingUpdate" && rolling !== undefined) {
      const partition = rolling.partition;
      if (partition !== undefined && (typeof partition !== "number" || !Number.isSafeInteger(partition) || partition < 0)) {
        causes.push({ reason: "FieldValueInvalid", message: "must be a non-negative integer", field: "spec.updateStrategy.rollingUpdate.partition" });
      }
      const value = rolling.maxUnavailable;
      let valid = value === undefined || (typeof value === "number" && Number.isSafeInteger(value) && value > 0);
      if (typeof value === "string") {
        const match = /^(\d+)%$/.exec(value);
        valid = match !== null && Number(match[1]) > 0 && Number(match[1]) <= 100;
      }
      if (!valid) {
        causes.push({ reason: "FieldValueInvalid", message: "must be a positive integer or a percentage between 1% and 100%", field: "spec.updateStrategy.rollingUpdate.maxUnavailable" });
      }
    }
    if (Array.isArray(spec.volumeClaimTemplates)) {
      const names = new Set<string>();
      spec.volumeClaimTemplates.forEach((claim, index) => {
        const claimMetadata = isRecord(claim) && isRecord(claim.metadata) ? claim.metadata : undefined;
        const name = typeof claimMetadata?.name === "string" ? claimMetadata.name : undefined;
        if (name === undefined) {
          causes.push({ reason: "FieldValueRequired", message: "name is required", field: `spec.volumeClaimTemplates[${index}].metadata.name` });
        } else if (names.has(name)) {
          causes.push({ reason: "FieldValueDuplicate", message: "must be unique", field: `spec.volumeClaimTemplates[${index}].metadata.name` });
        } else {
          names.add(name);
        }
      });
    }
  }
  if (selector === undefined) {
    causes.push({ reason: "FieldValueRequired", message: "selector is required", field: "spec.selector" });
  } else {
    const matchLabels = isRecord(selector.matchLabels) ? selector.matchLabels : {};
    const expressions = selector.matchExpressions;
    if (Object.keys(matchLabels).length === 0 && (!Array.isArray(expressions) || expressions.length === 0)) {
      causes.push({ reason: "FieldValueInvalid", message: "selector must not be empty", field: "spec.selector" });
    }
    if (expressions !== undefined && !Array.isArray(expressions)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be an array", field: "spec.selector.matchExpressions" });
    }
    const labels = isRecord(templateMetadata?.labels) ? templateMetadata.labels : {};
    for (const [key, value] of Object.entries(matchLabels)) {
      if (typeof value !== "string") {
        causes.push({ reason: "FieldValueInvalid", message: "must be a string", field: "spec.selector.matchLabels." + key });
      }
    }
    const matchExpressions = Array.isArray(expressions) ? expressions : [];
    matchExpressions.forEach((expression, index) => {
      if (!isRecord(expression) || typeof expression.key !== "string" || expression.key === "") {
        causes.push({ reason: "FieldValueRequired", message: "key is required", field: `spec.selector.matchExpressions[${index}].key` });
        return;
      }
      const values = expression.values;
      if (values !== undefined && (!Array.isArray(values) || values.some((value) => typeof value !== "string"))) {
        causes.push({ reason: "FieldValueInvalid", message: "must contain strings", field: `spec.selector.matchExpressions[${index}].values` });
        return;
      }
      const count = Array.isArray(values) ? values.length : 0;
      if (expression.operator === "In" || expression.operator === "NotIn") {
        if (count === 0) causes.push({ reason: "FieldValueRequired", message: "must contain at least one value", field: `spec.selector.matchExpressions[${index}].values` });
      } else if (expression.operator === "Exists" || expression.operator === "DoesNotExist") {
        if (count !== 0) causes.push({ reason: "FieldValueForbidden", message: "must be empty for this operator", field: `spec.selector.matchExpressions[${index}].values` });
      } else {
        causes.push({ reason: "FieldValueNotSupported", message: "operator must be In, NotIn, Exists, or DoesNotExist", field: `spec.selector.matchExpressions[${index}].operator` });
      }
    });
    const matchesLabels = Object.entries(matchLabels).every(([key, value]) => labels[key] === value);
    const matchesExpressions = matchExpressions.every((expression) => {
      if (!isRecord(expression) || typeof expression.key !== "string") return false;
      const actual = labels[expression.key];
      const values = Array.isArray(expression.values) ? expression.values : [];
      switch (expression.operator) {
        case "In": return actual !== undefined && values.includes(actual);
        case "NotIn": return actual === undefined || !values.includes(actual);
        case "Exists": return actual !== undefined;
        case "DoesNotExist": return actual === undefined;
        default: return false;
      }
    });
    if (!matchesLabels || !matchesExpressions) {
      causes.push({ reason: "FieldValueInvalid", message: "selector does not match template labels", field: "spec.template.metadata.labels" });
    }
  }
  if (template === undefined || templateSpec === undefined) {
    causes.push({ reason: "FieldValueRequired", message: "template and template.spec are required", field: "spec.template" });
  } else if (templateSpec.restartPolicy !== undefined && templateSpec.restartPolicy !== "Always") {
    causes.push({ reason: "FieldValueNotSupported", message: "must be Always for a StatefulSet", field: "spec.template.spec.restartPolicy" });
  }
  if (causes.length > 0) throw invalid("StatefulSet", object.metadata?.name, causes);
}

function defaultJob(object: KubernetesObject): void {
  const spec = isRecord(object.spec) ? object.spec : undefined;
  if (spec === undefined) return;
  if (spec.managedBy === null) delete spec.managedBy;
  if (spec.completions === undefined && spec.parallelism === undefined) {
    spec.completions = 1;
    spec.parallelism = 1;
  } else if (spec.parallelism === undefined || spec.parallelism === null) {
    spec.parallelism = 1;
  }
  if (spec.backoffLimit === undefined || spec.backoffLimit === null) {
    spec.backoffLimit = spec.backoffLimitPerIndex === undefined ? 6 : 2_147_483_647;
  }
  if (spec.completionMode === undefined || spec.completionMode === null) spec.completionMode = "NonIndexed";
  if (spec.suspend === undefined || spec.suspend === null) spec.suspend = false;
  if (spec.podReplacementPolicy === undefined || spec.podReplacementPolicy === null) {
    spec.podReplacementPolicy = spec.podFailurePolicy === undefined ? "TerminatingOrFailed" : "Failed";
  }
  if (spec.manualSelector === undefined || spec.manualSelector === null) spec.manualSelector = false;
  const failurePolicy = isRecord(spec.podFailurePolicy) ? spec.podFailurePolicy : undefined;
  if (Array.isArray(failurePolicy?.rules)) {
    for (const rawRule of failurePolicy.rules) {
      const rule = isRecord(rawRule) ? rawRule : undefined;
      if (!Array.isArray(rule?.onPodConditions)) continue;
      for (const rawPattern of rule.onPodConditions) {
        const pattern = isRecord(rawPattern) ? rawPattern : undefined;
        if (pattern !== undefined && (pattern.status === undefined || pattern.status === null || pattern.status === "")) {
          pattern.status = "True";
        }
      }
    }
  }
  const template = isRecord(spec.template) ? spec.template : undefined;
  const templateMetadata = isRecord(template?.metadata) ? template.metadata : undefined;
  const templateLabels = templateMetadata?.labels;
  if (Object.keys(object.metadata.labels ?? {}).length === 0 && isRecord(templateLabels)) {
    object.metadata.labels = Object.fromEntries(Object.entries(templateLabels).filter((entry): entry is [string, string] => typeof entry[1] === "string"));
  }
}

function validateJobFailurePolicy(spec: Record<string, unknown>, templateSpec: Record<string, unknown> | undefined, causes: StatusCause[]): void {
  const policy = isRecord(spec.podFailurePolicy) ? spec.podFailurePolicy : undefined;
  if (policy === undefined) return;
  const rules = policy.rules;
  if (!Array.isArray(rules)) {
    causes.push({ reason: "FieldValueRequired", message: "rules is required", field: "spec.podFailurePolicy.rules" });
    return;
  }
  if (rules.length > 20) {
    causes.push({ reason: "FieldValueTooMany", message: "must contain no more than 20 rules", field: "spec.podFailurePolicy.rules" });
  }
  const containerNames = new Set<string>();
  for (const list of [templateSpec?.containers, templateSpec?.initContainers]) {
    if (!Array.isArray(list)) continue;
    for (const value of list) {
      const name = isRecord(value) ? value.name : undefined;
      if (typeof name === "string") containerNames.add(name);
    }
  }
  rules.forEach((rawRule, index) => {
    const path = `spec.podFailurePolicy.rules[${index}]`;
    if (!isRecord(rawRule)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be an object", field: path });
      return;
    }
    const action = rawRule.action;
    if (action !== "Count" && action !== "Ignore" && action !== "FailJob" && action !== "FailIndex") {
      causes.push({ reason: "FieldValueNotSupported", message: "action must be Count, Ignore, FailJob, or FailIndex", field: path + ".action" });
    }
    if (action === "FailIndex" && spec.backoffLimitPerIndex === undefined) {
      causes.push({ reason: "FieldValueRequired", message: "backoffLimitPerIndex is required for FailIndex", field: "spec.backoffLimitPerIndex" });
    }
    const exitCodes = isRecord(rawRule.onExitCodes) ? rawRule.onExitCodes : undefined;
    const conditions = Array.isArray(rawRule.onPodConditions) ? rawRule.onPodConditions : [];
    if (exitCodes !== undefined && conditions.length > 0) {
      causes.push({ reason: "FieldValueForbidden", message: "onExitCodes and onPodConditions cannot both be specified", field: path });
    } else if (exitCodes === undefined && conditions.length === 0) {
      causes.push({ reason: "FieldValueRequired", message: "one of onExitCodes or onPodConditions is required", field: path });
    }
    if (exitCodes !== undefined) {
      if (exitCodes.operator !== "In" && exitCodes.operator !== "NotIn") {
        causes.push({ reason: "FieldValueNotSupported", message: "operator must be In or NotIn", field: path + ".onExitCodes.operator" });
      }
      const values = Array.isArray(exitCodes.values) ? exitCodes.values : [];
      if (values.length === 0) {
        causes.push({ reason: "FieldValueRequired", message: "at least one exit code is required", field: path + ".onExitCodes.values" });
      }
      if (values.length > 255) {
        causes.push({ reason: "FieldValueTooMany", message: "must contain no more than 255 values", field: path + ".onExitCodes.values" });
      }
      let previous = Number.NEGATIVE_INFINITY;
      const seen = new Set<number>();
      for (const value of values) {
        if (typeof value !== "number" || !Number.isSafeInteger(value)) {
          causes.push({ reason: "FieldValueInvalid", message: "exit codes must be integers", field: path + ".onExitCodes.values" });
          continue;
        }
        if (seen.has(value)) causes.push({ reason: "FieldValueDuplicate", message: "exit code values must be unique", field: path + ".onExitCodes.values" });
        if (value < previous) causes.push({ reason: "FieldValueInvalid", message: "exit code values must be in ascending order", field: path + ".onExitCodes.values" });
        if (exitCodes.operator === "In" && value === 0) causes.push({ reason: "FieldValueInvalid", message: "zero is not valid with the In operator", field: path + ".onExitCodes.values" });
        seen.add(value);
        previous = value;
      }
      if (exitCodes.containerName !== undefined &&
          (typeof exitCodes.containerName !== "string" || !containerNames.has(exitCodes.containerName))) {
        causes.push({ reason: "FieldValueInvalid", message: "must name a container or initContainer in the Pod template", field: path + ".onExitCodes.containerName" });
      }
    }
    if (conditions.length > 20) {
      causes.push({ reason: "FieldValueTooMany", message: "must contain no more than 20 conditions", field: path + ".onPodConditions" });
    }
    conditions.forEach((rawPattern, patternIndex) => {
      const pattern = isRecord(rawPattern) ? rawPattern : undefined;
      const patternPath = `${path}.onPodConditions[${patternIndex}]`;
      if (pattern === undefined || typeof pattern.type !== "string" || pattern.type.length === 0) {
        causes.push({ reason: "FieldValueRequired", message: "type is required", field: patternPath + ".type" });
      }
      if (pattern !== undefined && pattern.status !== "True" && pattern.status !== "False" && pattern.status !== "Unknown") {
        causes.push({ reason: "FieldValueNotSupported", message: "status must be True, False, or Unknown", field: patternPath + ".status" });
      }
    });
  });
  if (spec.podReplacementPolicy !== undefined && spec.podReplacementPolicy !== "Failed") {
    causes.push({ reason: "FieldValueNotSupported", message: "podReplacementPolicy must be Failed when podFailurePolicy is set", field: "spec.podReplacementPolicy" });
  }
}

function validateJobSuccessPolicy(spec: Record<string, unknown>, causes: StatusCause[]): void {
  const policy = isRecord(spec.successPolicy) ? spec.successPolicy : undefined;
  if (policy === undefined) return;
  const rules = policy.rules;
  if (!Array.isArray(rules) || rules.length === 0) {
    causes.push({ reason: "FieldValueRequired", message: "at least one rule is required", field: "spec.successPolicy.rules" });
    return;
  }
  if (rules.length > 20) {
    causes.push({ reason: "FieldValueTooMany", message: "must contain no more than 20 rules", field: "spec.successPolicy.rules" });
  }
  const completions = typeof spec.completions === "number" ? spec.completions : undefined;
  rules.forEach((rawRule, index) => {
    const path = `spec.successPolicy.rules[${index}]`;
    if (!isRecord(rawRule)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be an object", field: path });
      return;
    }
    const succeededIndexes = rawRule.succeededIndexes;
    const succeededCount = rawRule.succeededCount;
    if (typeof succeededIndexes !== "string" && succeededCount === undefined) {
      causes.push({ reason: "FieldValueRequired", message: "succeededCount or succeededIndexes is required", field: path });
    }
    let indexCount: number | undefined;
    if (succeededIndexes !== undefined) {
      if (typeof succeededIndexes !== "string" || succeededIndexes.length === 0 || succeededIndexes.length > 65_536 || completions === undefined) {
        causes.push({ reason: "FieldValueInvalid", message: "must be a non-empty valid index range", field: path + ".succeededIndexes" });
      } else {
        let count = 0;
        let previousEnd = -1;
        let valid = true;
        for (const entry of succeededIndexes.split(",")) {
          const match = /^(\d+)(?:-(\d+))?$/.exec(entry);
          if (match === null) {
            valid = false;
            break;
          }
          const first = Number(match[1]);
          const last = match[2] === undefined ? first : Number(match[2]);
          if (!Number.isSafeInteger(first) || !Number.isSafeInteger(last) || first <= previousEnd || last < first || last >= completions) {
            valid = false;
            break;
          }
          count += last - first + 1;
          previousEnd = last;
        }
        if (!valid) causes.push({ reason: "FieldValueInvalid", message: "must contain ordered, non-overlapping indexes within completions", field: path + ".succeededIndexes" });
        else indexCount = count;
      }
    }
    if (succeededCount !== undefined &&
        (typeof succeededCount !== "number" || !Number.isSafeInteger(succeededCount) || succeededCount < 0 ||
          completions === undefined || succeededCount > completions ||
          (indexCount !== undefined && succeededCount > indexCount))) {
      causes.push({ reason: "FieldValueInvalid", message: "must be non-negative and no greater than completions or the specified index count", field: path + ".succeededCount" });
    }
  });
}

function validateJob(object: KubernetesObject): void {
  const causes = objectCauses(object);
  const spec = isRecord(object.spec) ? object.spec : undefined;
  const template = isRecord(spec?.template) ? spec.template : undefined;
  const templateMetadata = isRecord(template?.metadata) ? template.metadata : undefined;
  const templateSpec = isRecord(template?.spec) ? template.spec : undefined;
  if (spec === undefined) causes.push({ reason: "FieldValueRequired", message: "spec is required", field: "spec" });
  else {
    if (spec.managedBy !== undefined && spec.managedBy !== null) {
      const managedBy = spec.managedBy;
      const parts = typeof managedBy === "string" ? managedBy.split("/") : [];
      const domain = parts[0] ?? "";
      const path = parts.slice(1).join("/");
      if (typeof managedBy !== "string" || managedBy.length > 63 || parts.length < 2 ||
          !validateDnsSubdomain(domain) || !/^[A-Za-z0-9/._~%!$&'()*+,;=:-]+$/.test(path)) {
        causes.push({ reason: "FieldValueInvalid", message: "must be a domain-prefixed path of at most 63 characters", field: "spec.managedBy" });
      }
    }
    for (const field of ["completions", "parallelism", "backoffLimit", "backoffLimitPerIndex", "maxFailedIndexes", "ttlSecondsAfterFinished"] as const) {
      const value = spec[field];
      if (value !== undefined && value !== null && (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0)) {
        causes.push({ reason: "FieldValueInvalid", message: "must be a non-negative integer", field: "spec." + field });
      } else if (value !== undefined && value !== null && value > 2_147_483_647) {
        causes.push({ reason: "FieldValueInvalid", message: "must be less than or equal to 2147483647", field: "spec." + field });
      }
    }
    if (spec.activeDeadlineSeconds !== undefined && spec.activeDeadlineSeconds !== null &&
        (typeof spec.activeDeadlineSeconds !== "number" || !Number.isSafeInteger(spec.activeDeadlineSeconds) || spec.activeDeadlineSeconds < 0)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be a non-negative integer", field: "spec.activeDeadlineSeconds" });
    }
    const mode = spec.completionMode;
    if (mode !== undefined && mode !== "NonIndexed" && mode !== "Indexed") {
      causes.push({ reason: "FieldValueNotSupported", message: "must be NonIndexed or Indexed", field: "spec.completionMode" });
    }
    if (mode === "Indexed" && (typeof spec.completions !== "number" || !Number.isSafeInteger(spec.completions) || spec.completions < 0)) {
      causes.push({ reason: "FieldValueRequired", message: "completions is required for Indexed Jobs", field: "spec.completions" });
    }
    if (mode === "Indexed" && typeof spec.completions === "number" && spec.completions > 0 &&
        typeof object.metadata.name === "string") {
      const hostname = `${object.metadata.name}-${spec.completions - 1}`;
      if (!validateDnsLabel(hostname)) causes.push({ reason: "FieldValueInvalid", field: "metadata.name",
        message: `will not be able to create a Pod with invalid DNS label: ${hostname}` });
    }
    if (mode === "Indexed" && typeof spec.parallelism === "number" && spec.parallelism > 100_000) {
      causes.push({ reason: "FieldValueInvalid", message: "must not exceed 100000 for Indexed Jobs", field: "spec.parallelism" });
    }
    if (spec.backoffLimitPerIndex !== undefined && mode !== "Indexed") {
      causes.push({ reason: "FieldValueForbidden", message: "backoffLimitPerIndex requires Indexed completion mode", field: "spec.backoffLimitPerIndex" });
    }
    if (spec.maxFailedIndexes !== undefined && mode !== "Indexed") {
      causes.push({ reason: "FieldValueForbidden", message: "maxFailedIndexes requires Indexed completion mode", field: "spec.maxFailedIndexes" });
    }
    if (spec.maxFailedIndexes !== undefined && spec.backoffLimitPerIndex === undefined) {
      causes.push({ reason: "FieldValueRequired", message: "backoffLimitPerIndex is required when maxFailedIndexes is specified", field: "spec.backoffLimitPerIndex" });
    }
    if (mode === "Indexed" && typeof spec.maxFailedIndexes === "number" && spec.maxFailedIndexes > 100_000) {
      causes.push({ reason: "FieldValueInvalid", message: "must not exceed 100000 for Indexed Jobs", field: "spec.maxFailedIndexes" });
    }
    if (mode === "Indexed" && typeof spec.completions === "number" && typeof spec.maxFailedIndexes === "number" &&
        spec.maxFailedIndexes > spec.completions) {
      causes.push({ reason: "FieldValueInvalid", message: "must be less than or equal to completions", field: "spec.maxFailedIndexes" });
    }
    if (mode === "Indexed" && typeof spec.completions === "number" && spec.completions > 100_000 && spec.backoffLimitPerIndex !== undefined) {
      if (spec.maxFailedIndexes === undefined) {
        causes.push({ reason: "FieldValueRequired", message: "maxFailedIndexes is required when completions exceeds 100000", field: "spec.maxFailedIndexes" });
      }
      if (typeof spec.parallelism === "number" && spec.parallelism > 10_000) {
        causes.push({ reason: "FieldValueInvalid", message: "must not exceed 10000 when completions exceeds 100000 with per-index backoff", field: "spec.parallelism" });
      }
      if (typeof spec.maxFailedIndexes === "number" && spec.maxFailedIndexes > 10_000) {
        causes.push({ reason: "FieldValueInvalid", message: "must not exceed 10000 when completions exceeds 100000 with per-index backoff", field: "spec.maxFailedIndexes" });
      }
    }
    if (spec.successPolicy !== undefined && mode !== "Indexed") {
      causes.push({ reason: "FieldValueForbidden", message: "successPolicy requires Indexed completion mode", field: "spec.successPolicy" });
    }
    const replacementPolicy = spec.podReplacementPolicy;
    if (replacementPolicy !== undefined && replacementPolicy !== "TerminatingOrFailed" && replacementPolicy !== "Failed") {
      causes.push({ reason: "FieldValueNotSupported", message: "must be TerminatingOrFailed or Failed", field: "spec.podReplacementPolicy" });
    }
    const restartPolicy = templateSpec?.restartPolicy;
    if (restartPolicy !== undefined && restartPolicy !== "Never" && restartPolicy !== "OnFailure") {
      causes.push({ reason: "FieldValueNotSupported", message: "must be Never or OnFailure for a Job", field: "spec.template.spec.restartPolicy" });
    }
    if (spec.podFailurePolicy !== undefined && restartPolicy !== undefined && restartPolicy !== "Never") {
      causes.push({ reason: "FieldValueForbidden", message: "podFailurePolicy requires restartPolicy Never", field: "spec.podFailurePolicy" });
    }
    validateJobFailurePolicy(spec, templateSpec, causes);
    validateJobSuccessPolicy(spec, causes);
    const selector = isRecord(spec.selector) ? spec.selector : undefined;
    if (selector === undefined && spec.manualSelector === true) {
      causes.push({ reason: "FieldValueRequired", message: "selector is required when manualSelector is true", field: "spec.selector" });
    } else if (selector !== undefined) {
      const matchLabels = isRecord(selector.matchLabels) ? selector.matchLabels : {};
      const expressions = Array.isArray(selector.matchExpressions) ? selector.matchExpressions : [];
      if (spec.manualSelector === true && Object.keys(matchLabels).length === 0 && expressions.length === 0) {
        causes.push({ reason: "FieldValueInvalid", message: "manual selector must not be empty", field: "spec.selector" });
      }
      const labels = isRecord(templateMetadata?.labels) ? templateMetadata.labels : {};
      const matchesLabels = Object.entries(matchLabels).every(([key, value]) => labels[key] === value);
      const matchesExpressions = expressions.every((entry) => {
        if (!isRecord(entry) || typeof entry.key !== "string") return false;
        const actual = labels[entry.key];
        const values = Array.isArray(entry.values) ? entry.values : [];
        switch (entry.operator) {
          case "In": return actual !== undefined && values.includes(actual);
          case "NotIn": return actual === undefined || !values.includes(actual);
          case "Exists": return actual !== undefined;
          case "DoesNotExist": return actual === undefined;
          default: return false;
        }
      });
      if (!matchesLabels || !matchesExpressions) {
        causes.push({ reason: "FieldValueInvalid", message: "selector does not match template labels", field: "spec.template.metadata.labels" });
      }
    }
  }
  if (template === undefined || templateSpec === undefined) {
    causes.push({ reason: "FieldValueRequired", message: "template and template.spec are required", field: "spec.template" });
  }
  if (causes.length > 0) throw invalid("Job", object.metadata?.name, causes);
}

function defaultCronJob(object: KubernetesObject): void {
  const spec = isRecord(object.spec) ? object.spec : undefined;
  if (spec === undefined) return;
  if (spec.concurrencyPolicy === undefined || spec.concurrencyPolicy === null || spec.concurrencyPolicy === "") {
    spec.concurrencyPolicy = "Allow";
  }
  if (spec.suspend === undefined || spec.suspend === null) spec.suspend = false;
  if (spec.successfulJobsHistoryLimit === undefined || spec.successfulJobsHistoryLimit === null) {
    spec.successfulJobsHistoryLimit = 3;
  }
  if (spec.failedJobsHistoryLimit === undefined || spec.failedJobsHistoryLimit === null) {
    spec.failedJobsHistoryLimit = 1;
  }
}

function validateCronJob(object: KubernetesObject): void {
  const causes = objectCauses(object);
  const spec = isRecord(object.spec) ? object.spec : undefined;
  if (spec === undefined) {
    causes.push({ reason: "FieldValueRequired", message: "spec is required", field: "spec" });
  } else {
    if (typeof spec.schedule !== "string" || spec.schedule.trim() === "") {
      causes.push({ reason: "FieldValueRequired", message: "schedule is required", field: "spec.schedule" });
    } else {
      try {
        parseCronSchedule(spec.schedule);
      } catch (error) {
        causes.push({
          reason: "FieldValueInvalid",
          message: error instanceof Error ? error.message : "must be a valid five-field cron schedule",
          field: "spec.schedule",
        });
      }
    }
    const timeZone = spec.timeZone;
    if (timeZone !== undefined && timeZone !== null &&
        (typeof timeZone !== "string" || !validateTimeZone(timeZone))) {
      causes.push({ reason: "FieldValueInvalid", message: "must be a valid IANA time zone", field: "spec.timeZone" });
    }
    if (spec.concurrencyPolicy !== undefined &&
        spec.concurrencyPolicy !== "Allow" && spec.concurrencyPolicy !== "Forbid" && spec.concurrencyPolicy !== "Replace") {
      causes.push({ reason: "FieldValueNotSupported", message: "must be Allow, Forbid, or Replace", field: "spec.concurrencyPolicy" });
    }
    if (spec.startingDeadlineSeconds !== undefined && spec.startingDeadlineSeconds !== null &&
        (typeof spec.startingDeadlineSeconds !== "number" || !Number.isSafeInteger(spec.startingDeadlineSeconds) || spec.startingDeadlineSeconds < 0)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be a non-negative integer", field: "spec.startingDeadlineSeconds" });
    }
    for (const field of ["successfulJobsHistoryLimit", "failedJobsHistoryLimit"] as const) {
      const value = spec[field];
      if (value !== undefined && value !== null && (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0)) {
        causes.push({ reason: "FieldValueInvalid", message: "must be a non-negative integer", field: "spec." + field });
      }
    }
    if (spec.suspend !== undefined && typeof spec.suspend !== "boolean") {
      causes.push({ reason: "FieldValueInvalid", message: "must be a boolean", field: "spec.suspend" });
    }
    const jobTemplate = isRecord(spec.jobTemplate) ? spec.jobTemplate : undefined;
    const jobSpec = isRecord(jobTemplate?.spec) ? jobTemplate.spec : undefined;
    const podTemplate = isRecord(jobSpec?.template) ? jobSpec.template : undefined;
    const podSpec = isRecord(podTemplate?.spec) ? podTemplate.spec : undefined;
    if (jobSpec === undefined || podTemplate === undefined || podSpec === undefined) {
      causes.push({ reason: "FieldValueRequired", message: "jobTemplate.spec.template.spec is required", field: "spec.jobTemplate.spec.template" });
    } else {
      const templateMetadata = isRecord(jobTemplate?.metadata) ? jobTemplate.metadata : {};
      const nestedJob: KubernetesObject = {
        apiVersion: "batch/v1",
        kind: "Job",
        metadata: {
          name: "cronjob-template",
          labels: isRecord(templateMetadata.labels) ? templateMetadata.labels as Record<string, string> : {},
        },
        spec: structuredClone(jobSpec),
      };
      try {
        defaultJob(nestedJob);
        validateJob(nestedJob);
      } catch (error) {
        if (!(error instanceof ApiError) || !Array.isArray(error.details.causes)) throw error;
        causes.push(...error.details.causes.map((cause) => ({
          ...cause,
          field: "spec.jobTemplate.spec." + (cause.field?.replace(/^spec\./, "") ?? ""),
        })));
      }
    }
  }
  if (causes.length > 0) throw invalid("CronJob", object.metadata?.name, causes);
}

function define(
  plural: string,
  kind: string,
  namespaced: boolean,
  options: {
    singularName?: string;
    shortNames?: string[];
    subresources?: string[];
    implementedSubresources?: string[];
    verbs?: string[];
    validate?: (object: KubernetesObject) => void;
    generateNameValidation?: ResourceDefinition["generateNameValidation"];
  } = {},
): ResourceDefinition {
  return {
    apiVersion: "v1",
    group: "",
    version: "v1",
    plural,
    singularName: options.singularName ?? kind.toLowerCase(),
    kind,
    namespaced,
    verbs: options.verbs ?? ["create", "delete", "deletecollection", "get", "list", "patch", "update", "watch"],
    shortNames: options.shortNames,
    subresources: options.subresources,
    implementedSubresources: options.implementedSubresources,
    generateNameValidation: options.generateNameValidation ?? "dns-subdomain",
    validate: options.validate ?? validateGeneric,
  };
}

export const CORE_V1_RESOURCES: ResourceDefinition[] = [
  define("bindings", "Binding", true, { verbs: ["create"] }),
  define("componentstatuses", "ComponentStatus", false, { shortNames: ["cs"], verbs: ["get", "list"] }),
  define("configmaps", "ConfigMap", true, { shortNames: ["cm"], validate: validateConfigMap }),
  define("endpoints", "Endpoints", true, { shortNames: ["ep"] }),
  define("events", "Event", true, { shortNames: ["ev"] }),
  define("limitranges", "LimitRange", true, { shortNames: ["limits"], validate: validateLimitRange }),
  define("namespaces", "Namespace", false, {
    shortNames: ["ns"],
    subresources: ["status", "finalize"],
    generateNameValidation: "dns-label",
    validate: validateNamespace,
  }),
  define("nodes", "Node", false, { shortNames: ["no"], subresources: ["status", "proxy"], validate: validateNode }),
  define("persistentvolumeclaims", "PersistentVolumeClaim", true, { shortNames: ["pvc"], subresources: ["status"] }),
  define("persistentvolumes", "PersistentVolume", false, {
    shortNames: ["pv"],
    subresources: ["status"],
    validate: validatePersistentVolume,
  }),
  define("pods", "Pod", true, {
    shortNames: ["po"],
    subresources: ["binding", "status", "eviction", "ephemeralcontainers", "exec", "attach", "portforward", "resize", "log", "proxy"],
    validate: validatePod,
  }),
  define("podtemplates", "PodTemplate", true),
  define("replicationcontrollers", "ReplicationController", true, {
    shortNames: ["rc"],
    subresources: ["scale", "status"],
  }),
  define("resourcequotas", "ResourceQuota", true, { shortNames: ["quota"], validate: validateResourceQuota }),
  define("secrets", "Secret", true),
  define("serviceaccounts", "ServiceAccount", true, { shortNames: ["sa"], subresources: ["token"] }),
  define("services", "Service", true, {
    shortNames: ["svc"],
    subresources: ["status", "proxy"],
    generateNameValidation: "dns-label",
    validate: validateService,
  }),
];

const POLICY_V1_RESOURCES: ResourceDefinition[] = [{
  apiVersion: "policy/v1",
  group: "policy",
  version: "v1",
  plural: "poddisruptionbudgets",
  singularName: "poddisruptionbudget",
  kind: "PodDisruptionBudget",
  namespaced: true,
  verbs: ["create", "delete", "deletecollection", "get", "list", "patch", "update", "watch"],
  subresources: ["status"],
  implementedSubresources: ["status"],
  validate: validatePodDisruptionBudget,
}];

const SCHEDULING_V1_RESOURCES: ResourceDefinition[] = [{
  apiVersion: "scheduling.k8s.io/v1",
  group: "scheduling.k8s.io",
  version: "v1",
  plural: "priorityclasses",
  singularName: "priorityclass",
  kind: "PriorityClass",
  namespaced: false,
  verbs: ["create", "delete", "deletecollection", "get", "list", "patch", "update", "watch"],
  validate: validatePriorityClass,
}];

const STORAGE_V1_RESOURCES: ResourceDefinition[] = [{
  apiVersion: "storage.k8s.io/v1",
  group: "storage.k8s.io",
  version: "v1",
  plural: "volumeattributesclasses",
  singularName: "volumeattributesclass",
  kind: "VolumeAttributesClass",
  namespaced: false,
  verbs: ["create", "delete", "deletecollection", "get", "list", "patch", "update", "watch"],
  validate: validateVolumeAttributesClass,
}, {
  apiVersion: "storage.k8s.io/v1",
  group: "storage.k8s.io",
  version: "v1",
  plural: "volumeattachments",
  singularName: "volumeattachment",
  kind: "VolumeAttachment",
  namespaced: false,
  verbs: ["create", "delete", "deletecollection", "get", "list", "patch", "update", "watch"],
  subresources: ["status"],
  implementedSubresources: ["status"],
}];

function draResourceDefinition(
  version: "v1" | "v1beta1" | "v1beta2",
  plural: string,
  singularName: string,
  kind: string,
  namespaced: boolean,
  validate: (object: KubernetesObject) => void,
): ResourceDefinition {
  return {
    apiVersion: `resource.k8s.io/${version}`,
    group: "resource.k8s.io",
    version,
    plural,
    singularName,
    kind,
    namespaced,
    verbs: [],
    validate,
  };
}

const DRA_RESOURCE_RESOURCES: ResourceDefinition[] = (["v1", "v1beta1", "v1beta2"] as const).flatMap((version) => [
  draResourceDefinition(version, "resourceclaims", "resourceclaim", "ResourceClaim", true, validateResourceClaimCapacityRequests),
  draResourceDefinition(version, "resourceclaimtemplates", "resourceclaimtemplate", "ResourceClaimTemplate", true, validateResourceClaimTemplateCapacityRequests),
  draResourceDefinition(version, "resourceslices", "resourceslice", "ResourceSlice", false, validateResourceSliceCapacities),
]);

const metricsResourceListSchema = {
  type: "object",
  additionalProperties: { $ref: "#/definitions/io.k8s.apimachinery.pkg.api.resource.Quantity" },
};

const METRICS_V1BETA1_RESOURCES: ResourceDefinition[] = [{
  apiVersion: "metrics.k8s.io/v1beta1",
  group: "metrics.k8s.io",
  version: "v1beta1",
  plural: "nodes",
  singularName: "node",
  kind: "NodeMetrics",
  namespaced: false,
  verbs: ["get", "list"],
  listKind: "NodeMetricsList",
  schemaName: "io.k8s.metrics.v1beta1.NodeMetrics",
  openApiSchema: {
    type: "object",
    properties: {
      apiVersion: { type: "string" },
      kind: { type: "string" },
      metadata: { $ref: "#/definitions/io.k8s.apimachinery.pkg.apis.meta.v1.ObjectMeta" },
      timestamp: { type: "string", format: "date-time" },
      window: { type: "string" },
      usage: metricsResourceListSchema,
    },
    required: ["timestamp", "window", "usage"],
  },
}, {
  apiVersion: "metrics.k8s.io/v1beta1",
  group: "metrics.k8s.io",
  version: "v1beta1",
  plural: "pods",
  singularName: "pod",
  kind: "PodMetrics",
  namespaced: true,
  verbs: ["get", "list"],
  listKind: "PodMetricsList",
  schemaName: "io.k8s.metrics.v1beta1.PodMetrics",
  openApiSchema: {
    type: "object",
    properties: {
      apiVersion: { type: "string" },
      kind: { type: "string" },
      metadata: { $ref: "#/definitions/io.k8s.apimachinery.pkg.apis.meta.v1.ObjectMeta" },
      timestamp: { type: "string", format: "date-time" },
      window: { type: "string" },
      containers: {
        type: "array",
        items: {
          type: "object",
          properties: {
            name: { type: "string" },
            usage: metricsResourceListSchema,
          },
          required: ["name", "usage"],
        },
      },
    },
    required: ["timestamp", "window", "containers"],
  },
}];

const METRICS_RESOURCES = (["v1", "v1beta1"] as const).flatMap((version) =>
  METRICS_V1BETA1_RESOURCES.map((resource) => ({
    ...resource,
    apiVersion: `metrics.k8s.io/${version}`,
    version,
    schemaName: `io.k8s.metrics.${version}.${resource.kind}`,
  })),
);

interface OpenApiSpecification {
  paths?: Record<string, Record<string, unknown>>;
  definitions?: Record<string, unknown>;
}

const upstreamSpecifications = new Map<EmulationVersion, OpenApiSpecification>();

function loadOpenApiSpecification(version: EmulationVersion = "1.37"): OpenApiSpecification {
  const cached = upstreamSpecifications.get(version);
  if (cached !== undefined) return cached;
  const source = readFileSync(new URL(`../../upstream/v${version}/swagger.json`, import.meta.url), "utf8");
  const specification = JSON.parse(source) as OpenApiSpecification;
  upstreamSpecifications.set(version, specification);
  clearIndexedOpenApiDefinitions(version);
  return specification;
}

function openApiDefinitions(version: EmulationVersion = "1.37"): Record<string, unknown> {
  return upstreamSpecifications.get(version)?.definitions ?? indexedOpenApiDefinitions(version);
}

export function hasBuiltinOpenApiSchema(resource: ResourceDefinition, version: EmulationVersion): boolean {
  if (resource.schemaName === undefined) return false;
  const specification = upstreamSpecifications.get(version);
  return specification?.definitions === undefined
    ? hasIndexedOpenApiDefinition(resource.schemaName, version)
    : Object.hasOwn(specification.definitions, resource.schemaName);
}

interface SchemaValidationState {
  mode: FieldValidationMode;
  causes: StatusCause[];
  unknownFields: string[];
  warnings: string[];
  definitions: Record<string, unknown>;
  builtinSchema: boolean;
}

interface SchemaObjectFields {
  properties: Record<string, unknown>;
  required: string[];
  defaults: Array<[string, Record<string, unknown>]>;
  hasProperties: boolean;
}

// Bundled schemas are immutable. Custom schemas are evaluated on each request.
const builtinSchemaObjectFields = new WeakMap<Record<string, unknown>, SchemaObjectFields>();

function schemaObjectFields(schema: Record<string, unknown>): SchemaObjectFields {
  const cached = builtinSchemaObjectFields.get(schema);
  if (cached !== undefined) return cached;
  const embedded = schema["x-kubernetes-embedded-resource"] === true;
  const declared = isRecord(schema.properties) ? schema.properties : {};
  const properties = embedded ? {
    apiVersion: { type: "string" }, kind: { type: "string" },
    metadata: { $ref: "#/definitions/io.k8s.apimachinery.pkg.apis.meta.v1.ObjectMeta" },
    ...declared,
  } : declared;
  const required = [...new Set([...(embedded ? ["apiVersion", "kind"] : []), ...(Array.isArray(schema.required)
    ? schema.required.filter((entry): entry is string => typeof entry === "string") : [])])];
  const entries = Object.entries(properties);
  const defaults = entries.filter((entry): entry is [string, Record<string, unknown>] =>
    isRecord(entry[1]) && Object.hasOwn(entry[1], "default"));
  const fields = { properties, required, defaults, hasProperties: entries.length > 0 };
  builtinSchemaObjectFields.set(schema, fields);
  return fields;
}

function openApiDefinitionName(reference: string): string {
  const name = reference.slice("#/definitions/".length);
  return name.includes("~") || name.includes("%")
    ? decodeURIComponent(name.replaceAll("~1", "/").replaceAll("~0", "~")) : name;
}

function fieldPath(parent: string, child: string): string {
  return parent === "" ? child : parent + "." + child;
}

function addSchemaCause(
  state: SchemaValidationState,
  field: string,
  message: string,
  reason = "FieldValueInvalid",
): void {
  if (state.causes.length >= 100) return;
  state.causes.push({ reason, message, field });
}

function matchesSchemaType(value: unknown, type: string): boolean {
  switch (type) {
    case "object": return isRecord(value);
    case "array": return Array.isArray(value);
    case "string": return typeof value === "string";
    case "boolean": return typeof value === "boolean";
    case "integer": return typeof value === "number" && Number.isInteger(value);
    case "number": return typeof value === "number" && Number.isFinite(value);
    default: return true;
  }
}

function applyOpenApiSchema(
  value: unknown,
  schema: Record<string, unknown>,
  path: string,
  state: SchemaValidationState,
  depth = 0,
): unknown {
  if (depth > 128) {
    addSchemaCause(state, path, "exceeds the maximum schema nesting depth");
    return value;
  }

  const reference = schema.$ref;
  if (typeof reference === "string" && reference.startsWith("#/definitions/")) {
    const name = openApiDefinitionName(reference);
    if ((name === "io.k8s.apimachinery.pkg.apis.meta.v1.FieldsV1" ||
      name === "io.k8s.apimachinery.pkg.runtime.RawExtension") && isRecord(value)) return value;
    const definition = state.definitions[name];
    if (isRecord(definition)) {
      value = applyOpenApiSchema(value, definition, path, state, depth + 1);
      if (Object.keys(schema).every((key) => key === "$ref" || key === "description" || key === "title")) {
        return value;
      }
    }
  }
  if (value === null) return value;

  const type = typeof schema.type === "string"
    ? schema.type
    : isRecord(schema.properties) || schema.additionalProperties !== undefined
      ? "object"
      : undefined;
  const intOrString = schema["x-kubernetes-int-or-string"] === true || schema.format === "int-or-string";
  if (intOrString) {
    if (typeof value !== "string" && !(typeof value === "number" && Number.isInteger(value) && value >= -2_147_483_648 && value <= 2_147_483_647)) {
      addSchemaCause(state, path, "must be a string or signed 32-bit integer");
    }
    return value;
  }
  if (type !== undefined && !matchesSchemaType(value, type)) {
    addSchemaCause(state, path, "must be of type " + type);
    return value;
  }

  if (Array.isArray(schema.enum) && !schema.enum.some((allowed) => isDeepStrictEqual(allowed, value))) {
    addSchemaCause(state, path, "Unsupported value: " + JSON.stringify(value) + ": supported values: " +
      schema.enum.map((allowed) => JSON.stringify(allowed)).join(", "), "FieldValueNotSupported");
  }

  if (typeof value === "number") {
    if (typeof schema.minimum === "number" && value < schema.minimum) {
      addSchemaCause(state, path, "must be greater than or equal to " + schema.minimum);
    }
    if (typeof schema.maximum === "number" && value > schema.maximum) {
      addSchemaCause(state, path, "must be less than or equal to " + schema.maximum);
    }
    if (schema.format === "int32" && (value < -2_147_483_648 || value > 2_147_483_647)) {
      addSchemaCause(state, path, "must fit in a signed 32-bit integer");
    }
  }

  if (typeof value === "string") {
    if (typeof schema.minLength === "number" || typeof schema.maxLength === "number") {
      const length = [...value].length;
      if (typeof schema.minLength === "number" && length < schema.minLength) {
        addSchemaCause(state, path, "must be at least " + schema.minLength + " characters long");
      }
      if (typeof schema.maxLength === "number" && length > schema.maxLength) {
        addSchemaCause(state, path, "must be at most " + schema.maxLength + " characters long");
      }
    }
    if (typeof schema.pattern === "string") {
      try {
        if (!compileRE2(schema.pattern).test(value)) addSchemaCause(state, path, "must match pattern " + schema.pattern);
      } catch {
        addSchemaCause(state, path, "has an invalid validation pattern");
      }
    }
    if (schema.format === "date-time" && !Number.isFinite(Date.parse(value))) {
      addSchemaCause(state, path, "must be a valid date-time");
    }
  }

  if (Array.isArray(value)) {
    if (typeof schema.minItems === "number" && value.length < schema.minItems) {
      addSchemaCause(state, path, "must contain at least " + schema.minItems + " items");
    }
    if (typeof schema.maxItems === "number" && value.length > schema.maxItems) {
      addSchemaCause(state, path, "must contain at most " + schema.maxItems + " items");
    }
    if (schema.uniqueItems === true) {
      for (let index = 0; index < value.length; index += 1) {
        if (value.slice(0, index).some((item) => isDeepStrictEqual(item, value[index]))) {
          addSchemaCause(state, path + "[" + index + "]", "must be unique");
        }
      }
    }
    if (isRecord(schema.items)) {
      return value.map((item, index) => applyOpenApiSchema(item, schema.items as Record<string, unknown>, path + "[" + index + "]", state, depth + 1));
    }
    return value;
  }

  if (!isRecord(value)) return value;
  const embedded = schema["x-kubernetes-embedded-resource"] === true;
  const fields = state.builtinSchema ? schemaObjectFields(schema) : undefined;
  const properties: Record<string, unknown> = fields?.properties ?? {
    ...(embedded ? { apiVersion: { type: "string" }, kind: { type: "string" },
      metadata: { $ref: "#/definitions/io.k8s.apimachinery.pkg.apis.meta.v1.ObjectMeta" } } : {}),
    ...(isRecord(schema.properties) ? schema.properties : {}),
  };
  const required = fields?.required ?? [...new Set([...(embedded ? ["apiVersion", "kind"] : []), ...(Array.isArray(schema.required)
    ? schema.required.filter((entry): entry is string => typeof entry === "string")
    : [])])];
  for (const property of required) {
    if (!Object.hasOwn(value, property)) {
      addSchemaCause(state, fieldPath(path, property), "Required value", "FieldValueRequired");
    }
  }
  if (embedded) {
    if (typeof value.apiVersion === "string" && (value.apiVersion === "" || value.apiVersion.split("/").length > 2)) {
      addSchemaCause(state, fieldPath(path, "apiVersion"), "must be a valid API version");
    }
    if (typeof value.kind === "string" && (value.kind.length > 63 || !/^[a-z](?:[-a-z0-9]*[a-z0-9])?$/.test(value.kind.toLowerCase()))) {
      addSchemaCause(state, fieldPath(path, "kind"), "must be a valid resource kind");
    }
  }
  if (typeof schema.minProperties === "number" && Object.keys(value).length < schema.minProperties) {
    addSchemaCause(state, path, "must have at least " + schema.minProperties + " properties");
  }
  if (typeof schema.maxProperties === "number" && Object.keys(value).length > schema.maxProperties) {
    addSchemaCause(state, path, "must have at most " + schema.maxProperties + " properties");
  }

  const additionalProperties = schema.additionalProperties;
  const preserveUnknown = schema["x-kubernetes-preserve-unknown-fields"] === true;
  const output: Record<string, unknown> = {};
  for (const [key, child] of Object.entries(value)) {
    const childSchema = Object.hasOwn(properties, key) ? properties[key] : undefined;
    let entry: unknown;
    if (isRecord(childSchema)) {
      entry = applyOpenApiSchema(child, childSchema, fieldPath(path, key), state, depth + 1);
    } else if (isRecord(additionalProperties)) {
      entry = applyOpenApiSchema(child, additionalProperties, fieldPath(path, key), state, depth + 1);
    } else if (additionalProperties === true || preserveUnknown ||
      (fields === undefined ? Object.keys(properties).length === 0 : !fields.hasProperties) && type === undefined) {
      entry = child;
    } else {
      const unknownPath = fieldPath(path, key);
      if (state.unknownFields.length < 100) state.unknownFields.push(unknownPath);
      if (state.mode === "Warn" && state.warnings.length < 100) state.warnings.push(unknownPath);
      continue;
    }
    if (key in output) Object.defineProperty(output, key, { value: entry, enumerable: true, configurable: true, writable: true });
    else output[key] = entry;
  }
  for (const [key, childSchema] of fields?.defaults ?? Object.entries(properties)) {
    if (!Object.hasOwn(output, key) && !Object.hasOwn(value, key) && isRecord(childSchema) && Object.hasOwn(childSchema, "default")) {
      output[key] = applyOpenApiSchema(
        structuredClone(childSchema.default),
        childSchema,
        fieldPath(path, key),
        state,
        depth + 1,
      );
    }
  }
  return output;
}

function validateAndPruneObject(
  value: KubernetesObject,
  resource: ResourceDefinition,
  options: NormalizeObjectOptions,
): { value: KubernetesObject; unknownFields: string[]; warnings: string[]; causes: StatusCause[] } {
  const definitions = openApiDefinitions(resource.schemaVersion);
  const schema = resource.openApiSchema ?? (resource.schemaName === undefined ? undefined : definitions[resource.schemaName]);
  if (!isRecord(schema)) return { value, unknownFields: [], warnings: [], causes: [] };
  const state: SchemaValidationState = {
    mode: options.fieldValidation ?? "Warn",
    causes: [],
    unknownFields: [],
    warnings: [],
    definitions,
    builtinSchema: resource.openApiSchema === undefined,
  };
  const normalized = applyOpenApiSchema(value, schema, "", state);
  return {
    value: isRecord(normalized) ? normalized as unknown as KubernetesObject : value,
    unknownFields: state.unknownFields,
    warnings: state.warnings,
    causes: state.causes,
  };
}

function openApiSchemaForPath(
  resource: ResourceDefinition,
  path: string[],
  resolveFinalReference: boolean,
): Record<string, unknown> | undefined {
  const definitions = openApiDefinitions(resource.schemaVersion);
  let schema: unknown = resource.openApiSchema ?? (resource.schemaName === undefined ? undefined : definitions[resource.schemaName]);
  const resolve = (value: unknown): Record<string, unknown> | undefined => {
    if (!isRecord(value)) return undefined;
    const reference = value.$ref;
    if (typeof reference !== "string" || !reference.startsWith("#/definitions/")) return value;
    const name = openApiDefinitionName(reference);
    const definition = definitions[name];
    if (!isRecord(definition)) return value;
    const { $ref: _reference, ...overrides } = value;
    return { ...definition, ...overrides };
  };
  for (const segment of path) {
    const current = resolve(schema);
    if (current === undefined) return undefined;
    if ((segment === "@item" || segment.startsWith("k:") || segment.startsWith("v:") || segment.startsWith("i:")) && isRecord(current.items)) {
      schema = current.items;
      continue;
    }
    const properties = isRecord(current.properties) ? current.properties : undefined;
    const additionalProperties = current.additionalProperties;
    if (properties !== undefined && Object.hasOwn(properties, segment) && isRecord(properties[segment])) schema = properties[segment];
    else if (isRecord(additionalProperties)) schema = additionalProperties;
    else return undefined;
  }
  return resolveFinalReference ? resolve(schema) : isRecord(schema) ? schema : undefined;
}

export function openApiSchemaAtPath(resource: ResourceDefinition, path: string[]): Record<string, unknown> | undefined {
  return openApiSchemaForPath(resource, path, true);
}

export function openApiSemanticEqual(
  resource: ResourceDefinition,
  path: string[],
  left: unknown,
  right: unknown,
): boolean {
  if (isDeepStrictEqual(left, right)) return true;
  const definitions = openApiDefinitions(resource.schemaVersion);
  const quantity = (value: unknown): bigint | undefined => {
    const negative = typeof value === "string" ? value.startsWith("-") : typeof value === "number" && value < 0;
    const magnitude = negative && typeof value === "string" ? value.slice(1) :
      negative && typeof value === "number" ? -value : value;
    const parsed = parseExactResourceQuantity(magnitude);
    return parsed === undefined || !negative ? parsed : -parsed;
  };
  const equal = (a: unknown, b: unknown, schema: unknown): boolean => {
    if (isDeepStrictEqual(a, b)) return true;
    if (!isRecord(schema)) return false;
    const reference = schema.$ref;
    if (reference === "#/definitions/io.k8s.apimachinery.pkg.api.resource.Quantity") {
      const first = quantity(a), second = quantity(b);
      return first !== undefined && second !== undefined && first === second;
    }
    if (typeof reference === "string" && reference.startsWith("#/definitions/")) {
      const name = openApiDefinitionName(reference);
      const definition = definitions[name];
      if (!isRecord(definition)) return false;
      schema = { ...definition, ...schema };
    }
    if (!isRecord(schema)) return false;
    const map = isRecord(schema.additionalProperties) || schema.additionalProperties === true;
    if (a == null || b == null) {
      const other = a == null ? b : a;
      return other == null || (schema.type === "array" && Array.isArray(other) && other.length === 0) ||
        (map && isRecord(other) && Object.keys(other).length === 0);
    }
    if (Array.isArray(a) || Array.isArray(b)) {
      return Array.isArray(a) && Array.isArray(b) && a.length === b.length &&
        a.every((item, index) => equal(item, b[index], schema.items));
    }
    if (isRecord(a) && isRecord(b)) {
      const properties = isRecord(schema.properties) ? schema.properties : {};
      return [...new Set([...Object.keys(a), ...Object.keys(b)])].every((key) =>
        equal(a[key], b[key], properties[key] ?? (map ? schema.additionalProperties : undefined)));
    }
    return false;
  };
  // Keep the final reference so quantity values can be compared by value.
  return equal(left, right, openApiSchemaForPath(resource, path, false));
}

export function validateResourceSchema(
  value: unknown,
  resource: ResourceDefinition,
  kind: string,
  name: string | undefined,
  options: NormalizeObjectOptions = {},
): unknown {
  const result = validateAndPruneObject(value as KubernetesObject, resource, options);
  const duplicates = options.duplicateFields ?? [];
  if (options.fieldValidation === "Strict" && (result.unknownFields.length > 0 || duplicates.length > 0)) {
    const unknownFields = [...new Set(result.unknownFields)];
    const problems = [...unknownFields.map((field) => "unknown field " + JSON.stringify(field)),
      ...duplicates.map((field) => "duplicate field " + JSON.stringify(field))];
    throw new ApiError("BadRequest", "strict decoding error: " + problems.join(", "), {
      name,
      kind,
      causes: unknownFields.map((field) => ({ reason: "FieldValueNotSupported", message: "unknown field", field })),
    });
  }
  if ((options.fieldValidation ?? "Warn") === "Warn") {
    options.warnings?.push(...duplicates.map((field) => "duplicate field " + JSON.stringify(field)));
  }
  if (result.causes.length > 0) throw invalid(kind, name, result.causes);
  options.warnings?.push(...result.warnings);
  return result.value;
}

export function resourceUnknownFields(value: KubernetesObject, resource: ResourceDefinition): string[] {
  return validateAndPruneObject(value, resource, { fieldValidation: "Strict" }).unknownFields;
}

export function validateOpenApiObject(
  value: unknown,
  schemaName: string,
  kind: string,
  name: string | undefined,
  options: NormalizeObjectOptions = {},
): unknown {
  return validateResourceSchema(value, { schemaName, kind } as ResourceDefinition, kind, name, options);
}

interface ParsedApiPath {
  group: string;
  version: string;
  plural: string;
  namespaced: boolean;
  subresource?: string;
}

function resourceKey(group: string, version: string, plural: string): string {
  return group + "/" + version + "/" + plural;
}

function apiVersionFor(group: string, version: string): string {
  return group === "" ? version : group + "/" + version;
}

function parseApiPath(path: string): ParsedApiPath | undefined {
  const segments = path.split("/").filter(Boolean);
  let group: string;
  let version: string;
  let resourceSegments: string[];
  if (segments[0] === "api" && segments[1] !== undefined) {
    group = "";
    version = segments[1];
    resourceSegments = segments.slice(2);
  } else if (
    segments[0] === "apis" &&
    segments[1] !== undefined &&
    segments[2] !== undefined
  ) {
    group = segments[1];
    version = segments[2];
    resourceSegments = segments.slice(3);
  } else {
    return undefined;
  }
  if (resourceSegments.length === 0) return undefined;

  let namespaced = false;
  let plural: string | undefined;
  let remaining: string[];
  if (
    resourceSegments[0] === "namespaces" &&
    resourceSegments[1] === "{namespace}" &&
    resourceSegments[2] !== undefined
  ) {
    namespaced = true;
    plural = resourceSegments[2];
    remaining = resourceSegments.slice(3);
  } else {
    plural = resourceSegments[0];
    remaining = resourceSegments.slice(1);
  }
  if (plural === undefined || plural.startsWith("{")) return undefined;

  const subresource = remaining[0] === "{name}" && remaining.length > 1
    ? remaining.slice(1).join("/")
    : undefined;
  return {
    group,
    version,
    plural,
    namespaced,
    ...(subresource === undefined ? {} : { subresource }),
  };
}

function mergeForwardOpenApi(
  paths: Record<string, unknown>, schemas: Record<string, unknown>,
  latestPaths: Record<string, unknown>, latestSchemas: Record<string, unknown>,
  resources: ResourceDefinition[], referencePrefix: string,
): void {
  const keys = new Set(resources.map((resource) => resourceKey(resource.group, resource.version, resource.plural)));
  const pending: string[] = [];
  const references = (value: unknown): void => {
    if (Array.isArray(value)) { for (const entry of value) references(entry); return; }
    if (!isRecord(value)) return;
    if (typeof value.$ref === "string" && value.$ref.startsWith(referencePrefix)) {
      pending.push(value.$ref.slice(referencePrefix.length).replaceAll("~1", "/").replaceAll("~0", "~"));
    }
    for (const entry of Object.values(value)) references(entry);
  };
  for (const [path, value] of Object.entries(latestPaths)) {
    const parsed = parseApiPath(path.replace(/\/watch\//, "/"));
    if (parsed === undefined || !keys.has(resourceKey(parsed.group, parsed.version, parsed.plural))) continue;
    paths[path] = structuredClone(value);
    references(value);
  }
  for (const resource of resources) if (resource.schemaName !== undefined) pending.push(resource.schemaName);
  const copied = new Set<string>();
  while (pending.length) {
    const name = pending.pop()!;
    if (copied.has(name)) continue;
    copied.add(name);
    const schema = schemas[name] ?? latestSchemas[name];
    if (schema === undefined) continue;
    if (schemas[name] === undefined) schemas[name] = structuredClone(schema);
    references(schema);
  }
}

function extractGroupVersionKind(value: unknown): { group: string; version: string; kind: string } | undefined {
  if (!isRecord(value)) return undefined;
  const extension = value["x-kubernetes-group-version-kind"];
  const entries = Array.isArray(extension) ? extension : [extension];
  for (const entry of entries) {
    if (!isRecord(entry)) continue;
    if (typeof entry.version !== "string" || typeof entry.kind !== "string") continue;
    return {
      group: typeof entry.group === "string" ? entry.group : "",
      version: entry.version,
      kind: entry.kind,
    };
  }
  return undefined;
}

function actionVerb(method: string, action: unknown): string[] {
  if (typeof action === "string") {
    switch (action) {
      case "list":
        return ["list", "watch"];
      case "read":
        return ["get"];
      case "create":
      case "update":
      case "patch":
      case "delete":
      case "deletecollection":
        return [action];
      case "proxy":
      case "connect":
        return ["get"];
    }
  }
  switch (method) {
    case "get":
      return ["get"];
    case "post":
      return ["create"];
    case "put":
      return ["update"];
    case "patch":
      return ["patch"];
    case "delete":
      return ["delete"];
    default:
      return [];
  }
}

function inferredKind(plural: string): string {
  const singular = plural.endsWith("ies")
    ? plural.slice(0, -3) + "y"
    : plural.endsWith("s")
      ? plural.slice(0, -1)
      : plural;
  return singular.length === 0
    ? singular
    : singular[0]!.toUpperCase() + singular.slice(1);
}

function singularNameFor(plural: string, kind: string): string {
  if (kind === "Endpoints") return "endpoint";
  if (plural.endsWith("ies")) return plural.slice(0, -3) + "y";
  return plural.endsWith("s") ? plural.slice(0, -1) : plural;
}

function schemaNamesByKind(definitions: Record<string, unknown>): Map<string, string> {
  const result = new Map<string, string>();
  for (const [name, value] of Object.entries(definitions)) {
    const gvk = extractGroupVersionKind(value);
    if (gvk !== undefined) result.set(resourceKey(gvk.group, gvk.version, gvk.kind), name);
  }
  return result;
}

// Used to regenerate the compact catalog from the bundled OpenAPI specification.
export function deriveUpstreamResourceCatalog(): ResourceDefinition[] {
  const specification = loadOpenApiSpecification();
  const paths = specification.paths ?? {};
  const schemaNames = schemaNamesByKind(specification.definitions ?? {});
  const collected = new Map<string, {
    group: string;
    version: string;
    plural: string;
    kind: string;
    namespaced: boolean;
    verbs: Set<string>;
    subresources: Set<string>;
    schemaName?: string;
  }>();
  const methods = new Set(["get", "post", "put", "patch", "delete"]);

  for (const [path, pathItem] of Object.entries(paths)) {
    // Legacy watch and proxy URLs describe operations on resources.
    if (/^\/(?:api\/[^/]+|apis\/[^/]+\/[^/]+)\/(?:watch|proxy)\//.test(path)) continue;
    const parsed = parseApiPath(path);
    if (parsed === undefined) continue;
    const key = resourceKey(parsed.group, parsed.version, parsed.plural);
    const current = collected.get(key) ?? {
      group: parsed.group,
      version: parsed.version,
      plural: parsed.plural,
      kind: inferredKind(parsed.plural),
      namespaced: false,
      verbs: new Set<string>(),
      subresources: new Set<string>(),
    };
    current.namespaced ||= parsed.namespaced;
    if (parsed.subresource !== undefined) current.subresources.add(parsed.subresource);

    for (const method of methods) {
      const operation = pathItem[method];
      if (!isRecord(operation)) continue;
      const gvk = extractGroupVersionKind(operation);
      if (gvk !== undefined && parsed.subresource === undefined) {
        current.kind = gvk.kind;
      }
      if (parsed.subresource === undefined) {
        for (const verb of actionVerb(method, operation["x-kubernetes-action"])) current.verbs.add(verb);
      }
    }
    current.schemaName = schemaNames.get(resourceKey(parsed.group, parsed.version, current.kind));
    collected.set(key, current);
  }

  return [...collected.values()].map((resource) => ({
    apiVersion: apiVersionFor(resource.group, resource.version),
    group: resource.group,
    version: resource.version,
    plural: resource.plural,
    singularName: singularNameFor(resource.plural, resource.kind),
    kind: resource.kind,
    namespaced: resource.namespaced,
    verbs: [...resource.verbs].sort(),
    subresources: [...resource.subresources].sort(),
    validate: upstreamResourceValidator(resource.group, resource.kind),
    generateNameValidation: upstreamGenerateNameValidation(resource.group, resource.kind),
    ...(resource.group === "networking.k8s.io" && resource.kind === "IPAddress"
      ? { generateNameStrategy: "identity" as const }
      : {}),
    implementedSubresources: [
      ...(resource.subresources.has("status") ? ["status"] : []),
      ...(resource.group === "certificates.k8s.io" && resource.kind === "CertificateSigningRequest" &&
        resource.subresources.has("approval") ? ["approval"] : []),
      ...(resource.subresources.has("scale") &&
        ["Deployment", "ReplicaSet", "ReplicationController", "StatefulSet"].includes(resource.kind)
        ? ["scale"]
        : []),
    ],
    schemaName: resource.schemaName,
  }));
}

let resourceCatalogSource: string | undefined;

function loadUpstreamResources(): ResourceDefinition[] {
  resourceCatalogSource ??= readFileSync(new URL("../../upstream/v1.37/resource-catalog.json", import.meta.url), "utf8");
  const catalog = JSON.parse(resourceCatalogSource) as Omit<ResourceDefinition, "validate">[];
  return catalog.map((resource) => ({
    ...builtinDiscoveryNames(resource.group, resource.plural),
    ...resource,
    schemaName: resource.schemaName,
    validate: upstreamResourceValidator(resource.group, resource.kind),
  }));
}

function mergeResource(
  upstream: ResourceDefinition,
  override: ResourceDefinition,
): ResourceDefinition {
  return {
    ...upstream,
    ...override,
    apiVersion: upstream.apiVersion,
    group: upstream.group,
    version: upstream.version,
    namespaced: override.namespaced,
    verbs: [...new Set([...upstream.verbs, ...override.verbs])].sort(),
    shortNames: override.shortNames ?? upstream.shortNames,
    subresources: [...new Set([...(upstream.subresources ?? []), ...(override.subresources ?? [])])].sort(),
    implementedSubresources:
      override.implementedSubresources ?? override.subresources ?? upstream.implementedSubresources,
    schemaName: upstream.schemaName,
  };
}

function fullResourceCatalog(): ResourceDefinition[] {
  const resources = new Map<string, ResourceDefinition>();
  for (const resource of loadUpstreamResources()) {
    resources.set(resourceKey(resource.group, resource.version, resource.plural), resource);
  }
  for (const resource of CORE_V1_RESOURCES) {
    const key = resourceKey(resource.group, resource.version, resource.plural);
    const upstream = resources.get(key);
    resources.set(key, upstream === undefined ? resource : mergeResource(upstream, resource));
  }
  for (const resource of POLICY_V1_RESOURCES) {
    const key = resourceKey(resource.group, resource.version, resource.plural);
    const upstream = resources.get(key);
    resources.set(key, upstream === undefined ? resource : mergeResource(upstream, resource));
  }
  for (const resource of SCHEDULING_V1_RESOURCES) {
    const key = resourceKey(resource.group, resource.version, resource.plural);
    const upstream = resources.get(key);
    resources.set(key, upstream === undefined ? resource : mergeResource(upstream, resource));
  }
  for (const resource of STORAGE_V1_RESOURCES) {
    const key = resourceKey(resource.group, resource.version, resource.plural);
    const upstream = resources.get(key);
    resources.set(key, upstream === undefined ? resource : mergeResource(upstream, resource));
  }
  for (const resource of DRA_RESOURCE_RESOURCES) {
    const key = resourceKey(resource.group, resource.version, resource.plural);
    const upstream = resources.get(key);
    resources.set(key, upstream === undefined ? resource : mergeResource(upstream, resource));
  }
  for (const resource of METRICS_RESOURCES) {
    const key = resourceKey(resource.group, resource.version, resource.plural);
    resources.set(key, resource);
  }
  return [...resources.values()];
}

function versionOrder(left: string, right: string): number {
  const parse = (version: string): { major: number; stage: number; stageVersion: number } => {
    const match = /^v(\d+)(?:(alpha|beta)(\d+))?$/.exec(version);
    if (match === null) return { major: -1, stage: -1, stageVersion: -1 };
    return {
      major: Number(match[1]),
      stage: match[2] === undefined ? 2 : match[2] === "beta" ? 1 : 0,
      stageVersion: Number(match[3] ?? "0"),
    };
  };
  const a = parse(left);
  const b = parse(right);
  return b.major - a.major || b.stage - a.stage || b.stageVersion - a.stageVersion;
}

function validateStructuralSchema(
  schema: Record<string, unknown>,
  field: string,
  causes: StatusCause[],
  depth = 0,
  requireType = true,
): void {
  if (depth > 128) {
    causes.push({ reason: "FieldValueInvalid", message: "exceeds the maximum schema nesting depth", field });
    return;
  }
  if (typeof schema.$ref === "string") {
    causes.push({ reason: "FieldValueInvalid", message: "structural schemas cannot contain $ref", field: field + ".$ref" });
  }
  const type = schema.type;
  const preservesUnknown = schema["x-kubernetes-preserve-unknown-fields"] === true;
  const intOrString = schema["x-kubernetes-int-or-string"] === true;
  if (requireType && typeof type !== "string" && !preservesUnknown && !intOrString) {
    causes.push({ reason: "FieldValueRequired", message: "type is required for a structural schema", field: field + ".type" });
  } else if (typeof type === "string" && !["object", "array", "string", "integer", "number", "boolean"].includes(type)) {
    causes.push({ reason: "FieldValueNotSupported", message: "unsupported structural schema type " + type, field: field + ".type" });
  }
  if (isRecord(schema.properties)) {
    for (const [name, property] of Object.entries(schema.properties)) {
      if (!isRecord(property)) {
        causes.push({ reason: "FieldValueInvalid", message: "must be a schema object", field: field + ".properties." + name });
        continue;
      }
      validateStructuralSchema(property, field + ".properties." + name, causes, depth + 1, requireType);
    }
  }
  if (schema.items !== undefined) {
    if (!isRecord(schema.items)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be a schema object", field: field + ".items" });
    } else {
      validateStructuralSchema(schema.items, field + ".items", causes, depth + 1, requireType);
    }
  }
  if (schema.additionalProperties !== undefined && schema.additionalProperties !== true && schema.additionalProperties !== false) {
    if (!isRecord(schema.additionalProperties)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be a schema object or boolean", field: field + ".additionalProperties" });
    } else {
      validateStructuralSchema(schema.additionalProperties, field + ".additionalProperties", causes, depth + 1, requireType);
    }
  }
  for (const key of ["allOf", "anyOf", "oneOf"]) {
    const alternatives = schema[key];
    if (alternatives === undefined) continue;
    if (!Array.isArray(alternatives)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be an array of schemas", field: field + "." + key });
      continue;
    }
    alternatives.forEach((alternative, index) => {
      if (isRecord(alternative)) validateStructuralSchema(alternative, field + "." + key + "[" + index + "]", causes, depth + 1, false);
      else causes.push({ reason: "FieldValueInvalid", message: "must be a schema object", field: field + "." + key + "[" + index + "]" });
    });
  }
  if (Array.isArray(schema.required) && schema.required.some((entry) => typeof entry !== "string")) {
    causes.push({ reason: "FieldValueInvalid", message: "must contain only strings", field: field + ".required" });
  }
}

function customScalePath(
  value: unknown,
  root: "spec" | "status",
  field: string,
  causes: StatusCause[],
  optional = false,
): string | undefined {
  if (optional && (value === undefined || value === "")) return undefined;
  if (typeof value !== "string" || !value.startsWith("." + root + ".")) {
    causes.push({ reason: "FieldValueInvalid", message: "must be a simple JSON path under ." + root, field });
    return undefined;
  }
  const segments = value.slice(1).split(".");
  if (segments.length < 2 || segments.some((segment) => segment === "") || value.includes("[") || value.includes("]")) {
    causes.push({ reason: "FieldValueInvalid", message: "must use dot notation without array indexes", field });
    return undefined;
  }
  return value;
}

export function validateCustomResourceStoredVersions(value: KubernetesObject, requireStorage = true): void {
  const versions = Array.isArray(value.spec?.versions) ? value.spec.versions.filter(isRecord) : [];
  const storedVersions = value.status?.storedVersions;
  const storageVersion = versions.find((version) => version.storage === true)?.name;
  const versionNames = new Set(versions.map((version) => version.name));
  if (!Array.isArray(storedVersions) || storedVersions.length === 0 ||
    storedVersions.some((version) => typeof version !== "string" || !versionNames.has(version)) ||
    (requireStorage && !storedVersions.includes(storageVersion))) {
    throw invalid("CustomResourceDefinition", value.metadata.name, [{
      reason: "FieldValueInvalid",
      message: "must include the storage version and contain only versions present in spec.versions",
      field: "status.storedVersions",
    }]);
  }
}

function customResourcesForDefinition(value: KubernetesObject): ResourceDefinition[] {
  const definitionName = value.metadata.name;
  const spec = isRecord(value.spec) ? value.spec : undefined;
  if (typeof definitionName !== "string" || spec === undefined) {
    throw invalid("CustomResourceDefinition", typeof definitionName === "string" ? definitionName : undefined, [{
      reason: "FieldValueRequired",
      message: "metadata.name and spec are required",
      field: typeof definitionName === "string" ? "spec" : "metadata.name",
    }]);
  }
  const group = spec.group;
  const names = isRecord(spec.names) ? spec.names : undefined;
  const scope = spec.scope;
  const versions = Array.isArray(spec.versions) ? spec.versions.filter(isRecord) : [];
  const nameCauses: StatusCause[] = [];
  if (typeof group !== "string" || !validateDnsSubdomain(group)) {
    nameCauses.push({ reason: "FieldValueInvalid", message: "must be a valid DNS subdomain", field: "spec.group" });
  }
  const plural = names?.plural;
  const kind = names?.kind;
  const singular = typeof names?.singular === "string" && names.singular !== "" ? names.singular : typeof kind === "string" ? kind.toLowerCase() : undefined;
  if (typeof plural !== "string" || !/^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(plural)) {
    nameCauses.push({ reason: "FieldValueInvalid", message: "must be a valid lowercase DNS subdomain", field: "spec.names.plural" });
  }
  if (typeof singular !== "string" || !/^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(singular)) {
    nameCauses.push({ reason: "FieldValueInvalid", message: "must be a valid lowercase DNS subdomain", field: "spec.names.singular" });
  }
  if (typeof kind !== "string" || kind.length > 63 || !/^[a-z](?:[-a-z0-9]*[a-z0-9])?$/.test(kind.toLowerCase())) {
    nameCauses.push({ reason: "FieldValueInvalid", message: "must be a valid DNS label after conversion to lowercase", field: "spec.names.kind" });
  }
  if (scope !== "Namespaced" && scope !== "Cluster") {
    nameCauses.push({ reason: "FieldValueNotSupported", message: "must be Namespaced or Cluster", field: "spec.scope" });
  }
  if (typeof group === "string" && typeof plural === "string" && definitionName !== plural + "." + group) {
    nameCauses.push({ reason: "FieldValueInvalid", message: "must be <spec.names.plural>.<spec.group>", field: "metadata.name" });
  }
  if (spec.preserveUnknownFields === true) {
    nameCauses.push({ reason: "FieldValueForbidden", message: "must be false for apiextensions.k8s.io/v1", field: "spec.preserveUnknownFields" });
  }
  if (versions.length === 0 || versions.length !== (Array.isArray(spec.versions) ? spec.versions.length : 0)) {
    nameCauses.push({ reason: "FieldValueRequired", message: "must contain at least one valid version", field: "spec.versions" });
  }
  const versionNames = new Set<string>();
  const versionSchemas: Array<{
    version: Record<string, unknown>;
    schema: Record<string, unknown>;
    customScale?: CustomResourceScalePaths;
    selectableFields: string[];
  }> = [];
  let servedCount = 0;
  let storageVersion: string | undefined;
  let storageCount = 0;
  for (const [index, version] of versions.entries()) {
    const versionName = version.name;
    const versionField = "spec.versions[" + index + "]";
    if (Array.isArray(version.additionalPrinterColumns)) {
      for (const [columnIndex, column] of version.additionalPrinterColumns.entries()) {
        const field = versionField + ".additionalPrinterColumns[" + columnIndex + "]";
        if (!isRecord(column)) {
          nameCauses.push({ reason: "FieldValueInvalid", message: "must be a column definition", field });
          continue;
        }
        if (typeof column.name !== "string" || column.name === "") {
          nameCauses.push({ reason: "FieldValueRequired", message: "must specify a column name", field: field + ".name" });
        }
        if (typeof column.type !== "string" || !["integer", "number", "string", "boolean", "date"].includes(column.type)) {
          nameCauses.push({ reason: "FieldValueInvalid", message: "must be a supported column type", field: field + ".type" });
        }
        if (column.format !== undefined && column.format !== "" && (typeof column.format !== "string" ||
            !["int32", "int64", "float", "double", "byte", "date", "date-time", "password"].includes(column.format))) {
          nameCauses.push({ reason: "FieldValueInvalid", message: "must be a supported column format", field: field + ".format" });
        }
        if (typeof column.jsonPath !== "string" || !column.jsonPath.startsWith(".")) {
          nameCauses.push({ reason: "FieldValueInvalid", message: "must be a simple JSON path starting with .", field: field + ".jsonPath" });
        }
      }
    }
    if (typeof versionName !== "string" || !/^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(versionName)) {
      nameCauses.push({ reason: "FieldValueInvalid", message: "must be a valid lowercase API version name", field: versionField + ".name" });
      continue;
    }
    if (versionNames.has(versionName)) {
      nameCauses.push({ reason: "FieldValueDuplicate", message: "must be unique", field: versionField + ".name" });
      continue;
    }
    versionNames.add(versionName);
    if (version.deprecationWarning !== undefined) {
      const warning = version.deprecationWarning;
      if (version.deprecated !== true || typeof warning !== "string" || warning.length === 0 ||
        Buffer.byteLength(warning, "utf8") > 256 || /[\p{Cc}\p{Cf}\p{Cs}\p{Co}\p{Cn}]/u.test(warning)) {
        nameCauses.push({
          reason: "FieldValueInvalid",
          message: "must be a nonempty printable string of at most 256 bytes on a deprecated version",
          field: versionField + ".deprecationWarning",
        });
      }
    }
    if (version.storage === true) {
      storageVersion = versionName;
      storageCount += 1;
    }
    const schema = isRecord(version.schema) && isRecord(version.schema.openAPIV3Schema)
      ? version.schema.openAPIV3Schema
      : undefined;
    if (schema === undefined) {
      nameCauses.push({ reason: "FieldValueRequired", message: "openAPIV3Schema is required", field: versionField + ".schema.openAPIV3Schema" });
    } else {
      if (schema.type !== "object") {
        nameCauses.push({ reason: "FieldValueInvalid", message: "the root schema type must be object", field: versionField + ".schema.openAPIV3Schema.type" });
      }
      validateStructuralSchema(schema, versionField + ".schema.openAPIV3Schema", nameCauses);
    }
    const selectableFields = customResourceSelectableFields(
      version.selectableFields, schema, versionField + ".selectableFields", nameCauses,
    );
    let scaleConfiguration: CustomResourceScalePaths | undefined;
    const versionSubresources = isRecord(version.subresources) ? version.subresources : undefined;
    if (version.subresources !== undefined && versionSubresources === undefined) {
      nameCauses.push({ reason: "FieldValueInvalid", message: "must be an object", field: versionField + ".subresources" });
    }
    if (versionSubresources?.scale !== undefined) {
      const scale = isRecord(versionSubresources.scale) ? versionSubresources.scale : undefined;
      const field = versionField + ".subresources.scale";
      if (scale === undefined) {
        nameCauses.push({ reason: "FieldValueInvalid", message: "must be an object", field });
      } else {
        const specReplicasPath = customScalePath(scale.specReplicasPath, "spec", field + ".specReplicasPath", nameCauses);
        const statusReplicasPath = customScalePath(scale.statusReplicasPath, "status", field + ".statusReplicasPath", nameCauses);
        const labelSelectorRoot = typeof scale.labelSelectorPath === "string" && scale.labelSelectorPath.startsWith(".status.")
          ? "status"
          : "spec";
        const labelSelectorPath = customScalePath(scale.labelSelectorPath, labelSelectorRoot, field + ".labelSelectorPath", nameCauses, true);
        if (specReplicasPath !== undefined && statusReplicasPath !== undefined) {
          scaleConfiguration = {
            specReplicasPath,
            statusReplicasPath,
            ...(labelSelectorPath === undefined ? {} : { labelSelectorPath }),
          };
        }
      }
    }
    if (version.served === true) servedCount += 1;
    if (schema !== undefined) {
      versionSchemas.push({ version, schema, selectableFields, ...(scaleConfiguration === undefined ? {} : { customScale: scaleConfiguration }) });
    }
  }
  if (storageCount !== 1) {
    nameCauses.push({ reason: "FieldValueInvalid", message: "exactly one version must set storage to true", field: "spec.versions" });
  }
  if (servedCount === 0) {
    nameCauses.push({ reason: "FieldValueInvalid", message: "at least one version must be served", field: "spec.versions" });
  }
  const conversion = isRecord(spec.conversion) ? spec.conversion : undefined;
  const strategy = conversion?.strategy ?? "None";
  let conversionConfiguration: CustomResourceConversionConfiguration | undefined;
  if (strategy !== "None" && strategy !== "Webhook") {
    nameCauses.push({ reason: "FieldValueNotSupported", message: "must be None or Webhook", field: "spec.conversion.strategy" });
  } else if (strategy === "Webhook") {
    const webhook = isRecord(conversion?.webhook) ? conversion.webhook : undefined;
    const clientConfig = isRecord(webhook?.clientConfig) ? webhook.clientConfig : undefined;
    const service = isRecord(clientConfig?.service) ? clientConfig.service : undefined;
    const url = clientConfig?.url;
    const hasService = service !== undefined;
    const hasUrl = typeof url === "string" && url !== "";
    if (clientConfig === undefined || hasService === hasUrl) {
      nameCauses.push({ reason: "FieldValueRequired", message: "provide exactly one webhook client URL or Service reference", field: "spec.conversion.webhook.clientConfig" });
    }
    let parsedUrl: URL | undefined;
    if (hasUrl) {
      try {
        parsedUrl = new URL(url as string);
      } catch {
        nameCauses.push({ reason: "FieldValueInvalid", message: "must be an absolute HTTPS URL", field: "spec.conversion.webhook.clientConfig.url" });
      }
      if (
        parsedUrl !== undefined &&
        (parsedUrl.protocol !== "https:" || parsedUrl.username !== "" || parsedUrl.password !== "" || parsedUrl.search !== "" || parsedUrl.hash !== "")
      ) {
        nameCauses.push({ reason: "FieldValueInvalid", message: "must use HTTPS without credentials, query, or fragment", field: "spec.conversion.webhook.clientConfig.url" });
      }
    }
    let serviceConfiguration: { namespace: string; name: string; path?: string; port?: number } | undefined;
    if (hasService) {
      const serviceNamespace = service?.namespace;
      const serviceName = service?.name;
      const servicePath = service?.path;
      const servicePort = service?.port;
      if (typeof serviceNamespace !== "string" || !validateDnsSubdomain(serviceNamespace)) {
        nameCauses.push({ reason: "FieldValueInvalid", message: "must be a valid DNS subdomain", field: "spec.conversion.webhook.clientConfig.service.namespace" });
      }
      if (typeof serviceName !== "string" || !validateDnsSubdomain(serviceName)) {
        nameCauses.push({ reason: "FieldValueInvalid", message: "must be a valid DNS subdomain", field: "spec.conversion.webhook.clientConfig.service.name" });
      }
      if (servicePort !== undefined && (typeof servicePort !== "number" || !Number.isInteger(servicePort) || servicePort < 1 || servicePort > 65535)) {
        nameCauses.push({ reason: "FieldValueInvalid", message: "must be a valid TCP port", field: "spec.conversion.webhook.clientConfig.service.port" });
      }
      if (servicePath !== undefined && (typeof servicePath !== "string" || !servicePath.startsWith("/") || servicePath.includes("?") || servicePath.includes("#"))) {
        nameCauses.push({ reason: "FieldValueInvalid", message: "must be an absolute URL path without query or fragment", field: "spec.conversion.webhook.clientConfig.service.path" });
      }
      if (typeof serviceNamespace === "string" && typeof serviceName === "string") {
        serviceConfiguration = {
          namespace: serviceNamespace,
          name: serviceName,
          ...(typeof servicePath === "string" ? { path: servicePath } : {}),
          ...(typeof servicePort === "number" ? { port: servicePort } : {}),
        };
      }
    }
    const conversionReviewVersions = Array.isArray(webhook?.conversionReviewVersions)
      ? webhook.conversionReviewVersions.filter((entry): entry is string => typeof entry === "string")
      : [];
    if (!conversionReviewVersions.some((version) => version === "v1" || version === "v1beta1")) {
      nameCauses.push({ reason: "FieldValueNotSupported", message: "conversionReviewVersions must include apiextensions.k8s.io/v1 or v1beta1", field: "spec.conversion.webhook.conversionReviewVersions" });
    }
    if (
      clientConfig !== undefined &&
      ((hasUrl && parsedUrl !== undefined) || (hasService && serviceConfiguration !== undefined)) &&
      conversionReviewVersions.some((version) => version === "v1" || version === "v1beta1")
    ) {
      conversionConfiguration = {
        strategy: "Webhook",
        webhook: {
          conversionReviewVersions,
          clientConfig: {
            ...(hasUrl && typeof url === "string" ? { url } : {}),
            ...(typeof clientConfig.caBundle === "string" ? { caBundle: clientConfig.caBundle } : {}),
            ...(serviceConfiguration === undefined ? {} : { service: serviceConfiguration }),
          },
        },
      };
    }
  } else {
    if (isRecord(conversion?.webhook)) {
      nameCauses.push({ reason: "FieldValueForbidden", message: "webhook configuration requires strategy Webhook", field: "spec.conversion.webhook" });
    }
    conversionConfiguration = { strategy: "None" };
  }
  const shortNames = Array.isArray(names?.shortNames) && names.shortNames.every((entry) => typeof entry === "string")
    ? names.shortNames as string[]
    : [];
  if (Array.isArray(names?.shortNames) && shortNames.length !== names.shortNames.length) {
    nameCauses.push({ reason: "FieldValueInvalid", message: "must contain only strings", field: "spec.names.shortNames" });
  }
  if (shortNames.some((entry) => !/^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(entry))) {
    nameCauses.push({ reason: "FieldValueInvalid", message: "must contain lowercase resource aliases", field: "spec.names.shortNames" });
  }
  const categories = Array.isArray(names?.categories) && names.categories.every((entry) => typeof entry === "string")
    ? names.categories as string[]
    : [];
  if (Array.isArray(names?.categories) && categories.length !== names.categories.length) {
    nameCauses.push({ reason: "FieldValueInvalid", message: "must contain only strings", field: "spec.names.categories" });
  }
  if (nameCauses.length > 0) throw invalid("CustomResourceDefinition", definitionName, nameCauses);

  const namespaceScoped = scope === "Namespaced";
  const listKind = typeof names?.listKind === "string" && names.listKind !== "" ? names.listKind : kind + "List";
  const podSchema = openApiDefinitions()["io.k8s.api.core.v1.Pod"];
  const standardProperties = isRecord(podSchema) && isRecord(podSchema.properties) ? podSchema.properties : {};
  return versionSchemas.map(({ version, schema, customScale, selectableFields }) => {
    const schemaProperties = isRecord(schema.properties) ? schema.properties : {};
    const openApiSchema = {
      ...structuredClone(schema),
      ...(selectableFields.length === 0 ? {} : {
        "x-kubernetes-selectable-fields": selectableFields.map((fieldPath) => ({ fieldPath })),
      }),
      properties: {
        ...structuredClone(schemaProperties),
        apiVersion: structuredClone(standardProperties.apiVersion ?? { type: "string" }),
        kind: structuredClone(standardProperties.kind ?? { type: "string" }),
        metadata: structuredClone(standardProperties.metadata ?? { $ref: "#/definitions/io.k8s.apimachinery.pkg.apis.meta.v1.ObjectMeta" }),
      },
    };
    const versionName = version.name as string;
    const versionSubresources = isRecord(version.subresources) ? version.subresources : {};
    const subresources = [
      ...(versionSubresources.status !== undefined ? ["status"] : []),
      ...(customScale === undefined ? [] : ["scale"]),
    ];
    return {
      apiVersion: group + "/" + versionName,
      group: group as string,
      version: versionName,
      storageVersion,
      ...(version.served === true ? {} : { served: false }),
      ...(version.deprecated === true ? {
        deprecationWarning: typeof version.deprecationWarning === "string" && version.deprecationWarning !== ""
          ? version.deprecationWarning
          : group + "/" + versionName + " " + kind + " is deprecated",
      } : {}),
      plural: plural as string,
      singularName: singular as string,
      kind: kind as string,
      namespaced: namespaceScoped,
      verbs: ["create", "delete", "deletecollection", "get", "list", "patch", "update", "watch"],
      shortNames,
      categories,
      subresources,
      implementedSubresources: subresources,
      schemaName: (group as string).split(".").reverse().join(".") + "." + versionName + "." + kind,
      openApiSchema,
      generateNameValidation: "dns-subdomain",
      validate: validateGeneric,
      customResourceDefinition: definitionName,
      ...(selectableFields.length === 0 ? {} : { customSelectableFields: selectableFields }),
      ...(Array.isArray(version.additionalPrinterColumns) ? {
        additionalPrinterColumns: version.additionalPrinterColumns.filter(isRecord).map((column) => structuredClone(column)),
      } : {}),
      listKind,
      ...(customScale === undefined ? {} : { customScale }),
      ...(conversionConfiguration === undefined ? {} : { conversion: structuredClone(conversionConfiguration) }),
    };
  });
}

function customResourceOpenApiV2Schema(schema: Record<string, unknown>, root = true): Record<string, unknown> {
  if (root && schema["x-kubernetes-preserve-unknown-fields"] === true) return { type: "object" };
  const result = structuredClone(schema);
  for (const key of ["allOf", "oneOf", "anyOf", "not"]) delete result[key];
  if (result.nullable === true) {
    delete result.nullable;
    delete result.type;
    delete result.items;
    delete result.properties;
  } else if (result["x-kubernetes-preserve-unknown-fields"] === true) {
    delete result.items;
    delete result.properties;
    if (result.type === "object" || result.type === "array") delete result.type;
  }
  if (isRecord(result.properties)) {
    result.properties = Object.fromEntries(Object.entries(result.properties).map(([key, value]) =>
      [key, isRecord(value) ? customResourceOpenApiV2Schema(value, false) : value]));
  }
  for (const key of ["items", "additionalProperties"]) {
    if (isRecord(result[key])) result[key] = customResourceOpenApiV2Schema(result[key], false);
  }
  return result;
}

export class ResourceRegistry {
  private readonly byKey = new Map<string, ResourceDefinition>();
  private readonly byKind = new Map<string, ResourceDefinition[]>();
  private readonly aliases = new Map<string, ResourceDefinition>();
  private readonly customResources = new Map<string, ResourceDefinition[]>();
  private schemaRevision = 0;
  readonly taintTolerationComparisonOperators: boolean;
  readonly statefulSetRecreateStrategy: boolean;
  readonly maxUnavailableStatefulSet: boolean;

  constructor(resources: ResourceDefinition[] = fullResourceCatalog(), options: {
    genericWorkload?: boolean; compositePodGroup?: boolean; taintTolerationComparisonOperators?: boolean; h2cContainerProbe?: boolean; imageVolume?: boolean; hostnameOverride?: boolean;
    containerStopSignals?: boolean; grpcContainerProbeTLS?: boolean;
    podLevelResources?: boolean; podLevelResourcesFixDefaulting?: boolean; podDeletionCost?: boolean; atomicWriteVolumeUserFields?: boolean;
    volumeBindMountOptions?: boolean; emptyDirVolumeMode?: boolean; envFiles?: boolean;
    userNamespacesSupport?: boolean; userNamespacesHostNetworkSupport?: boolean; procMountType?: boolean;
    statefulSetRecreateStrategy?: boolean; maxUnavailableStatefulSet?: boolean; hpaGeneration?: boolean;
    coordinatedLeaderElection?: boolean; strictIPCIDRValidation?: boolean;
    clusterTrustBundle?: boolean; clusterTrustBundleProjection?: boolean; podCertificateRequest?: boolean;
  } = {}) {
    this.taintTolerationComparisonOperators = options.taintTolerationComparisonOperators ?? false;
    this.statefulSetRecreateStrategy = options.statefulSetRecreateStrategy ?? false;
    this.maxUnavailableStatefulSet = options.maxUnavailableStatefulSet ?? true;
    for (const original of resources) {
      const resource = { ...original, ...(this.taintTolerationComparisonOperators ? { taintTolerationComparisonOperators: true } : {}),
        clusterTrustBundleProjection: options.clusterTrustBundleProjection ?? options.clusterTrustBundle ?? true,
        podCertificateRequest: options.podCertificateRequest ?? true,
        ...((original.group === "networking.k8s.io" && original.kind === "NetworkPolicy" ||
          original.group === "" && original.kind === "Service")
          ? { strictIPCIDRValidation: options.strictIPCIDRValidation ?? true } : {}),
        ...(original.group === "coordination.k8s.io" && original.kind === "Lease"
          ? { coordinatedLeaderElection: options.coordinatedLeaderElection ?? false } : {}),
        ...(original.group === "autoscaling" && original.kind === "HorizontalPodAutoscaler"
          ? { hpaGeneration: options.hpaGeneration ?? true } : {}),
        volumeBindMountOptions: options.volumeBindMountOptions ?? false,
        emptyDirVolumeMode: options.emptyDirVolumeMode ?? false,
        envFiles: options.envFiles ?? true,
        userNamespacesSupport: options.userNamespacesSupport ?? true,
        userNamespacesHostNetworkSupport: options.userNamespacesHostNetworkSupport ?? false,
        procMountType: options.procMountType ?? true,
        statefulSetRecreateStrategy: this.statefulSetRecreateStrategy,
        maxUnavailableStatefulSet: this.maxUnavailableStatefulSet,
        ...(options.atomicWriteVolumeUserFields ? { atomicWriteVolumeUserFields: true } : {}),
        ...(options.h2cContainerProbe ? { h2cContainerProbe: true } : {}),
        containerStopSignals: options.containerStopSignals ?? false,
        grpcContainerProbeTLS: options.grpcContainerProbeTLS ?? false,
        ...(options.imageVolume === undefined ? {} : { imageVolume: options.imageVolume }),
        ...(options.hostnameOverride === undefined ? {} : { hostnameOverride: options.hostnameOverride }),
        ...(options.podLevelResources === undefined ? {} : { podLevelResources: options.podLevelResources }),
        ...(options.podDeletionCost === undefined ? {} : { podDeletionCost: options.podDeletionCost }),
        ...(options.podLevelResourcesFixDefaulting === undefined ? {} : { podLevelResourcesFixDefaulting: options.podLevelResourcesFixDefaulting }) };
      if (options.genericWorkload === false && resource.group === "scheduling.k8s.io" &&
        ["podgroups", "workloads", "compositepodgroups"].includes(resource.plural) &&
        resource.customResourceDefinition === undefined) continue;
      if (options.compositePodGroup === false && resource.group === "scheduling.k8s.io" &&
        resource.plural === "compositepodgroups" && resource.customResourceDefinition === undefined) continue;
      if (resource.group === "certificates.k8s.io" && resource.customResourceDefinition === undefined &&
        ((resource.kind === "ClusterTrustBundle" && options.clusterTrustBundle === false) ||
         (resource.kind === "PodCertificateRequest" && options.podCertificateRequest === false))) continue;
      this.setResource(resource);
      if (resource.group === "" && resource.version === "v1") {
        for (const shortName of resource.shortNames ?? []) this.aliases.set(shortName, resource);
      }
    }
  }

  getByPlural(plural: string, group = "", version = "v1"): ResourceDefinition | undefined {
    return this.byKey.get(resourceKey(group, version, plural)) ??
      (group === "" && version === "v1" ? this.aliases.get(plural) : undefined);
  }

  getByKind(kind: string, group = "", version = "v1"): ResourceDefinition | undefined {
    return this.byKind.get(resourceKey(group, version, kind.toLowerCase()))?.[0];
  }

  private setResource(resource: ResourceDefinition): void {
    const key = resourceKey(resource.group, resource.version, resource.plural);
    const previous = this.byKey.get(key);
    if (previous !== undefined) this.removeKind(previous);
    this.byKey.set(key, resource);
    const kind = resourceKey(resource.group, resource.version, resource.kind.toLowerCase());
    const resources = this.byKind.get(kind) ?? [];
    resources.push(resource);
    resources.sort((left, right) => left.plural.localeCompare(right.plural));
    this.byKind.set(kind, resources);
  }

  private removeKind(resource: ResourceDefinition): void {
    const kind = resourceKey(resource.group, resource.version, resource.kind.toLowerCase());
    const resources = this.byKind.get(kind);
    if (resources === undefined) return;
    const index = resources.findIndex((entry) => entry.plural === resource.plural);
    if (index >= 0) resources.splice(index, 1);
    if (resources.length === 0) this.byKind.delete(kind);
  }

  list(group?: string, version?: string): ResourceDefinition[] {
    return [...this.byKey.values()]
      .filter((resource) =>
        (group === undefined || resource.group === group) &&
        (version === undefined || resource.version === version),
      )
      .sort((a, b) =>
        a.group.localeCompare(b.group) ||
        versionOrder(a.version, b.version) ||
        a.plural.localeCompare(b.plural),
      );
  }

  groupNames(): string[] {
    return [...new Set(this.list().map((resource) => resource.group).filter((group) => group !== ""))].sort();
  }

  get openApiV3Revision(): number {
    return this.schemaRevision;
  }

  openApiV3GroupVersions(): string[] {
    return [...new Set(this.list().map((resource) =>
      resource.group === "" ? "api/" + resource.version : "apis/" + resource.group + "/" + resource.version,
    ))].sort();
  }

  openApiV3BasePaths(): string[] {
    return [...new Set([
      "api",
      "apis",
      "version",
      ...this.groupNames().map((group) => "apis/" + group),
    ])].sort();
  }

  openApiV3(group: string, version: string, schemaVersion: EmulationVersion = "1.37", forward: ResourceDefinition[] = []): Record<string, unknown> | undefined {
    const resources = this.list(group, version).filter((resource) => resource.openApiSchema !== undefined);
    const document = buildOpenApiV3Document(group, version, resources, schemaVersion);
    if (!forward.length || schemaVersion === "1.37") return document;
    const latest = buildOpenApiV3Document(group, version, [], "1.37");
    if (!latest || !isRecord(latest.paths) || !isRecord(latest.components) || !isRecord(latest.components.schemas)) return document;
    const result = document ?? { ...structuredClone(latest), paths: {}, components: { ...structuredClone(latest.components), schemas: {} } };
    const components = isRecord(result.components) ? result.components : (result.components = {}) as Record<string, unknown>;
    const schemas = isRecord(components.schemas) ? components.schemas : (components.schemas = {}) as Record<string, unknown>;
    const paths = isRecord(result.paths) ? result.paths : (result.paths = {}) as Record<string, unknown>;
    mergeForwardOpenApi(paths, schemas, latest.paths, latest.components.schemas, forward, "#/components/schemas/");
    return result;
  }

  versionsForGroup(group: string): string[] {
    return [...new Set(this.list(group).map((resource) => resource.version))].sort(versionOrder);
  }

  validateCustomResourceDefinition(value: KubernetesObject): ResourceDefinition[] {
    const resources = customResourcesForDefinition(value);
    const definitionName = value.metadata.name as string;
    const storedVersions = value.status?.storedVersions;
    if (storedVersions !== undefined) validateCustomResourceStoredVersions(value, false);
    const existing = this.customResources.get(definitionName) ?? [];
    for (const resource of resources) {
      const key = resourceKey(resource.group, resource.version, resource.plural);
      const conflict = resource.served === false ? undefined : this.byKey.get(key);
      if (conflict !== undefined && conflict.customResourceDefinition !== definitionName) {
        throw new ApiError("Conflict", "the custom resource conflicts with an existing API resource", {
          name: resource.plural,
          group: resource.group,
          kind: resource.kind,
        });
      }
    }
    if (existing.length > 0) {
      const previous = existing[0];
      const next = resources[0];
      if (
        previous !== undefined && next !== undefined &&
        (previous.group !== next.group || previous.kind !== next.kind || previous.namespaced !== next.namespaced || previous.plural !== next.plural)
      ) {
        throw invalid("CustomResourceDefinition", definitionName, [{
          reason: "FieldValueForbidden",
          message: "spec.names.kind, spec.names.plural, spec.group, and spec.scope are immutable",
          field: "spec",
        }]);
      }
    }
    return resources;
  }

  registerCustomResourceDefinition(value: KubernetesObject): ResourceDefinition[] {
    const definitionName = value.metadata.name as string;
    const resources = this.validateCustomResourceDefinition(value);
    this.removeCustomResourceDefinition(definitionName);
    this.customResources.set(definitionName, resources);
    for (const resource of resources) {
      if (resource.served !== false) this.setResource(resource);
    }
    this.schemaRevision += 1;
    return resources;
  }

  removeCustomResourceDefinition(name: string): ResourceDefinition[] {
    const resources = this.customResources.get(name) ?? [];
    for (const resource of resources) {
      if (resource.served !== false) {
        this.removeKind(resource);
        this.byKey.delete(resourceKey(resource.group, resource.version, resource.plural));
      }
    }
    this.customResources.delete(name);
    if (resources.length > 0) this.schemaRevision += 1;
    return resources;
  }

  customResourceDefinitionResources(name: string): ResourceDefinition[] {
    return [...(this.customResources.get(name) ?? [])];
  }

  customStorageResource(resource: ResourceDefinition): ResourceDefinition | undefined {
    if (resource.customResourceDefinition === undefined) return undefined;
    return this.customResources.get(resource.customResourceDefinition)?.find((entry) => entry.version === resource.storageVersion);
  }

  openApiV2(schemaVersion: EmulationVersion = "1.37", forward: ResourceDefinition[] = []): unknown {
    const specification = structuredClone(loadOpenApiSpecification(schemaVersion));
    const definitions = specification.definitions ?? (specification.definitions = {});
    const paths = specification.paths ?? (specification.paths = {});
    if (schemaVersion !== "1.37" && forward.length) {
      const latest = loadOpenApiSpecification();
      mergeForwardOpenApi(paths, definitions, latest.paths ?? {}, latest.definitions ?? {}, forward, "#/definitions/");
    }
    for (const resource of this.customResources.values()) {
      for (const entry of resource) {
        if (entry.served === false) continue;
        const schemaName = entry.schemaName;
        if (schemaName === undefined || entry.openApiSchema === undefined) continue;
        definitions[schemaName] = {
          ...customResourceOpenApiV2Schema(entry.openApiSchema),
          "x-kubernetes-group-version-kind": [{ group: entry.group, version: entry.version, kind: entry.kind }],
        };
        const listSchemaName = schemaName + "List";
        definitions[listSchemaName] = {
          type: "object",
          properties: {
            apiVersion: { type: "string" },
            kind: { type: "string" },
            metadata: { $ref: "#/definitions/io.k8s.apimachinery.pkg.apis.meta.v1.ListMeta" },
            items: { type: "array", items: { $ref: "#/definitions/" + schemaName } },
          },
          required: ["items"],
          "x-kubernetes-group-version-kind": [{ group: entry.group, version: entry.version, kind: entry.listKind ?? entry.kind + "List" }],
        };

        const prefix = "/apis/" + entry.group + "/" + entry.version + "/";
        const collectionPath = prefix + (entry.namespaced ? "namespaces/{namespace}/" : "") + entry.plural;
        const itemPath = collectionPath + "/{name}";
        const namespaceParameter = entry.namespaced
          ? [{ name: "namespace", in: "path", required: true, type: "string" }]
          : [];
        const nameParameter = { name: "name", in: "path", required: true, type: "string" };
        const addOperation = (path: string, method: string, operation: Record<string, unknown>): void => {
          const existing = paths[path] ?? {};
          paths[path] = { ...existing, [method]: operation };
        };
        const response = (kind: "object" | "list", code: number): Record<string, unknown> => ({
          [String(code)]: {
            description: code === 201 ? "Created" : "OK",
            schema: { $ref: "#/definitions/" + (kind === "object" ? schemaName : listSchemaName) },
          },
        });
        const operation = (
          verb: string,
          kind: "object" | "list",
          code: number,
          parameters: unknown[],
        ): Record<string, unknown> => ({
          tags: [entry.plural],
          operationId: entry.plural + "_" + verb + "_" + entry.version,
          "x-kubernetes-group-version-kind": { group: entry.group, version: entry.version, kind: entry.kind },
          produces: ["application/json"],
          consumes: ["application/json"],
          parameters,
          responses: response(kind, code),
        });
        if (entry.verbs.includes("list")) {
          addOperation(collectionPath, "get", operation("list", "list", 200, namespaceParameter));
        }
        if (entry.verbs.includes("create")) {
          addOperation(collectionPath, "post", operation("create", "object", 201, [
            ...namespaceParameter,
            { name: "body", in: "body", required: true, schema: { $ref: "#/definitions/" + schemaName } },
          ]));
        }
        if (entry.verbs.includes("get")) {
          addOperation(itemPath, "get", operation("read", "object", 200, [...namespaceParameter, nameParameter]));
        }
        if (entry.verbs.includes("update")) {
          addOperation(itemPath, "put", operation("replace", "object", 200, [
            ...namespaceParameter,
            nameParameter,
            { name: "body", in: "body", required: true, schema: { $ref: "#/definitions/" + schemaName } },
          ]));
        }
        if (entry.verbs.includes("patch")) {
          addOperation(itemPath, "patch", operation("patch", "object", 200, [
            ...namespaceParameter,
            nameParameter,
            { name: "body", in: "body", required: true, schema: { type: "object" } },
          ]));
        }
        if (entry.verbs.includes("delete")) {
          addOperation(itemPath, "delete", operation("delete", "object", 200, [...namespaceParameter, nameParameter]));
        }
        if (entry.subresources?.includes("status")) {
          const statusPath = itemPath + "/status";
          addOperation(statusPath, "get", operation("readStatus", "object", 200, [...namespaceParameter, nameParameter]));
          addOperation(statusPath, "put", operation("replaceStatus", "object", 200, [
            ...namespaceParameter,
            nameParameter,
            { name: "body", in: "body", required: true, schema: { $ref: "#/definitions/" + schemaName } },
          ]));
          addOperation(statusPath, "patch", operation("patchStatus", "object", 200, [
            ...namespaceParameter,
            nameParameter,
            { name: "body", in: "body", required: true, schema: { type: "object" } },
          ]));
        }
        if (entry.subresources?.includes("scale")) {
          const scalePath = itemPath + "/scale";
          const scaleSchemaRef = { $ref: "#/definitions/io.k8s.api.autoscaling.v1.Scale" };
          const scaleResponse = { "200": { description: "OK", schema: scaleSchemaRef } };
          const scaleOperation = (verb: string, parameters: unknown[]): Record<string, unknown> => ({
            ...operation(verb, "object", 200, parameters),
            operationId: entry.plural + "_" + verb + "Scale_" + entry.version,
            responses: scaleResponse,
          });
          addOperation(scalePath, "get", scaleOperation("read", [...namespaceParameter, nameParameter]));
          addOperation(scalePath, "put", scaleOperation("replace", [
            ...namespaceParameter,
            nameParameter,
            { name: "body", in: "body", required: true, schema: scaleSchemaRef },
          ]));
          addOperation(scalePath, "patch", scaleOperation("patch", [
            ...namespaceParameter,
            nameParameter,
            { name: "body", in: "body", required: true, schema: { type: "object" } },
          ]));
        }
      }
    }
    for (const entry of this.list("metrics.k8s.io")) {
      const schemaName = entry.schemaName;
      if (schemaName === undefined || entry.openApiSchema === undefined) continue;
      definitions[schemaName] = {
        ...structuredClone(entry.openApiSchema),
        "x-kubernetes-group-version-kind": [{ group: entry.group, version: entry.version, kind: entry.kind }],
      };
      const listSchemaName = schemaName + "List";
      definitions[listSchemaName] = {
        type: "object",
        properties: {
          apiVersion: { type: "string" },
          kind: { type: "string" },
          metadata: { $ref: "#/definitions/io.k8s.apimachinery.pkg.apis.meta.v1.ListMeta" },
          items: { type: "array", items: { $ref: "#/definitions/" + schemaName } },
        },
        required: ["items"],
        "x-kubernetes-group-version-kind": [{ group: entry.group, version: entry.version, kind: entry.listKind ?? entry.kind + "List" }],
      };
      const collection = "/apis/" + entry.group + "/" + entry.version + "/" +
        (entry.namespaced ? "namespaces/{namespace}/" : "") + entry.plural;
      const item = collection + "/{name}";
      const listParameters = entry.namespaced
        ? [{ name: "namespace", in: "path", required: true, type: "string" }]
        : [];
      const nameParameter = { name: "name", in: "path", required: true, type: "string" };
      paths[collection] = {
        ...(paths[collection] ?? {}),
        get: {
          tags: [entry.plural],
          operationId: entry.plural + "_list_" + entry.version,
          produces: ["application/json"],
          parameters: listParameters,
          responses: { "200": { description: "OK", schema: { $ref: "#/definitions/" + listSchemaName } } },
        },
      };
      if (entry.namespaced) {
        const allNamespacesCollection = "/apis/" + entry.group + "/" + entry.version + "/" + entry.plural;
        paths[allNamespacesCollection] = {
          ...(paths[allNamespacesCollection] ?? {}),
          get: {
            tags: [entry.plural],
            operationId: entry.plural + "_listAllNamespaces_" + entry.version,
            produces: ["application/json"],
            parameters: [
              { name: "labelSelector", in: "query", type: "string" },
              { name: "fieldSelector", in: "query", type: "string" },
              { name: "limit", in: "query", type: "integer", format: "int64" },
              { name: "continue", in: "query", type: "string" },
            ],
            responses: { "200": { description: "OK", schema: { $ref: "#/definitions/" + listSchemaName } } },
          },
        };
      }
      paths[item] = {
        ...(paths[item] ?? {}),
        get: {
          tags: [entry.plural],
          operationId: entry.plural + "_read_" + entry.version,
          produces: ["application/json"],
          parameters: [...listParameters, nameParameter],
          responses: { "200": { description: "OK", schema: { $ref: "#/definitions/" + schemaName } } },
        },
      };
    }
    return specification;
  }
}

export function normalizeObject(
  value: unknown,
  resource: ResourceDefinition,
  namespace: string | undefined,
  options: NormalizeObjectOptions = {},
): KubernetesObject {
  if (!isRecord(value)) {
    throw new ApiError("BadRequest", "request body must be a JSON object");
  }
  const input = resource.customResourceDefinition !== undefined && resource.openApiSchema !== undefined && options.validateSchema !== false
    ? defaultCustomResource(value, resource.openApiSchema) as Record<string, unknown> : value;
  const rawMetadata = input.metadata;
  if (rawMetadata !== undefined && !isRecord(rawMetadata)) {
    throw new ApiError("BadRequest", "metadata must be an object");
  }
  const metadata: ObjectMeta = isRecord(rawMetadata) ? clonePlainObject(rawMetadata) : {};
  // Metadata is cloned separately so it remains independent of the other fields.
  const cloneInput = isRecord(rawMetadata) && Object.prototype.propertyIsEnumerable.call(input, "metadata")
    ? { ...input, metadata: undefined }
    : input;
  let object = clonePlainObject(cloneInput) as unknown as KubernetesObject;
  object.apiVersion = typeof input.apiVersion === "string" ? input.apiVersion : resource.apiVersion;
  object.kind = typeof input.kind === "string" ? input.kind : resource.kind;
  object.metadata = metadata;
  if (resource.group === "" && resource.version === "v1" && resource.kind === "Node" && object.spec === null) object.spec = {};
  if (resource.group === "" && resource.version === "v1" && resource.kind === "ReplicationController" && isRecord(object.spec) &&
      isRecord(object.spec.template) && isRecord(object.spec.template.metadata) && isRecord(object.spec.template.metadata.labels)) {
    const labels = object.spec.template.metadata.labels;
    if (!isRecord(object.spec.selector) || Object.keys(object.spec.selector).length === 0) object.spec.selector = structuredClone(labels);
    if (metadata.labels === undefined || Object.keys(metadata.labels).length === 0) metadata.labels = structuredClone(labels) as Record<string, string>;
  }
  if (resource.customResourceDefinition === undefined) {
    if (resource.h2cContainerProbe !== true) dropDisabledPodProbeProtocols(object, options.previous);
    dropDisabledContainerHandlerFields(object, options.previous, {
      stopSignals: resource.containerStopSignals === true, grpcTLS: resource.grpcContainerProbeTLS === true,
    });
  }
  if (resource.customResourceDefinition === undefined &&
      (resource.clusterTrustBundleProjection === false || resource.podCertificateRequest === false)) {
    dropDisabledCertificateProjections(object, options.previous, {
      clusterTrustBundle: resource.clusterTrustBundleProjection !== false,
      podCertificate: resource.podCertificateRequest !== false,
    });
  }
  if (resource.customResourceDefinition === undefined && resource.group === "coordination.k8s.io" &&
    resource.kind === "Lease" && resource.coordinatedLeaderElection !== true && isRecord(object.spec)) {
    if (options.previous?.spec?.strategy == null) delete object.spec.strategy;
    if (options.previous?.spec?.preferredHolder == null) delete object.spec.preferredHolder;
  }
  if (resource.customResourceDefinition === undefined && resource.volumeBindMountOptions !== true) {
    dropDisabledVolumeBindMountOptions(object, options.previous);
  }
  if (resource.customResourceDefinition === undefined && resource.emptyDirVolumeMode !== true) {
    dropDisabledEmptyDirModes(object, options.previous);
  }
  if (resource.customResourceDefinition === undefined && resource.envFiles === false) {
    dropDisabledEnvFiles(object, options.previous);
  }
  if (resource.customResourceDefinition === undefined && resource.userNamespacesSupport === false) {
    dropDisabledUserNamespaces(object, options.previous);
  }
  if (resource.customResourceDefinition === undefined && resource.procMountType === false) {
    dropDisabledProcMount(object, options.previous);
  }
  defaultFlowControlObject(object, resource.group, resource.kind);
  if (resource.customResourceDefinition === undefined && resource.group === "networking.k8s.io" && resource.kind === "IngressClass") {
    defaultIngressClass(object);
  }
  if (resource.customResourceDefinition === undefined && resource.group === "networking.k8s.io" && resource.kind === "NetworkPolicy") {
    defaultNetworkPolicy(object);
  }
  if (resource.group === "autoscaling" && resource.kind === "HorizontalPodAutoscaler" && resource.customResourceDefinition === undefined) {
    defaultHorizontalPodAutoscaler(object);
  }
  if (resource.customResourceDefinition === undefined) defaultWorkloadPodSpec(
    object, resource.schemaVersion ?? "1.37", resource.h2cContainerProbe === true, resource.imageVolume !== false,
  );
  if (resource.group === "rbac.authorization.k8s.io" && resource.customResourceDefinition === undefined &&
      (resource.kind === "RoleBinding" || resource.kind === "ClusterRoleBinding")) {
    if (isRecord(object.roleRef) && (object.roleRef.apiGroup == null || object.roleRef.apiGroup === "")) {
      object.roleRef.apiGroup = "rbac.authorization.k8s.io";
    }
    for (const subject of Array.isArray(object.subjects) ? object.subjects : []) {
      if (isRecord(subject) && (subject.apiGroup == null || subject.apiGroup === "") &&
          (subject.kind === "User" || subject.kind === "Group")) subject.apiGroup = "rbac.authorization.k8s.io";
    }
  }
  if (resource.group === "" && resource.version === "v1" && resource.kind === "Service" &&
    resource.customResourceDefinition === undefined) {
    defaultService(object);
    if (options.statusOnly) prepareServiceStatusConditions(object);
  }
  if (resource.apiVersion === "v1" && resource.kind === "Pod" && resource.customResourceDefinition === undefined &&
    podLevelDefaultsEnabled(resource) && !fixedPodLevelDefaults(resource)) defaultPodLevelResources(object, false);
  if (resource.group === "certificates.k8s.io" && resource.kind === "PodCertificateRequest" && isRecord(object.spec)) {
    object.spec.maxExpirationSeconds ??= 86_400;
  }
  if (resource.group === "apiextensions.k8s.io" && resource.kind === "CustomResourceDefinition" &&
      Array.isArray(object.status?.conditions)) {
    for (const condition of object.status.conditions) {
      if (isRecord(condition)) {
        condition.type ??= "";
        condition.status ??= "";
      }
    }
  }

  if (object.apiVersion !== resource.apiVersion) {
    throw new ApiError("BadRequest", "apiVersion must be " + resource.apiVersion + " for " + resource.kind);
  }
  if (object.kind !== resource.kind) {
    throw new ApiError("BadRequest", "kind must be " + resource.kind + " for " + resource.plural);
  }
  if (resource.namespaced) {
    if (namespace !== undefined) {
      if (metadata.namespace !== undefined && metadata.namespace !== namespace) {
        throw new ApiError("BadRequest", "metadata.namespace must match the request namespace");
      }
      metadata.namespace = namespace;
    }
  } else if (namespace !== undefined) {
    throw new ApiError("BadRequest", resource.kind + " is cluster-scoped");
  } else if (metadata.namespace !== undefined && metadata.namespace !== "") {
    throw new ApiError("BadRequest", resource.kind + " is cluster-scoped");
  }

  if (
    metadata.name !== undefined &&
    (typeof metadata.name !== "string" || metadata.name.length === 0)
  ) {
    throw invalid(resource.kind, undefined, [{
      reason: "FieldValueInvalid",
      message: "must be a non-empty string",
      field: "metadata.name",
    }]);
  }
  if (metadata.generateName !== undefined && metadata.generateName !== null && typeof metadata.generateName !== "string") {
    throw invalid(resource.kind, metadata.name, [{
      reason: "FieldValueInvalid",
      message: "must be a string",
      field: "metadata.generateName",
    }]);
  }
  if (metadata.labels !== undefined && !isRecord(metadata.labels)) {
    throw invalid(resource.kind, metadata.name, [{
      reason: "FieldValueInvalid",
      message: "must be a map of string values",
      field: "metadata.labels",
    }]);
  }
  if (
    isRecord(metadata.labels) &&
    Object.values(metadata.labels).some((label) => typeof label !== "string")
  ) {
    throw invalid(resource.kind, metadata.name, [{
      reason: "FieldValueInvalid",
      message: "must contain only string values",
      field: "metadata.labels",
    }]);
  }
  if (metadata.annotations !== undefined && !isRecord(metadata.annotations)) {
    throw invalid(resource.kind, metadata.name, [{
      reason: "FieldValueInvalid",
      message: "must be a map of string values",
      field: "metadata.annotations",
    }]);
  }
  if (
    isRecord(metadata.annotations) &&
    Object.values(metadata.annotations).some((annotation) => typeof annotation !== "string")
  ) {
    throw invalid(resource.kind, metadata.name, [{
      reason: "FieldValueInvalid",
      message: "must contain only string values",
      field: "metadata.annotations",
    }]);
  }

  if (options.validateSchema !== false && (resource.schemaName !== undefined || resource.openApiSchema !== undefined)) {
    object = validateResourceSchema(object, resource, resource.kind, metadata.name, options) as KubernetesObject;
  }
  if (resource.customResourceDefinition === undefined && !(resource.apiVersion === "v1" && resource.kind === "Pod")) {
    const causes = podProbeProtocolCauses(object);
    if (causes.length) throw invalid(resource.kind, metadata.name, causes);
  }
  if (resource.apiVersion === "v1" && resource.kind === "Pod" && resource.customResourceDefinition === undefined && podLevelDefaultsEnabled(resource)) {
    const causes = podLevelResourceCauses(object);
    if (causes.length) throw invalid(resource.kind, metadata.name, causes);
  }
  if (resource.apiVersion === "v1" && resource.kind === "Node" && resource.customResourceDefinition === undefined) {
    const causes = nodeDeclaredFeatureCauses(object);
    if (causes.length) throw invalid(resource.kind, metadata.name, causes);
  }
  let restartPolicySpec: Record<string, unknown> | undefined;
  let restartPolicyField: string | undefined;
  const objectSpec = isRecord(object.spec) ? object.spec : undefined;
  if (resource.group === "" && resource.version === "v1" && resource.kind === "Pod") {
    restartPolicySpec = objectSpec;
    restartPolicyField = "spec";
  } else if (resource.group === "" && resource.version === "v1" && resource.kind === "PodTemplate") {
    const template = isRecord(object.template) ? object.template : undefined;
    restartPolicySpec = isRecord(template?.spec) ? template.spec : undefined;
    restartPolicyField = "template.spec";
  } else if (resource.group === "" && resource.version === "v1" && resource.kind === "ReplicationController") {
    const template = isRecord(objectSpec?.template) ? objectSpec.template : undefined;
    restartPolicySpec = isRecord(template?.spec) ? template.spec : undefined;
    restartPolicyField = "spec.template.spec";
  } else if (resource.group === "apps" && resource.version === "v1" &&
    ["Deployment", "ReplicaSet", "DaemonSet", "StatefulSet"].includes(resource.kind)) {
    const template = isRecord(objectSpec?.template) ? objectSpec.template : undefined;
    restartPolicySpec = isRecord(template?.spec) ? template.spec : undefined;
    restartPolicyField = "spec.template.spec";
  } else if (resource.group === "batch" && resource.version === "v1" && resource.kind === "Job") {
    const template = isRecord(objectSpec?.template) ? objectSpec.template : undefined;
    restartPolicySpec = isRecord(template?.spec) ? template.spec : undefined;
    restartPolicyField = "spec.template.spec";
  } else if (resource.group === "batch" && resource.version === "v1" && resource.kind === "CronJob") {
    const jobTemplate = isRecord(objectSpec?.jobTemplate) ? objectSpec.jobTemplate : undefined;
    const jobSpec = isRecord(jobTemplate?.spec) ? jobTemplate.spec : undefined;
    const template = isRecord(jobSpec?.template) ? jobSpec.template : undefined;
    restartPolicySpec = isRecord(template?.spec) ? template.spec : undefined;
    restartPolicyField = "spec.jobTemplate.spec.template.spec";
  }
  if (restartPolicySpec !== undefined && restartPolicyField !== undefined) {
    const causes: StatusCause[] = [];
    const deadline = restartPolicySpec.activeDeadlineSeconds;
    const minimumDeadline = resource.group === "" && resource.kind === "Pod" && options.previous !== undefined ? 0 : 1;
    if (deadline !== undefined && deadline !== null &&
      (typeof deadline !== "number" || !Number.isSafeInteger(deadline) || deadline < minimumDeadline || deadline > 2_147_483_647)) {
      causes.push({ reason: "FieldValueInvalid", message: `must be between ${minimumDeadline} and 2147483647`,
        field: restartPolicyField + ".activeDeadlineSeconds" });
    }
    if (resource.podDeletionCost !== false) {
      const annotationsAt = (candidate: KubernetesObject): Record<string, unknown> => {
        let template: unknown = candidate;
        for (const key of restartPolicyField!.split(".").slice(0, -1)) {
          template = isRecord(template) ? template[key] : undefined;
        }
        const metadata = isRecord(template) ? template.metadata : undefined;
        return isRecord(metadata) && isRecord(metadata.annotations) ? metadata.annotations : {};
      };
      const value = annotationsAt(object)[podDeletionCostAnnotation];
      const previous = options.previous === undefined ? undefined : annotationsAt(options.previous)[podDeletionCostAnnotation];
      if (value !== undefined && parsePodDeletionCost(value) === undefined &&
        (previous === undefined || parsePodDeletionCost(previous) !== undefined)) {
        const metadataPath = restartPolicyField === "spec" ? "metadata" : restartPolicyField.replace(/\.spec$/, ".metadata");
        causes.push({ reason: "FieldValueInvalid", message: "must be a 32bit integer",
          field: `${metadataPath}.annotations[${podDeletionCostAnnotation}]` });
      }
    }
    causes.push(...podHostnameCauses(restartPolicySpec, restartPolicyField, resource.hostnameOverride !== false));
    validatePodVolumeSources(restartPolicySpec, restartPolicyField, causes);
    validateEmptyDirModes(restartPolicySpec, restartPolicyField, causes);
    validateEnvFiles(restartPolicySpec, restartPolicyField, causes);
    validateEnvironment(restartPolicySpec, restartPolicyField, causes);
    validateContainerHandlers(restartPolicySpec, restartPolicyField, causes);
    validateContainerPortsAndVolumes(restartPolicySpec, restartPolicyField, causes, resource.group === "" && resource.kind === "Pod");
    validateVolumeMountOptions(restartPolicySpec, restartPolicyField, causes);
    validateUserNamespaces(restartPolicySpec, restartPolicyField, causes, resource.userNamespacesHostNetworkSupport === true,
      options.previous === undefined ? undefined : workloadPodSpec(options.previous)?.spec);
    if (resource.kind !== "Pod" || resource.group !== "") causes.push(...podDnsCauses(restartPolicySpec, restartPolicyField));
    causes.push(...podSysctlCauses(restartPolicySpec, restartPolicyField,
      options.previous === undefined ? undefined : workloadPodSpec(options.previous)?.spec));
    causes.push(...podSecurityContextCauses(restartPolicySpec, restartPolicyField,
      options.previous === undefined ? undefined : workloadPodSpec(options.previous)?.spec));
    validatePodContainerRestartPolicies(restartPolicySpec, restartPolicyField, causes);
    validatePodCertificateProjections(restartPolicySpec, restartPolicyField, causes);
    validateProjectedVolumes(restartPolicySpec, restartPolicyField, causes);
    if (resource.imageVolume !== false) validateImageVolumes(restartPolicySpec, restartPolicyField, causes);
    if (resource.atomicWriteVolumeUserFields) validateVolumeUserFields(restartPolicySpec, restartPolicyField, causes);
    validateTaintEntries(restartPolicySpec.tolerations, restartPolicyField + ".tolerations", causes, true, resource.taintTolerationComparisonOperators);
    if (causes.length > 0) throw invalid(resource.kind, metadata.name, causes);
    if (!options.statusOnly) options.warnings?.push(...gitRepoVolumeWarnings(restartPolicySpec, restartPolicyField),
      ...legacyPodVolumeWarnings(restartPolicySpec, restartPolicyField));
  }
  if (resource.group === "node.k8s.io" && resource.kind === "RuntimeClass") {
    const causes: StatusCause[] = [];
    const scheduling = isRecord(object.scheduling) ? object.scheduling : undefined;
    validateTaintEntries(scheduling?.tolerations, "scheduling.tolerations", causes, true, resource.taintTolerationComparisonOperators);
    if (causes.length > 0) throw invalid(resource.kind, metadata.name, causes);
  }
  if (!options.statusOnly && ((resource.group === "" && resource.version === "v1" && resource.kind === "ReplicationController") ||
    (resource.group === "apps" && resource.version === "v1" && resource.kind === "ReplicaSet"))) {
    validateReplicaController(object);
  }
  if (resource.group === "apps" && resource.version === "v1" && resource.kind === "Deployment") {
    defaultDeployment(object);
    validateDeployment(object);
  }
  if (resource.group === "apps" && resource.version === "v1" && resource.kind === "DaemonSet") {
    defaultDaemonSet(object);
    validateDaemonSet(object);
  }
  if (resource.group === "apps" && resource.version === "v1" && resource.kind === "StatefulSet") {
    const strategy = isRecord(object.spec?.updateStrategy) ? object.spec.updateStrategy : undefined;
    const rolling = isRecord(strategy?.rollingUpdate) ? strategy.rollingUpdate : undefined;
    if (resource.maxUnavailableStatefulSet === false && !options.preserveStatefulSetMaxUnavailable && rolling) delete rolling.maxUnavailable;
    defaultStatefulSet(object, resource.maxUnavailableStatefulSet !== false);
    validateStatefulSet(object, resource.statefulSetRecreateStrategy === true || options.allowStatefulSetRecreateStrategy === true);
  }
  if (resource.group === "batch" && resource.version === "v1" && resource.kind === "Job") {
    defaultJob(object);
    validateJob(object);
  }
  if (resource.group === "batch" && resource.version === "v1" && resource.kind === "CronJob") {
    defaultCronJob(object);
    validateCronJob(object);
  }
  if (resource.group === "certificates.k8s.io" && resource.kind === "ClusterTrustBundle") validateClusterTrustBundle(object);
  if (resource.group === "certificates.k8s.io" && resource.kind === "PodCertificateRequest") validatePodCertificateRequest(object);
  if (resource.group === "resource.k8s.io") defaultDraRequests(object);
  if (resource.group === "" && resource.kind === "PersistentVolumeClaim") {
    normalizeClaimDataSources(object);
    validateClaimDataSources(object);
  }
  if (resource.group === "scheduling.k8s.io") validateWorkloadConfiguration(object);
  if (!options.deferNetworkingValidation && resource.customResourceDefinition === undefined && resource.group === "networking.k8s.io") {
    let causes: StatusCause[] = [];
    if (resource.kind === "Ingress") {
      causes = options.statusOnly ? ingressStatusCauses(object, options.previous) : ingressCauses(object, options.previous);
      if (options.previous === undefined && object.metadata.annotations?.["kubernetes.io/ingress.class"] !== undefined &&
          object.spec?.ingressClassName == null) {
        options.warnings?.push('annotation "kubernetes.io/ingress.class" is deprecated, please use spec.ingressClassName instead');
      }
    } else if (resource.kind === "IngressClass") causes = ingressClassCauses(object, options.previous);
    else if (resource.kind === "NetworkPolicy") {
      causes = networkPolicyCauses(object, options.previous, resource.strictIPCIDRValidation !== false);
      if (causes.length === 0) options.warnings?.push(...networkPolicyWarnings(object));
    }
    if (causes.length > 0) throw invalid(resource.kind, metadata.name, causes);
  }
  if (!options.deferRbacValidation && resource.customResourceDefinition === undefined && resource.group === "rbac.authorization.k8s.io") {
    const causes = rbacCauses(object, options.previous);
    if (causes.length) throw invalid(resource.kind, metadata.name, causes);
  }
  if (!options.deferServiceValidation && resource.customResourceDefinition === undefined &&
    resource.group === "" && resource.kind === "Service") {
    if (!options.statusOnly) prepareServiceTransition(object, options.previous);
    const causes = options.statusOnly
      ? serviceStatusCauses(object, options.previous, resource.strictIPCIDRValidation !== false)
      : serviceCauses(object, options.previous, resource.strictIPCIDRValidation !== false);
    if (causes.length) throw invalid(resource.kind, metadata.name, causes);
    options.warnings?.push(...(options.statusOnly ? serviceStatusWarnings(object) : serviceWarnings(object)));
  }
  if (resource.customResourceDefinition === undefined && resource.group === "coordination.k8s.io" &&
    (resource.kind === "Lease" || resource.kind === "LeaseCandidate")) {
    const causes = coordinationCauses(object, options.previous);
    if (causes.length) throw invalid(resource.kind, metadata.name, causes);
  }
  if (resource.group === "" && resource.version === "v1" && resource.kind === "Secret") {
    if (typeof object.type !== "string" || object.type === "") object.type = "Opaque";
    for (const field of ["data", "stringData"] as const) {
      if (object[field] == null) delete object[field];
      else if (!isRecord(object[field])) {
        throw invalid("Secret", metadata.name, [{ reason: "FieldValueInvalid", message: "must be an object", field }]);
      }
    }
    if (isRecord(object.data)) {
      for (const [key, value] of Object.entries(object.data)) {
        if (typeof value !== "string" || !validBase64(value)) {
          throw invalid("Secret", metadata.name, [{ reason: "FieldValueInvalid", message: "must be base64 encoded", field: "data[" + key + "]" }]);
        }
        object.data[key] = Buffer.from(value, "base64").toString("base64");
      }
    }
    if (isRecord(object.stringData)) {
      const data = { ...object.data };
      for (const [key, value] of Object.entries(object.stringData)) {
        if (typeof value !== "string") {
          throw invalid("Secret", metadata.name, [{ reason: "FieldValueInvalid", message: "must be a string", field: "stringData[" + key + "]" }]);
        }
        Object.defineProperty(data, key, {
          value: Buffer.from(value, "utf8").toString("base64"),
          writable: true, enumerable: true, configurable: true,
        });
      }
      if (Object.keys(data).length > 0) object.data = data;
      delete object.stringData;
    }
    if (!options.deferSecretValidation) {
      const causes = [...validateSecret(object), ...secretTypeCauses(object)];
      if (causes.length) throw invalid("Secret", metadata.name, causes);
    }
  }
  if (resource.group === "" && resource.version === "v1" && resource.kind === "ConfigMap" && isRecord(object.binaryData)) {
    for (const [key, value] of Object.entries(object.binaryData)) {
      if (typeof value === "string" && validBase64(value)) object.binaryData[key] = Buffer.from(value, "base64").toString("base64");
    }
  }
  if (!options.deferMetadataValidation && options.validateSchema !== false) {
    const causes = metadataCauses(object, resource.namespaced, options.previous);
    if (causes.length) throw invalid(resource.kind, metadata.name, causes);
  }
  resource.validate?.(object);
  if (resource.group === "" && resource.kind === "PersistentVolume" && !options.statusOnly && isRecord(object.spec)) {
    options.warnings?.push(...legacyPersistentVolumeWarnings(object.spec));
  }
  return object;
}
