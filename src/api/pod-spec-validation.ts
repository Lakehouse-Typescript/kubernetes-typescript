import { parseQuantityRatio, type QuantityRatio } from "../scheduler/quantities.js";
import { validateLabelSelector } from "./label-selector-validation.js";
import { labelValue, validateAnnotations, validateLabels } from "./metadata-validation.js";
import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";
import { validateDnsLabel, validateDnsSubdomain, validQualifiedName } from "./validation-names.js";

type Fields = Record<string, unknown>;
type AddCause = (field: string, message: string, reason?: string) => void;

const containerGroups = ["containers", "initContainers", "ephemeralContainers"] as const;
const required = "FieldValueRequired";
const forbidden = "FieldValueForbidden";
const notSupported = "FieldValueNotSupported";
const duplicate = "FieldValueDuplicate";

function dnsLabel(value: unknown): boolean {
  return typeof value === "string" && validateDnsLabel(value);
}

function records(value: unknown): Fields[] {
  return Array.isArray(value) ? value.filter(isRecord) : [];
}

function values(value: unknown): unknown[] {
  return Array.isArray(value) ? value : [];
}

function list(value: unknown, field: string, add: AddCause): unknown[] {
  if (value !== undefined && !Array.isArray(value)) add(field, "must be an array");
  return values(value);
}

function object(value: unknown, field: string, add: AddCause): Fields | undefined {
  if (value !== undefined && !isRecord(value)) add(field, "must be an object");
  return isRecord(value) ? value : undefined;
}

/**
 * The pod spec upstream validates for a StatefulSet. The controller overwrites the hostname and subdomain, and mounts
 * every volume claim template in place of a pod volume with the same name.
 */
export function statefulSetPodSpec(workloadSpec: Fields, podSpec: Fields): Fields {
  const { hostname: _hostname, subdomain: _subdomain, ...spec } = podSpec;
  const claims = new Map<string, Fields>();
  for (const template of records(workloadSpec.volumeClaimTemplates)) {
    const name = isRecord(template.metadata) ? template.metadata.name : undefined;
    if (typeof name === "string") claims.set(name, { name, persistentVolumeClaim: { claimName: name } });
  }
  if (claims.size === 0) return spec;
  const volumes = values(podSpec.volumes).map((volume) => {
    const claim = isRecord(volume) && typeof volume.name === "string" ? claims.get(volume.name) : undefined;
    if (claim !== undefined) claims.delete(claim.name as string);
    return claim ?? volume;
  });
  return { ...spec, volumes: [...volumes, ...claims.values()] };
}

function compare(left: QuantityRatio, right: QuantityRatio): bigint {
  return left.numerator * right.denominator - right.numerator * left.denominator;
}

function nativeResource(name: string): boolean {
  return !name.includes("/") || name.includes("kubernetes.io/");
}

function extendedResource(name: string): boolean {
  return !nativeResource(name) && !name.startsWith("requests.") && validQualifiedName("requests." + name);
}

function validateContainerResourceName(name: string, field: string, add: AddCause): void {
  if (!validQualifiedName(name)) add(field, "must be a valid resource name");
  else if (!name.includes("/")) {
    if (!["cpu", "memory", "ephemeral-storage"].includes(name) && !name.startsWith("hugepages-")) {
      add(field, "must be a standard resource for containers");
    }
  } else if (!nativeResource(name) && !extendedResource(name)) add(field, "doesn't follow extended resource name standard");
}

function validateResourceQuantity(name: string, value: unknown, field: string, add: AddCause): QuantityRatio | undefined {
  const quantity = parseQuantityRatio(value);
  if (quantity === undefined) {
    add(field, "must be a valid resource quantity");
    return undefined;
  }
  if (extendedResource(name) && quantity.numerator % quantity.denominator !== 0n) add(field, "must be an integer");
  if (name.startsWith("hugepages-")) {
    const page = parseQuantityRatio(name.slice("hugepages-".length));
    if (page === undefined || page.numerator === 0n ||
      quantity.numerator * page.denominator % (quantity.denominator * page.numerator) !== 0n) {
      add(field, "must be a positive integer multiple of the page size");
    }
  }
  return quantity;
}

function validateResources(resources: Fields, field: string, claimNames: Set<string>, add: AddCause): void {
  const limits = isRecord(resources.limits) ? resources.limits : {};
  const requests = isRecord(resources.requests) ? resources.requests : {};
  const parsedLimits = new Map<string, QuantityRatio | undefined>();
  for (const [name, value] of Object.entries(limits)) {
    const path = `${field}.limits[${name}]`;
    validateContainerResourceName(name, path, add);
    parsedLimits.set(name, validateResourceQuantity(name, value, path, add));
  }
  for (const [name, value] of Object.entries(requests)) {
    const path = `${field}.requests[${name}]`;
    validateContainerResourceName(name, path, add);
    const request = validateResourceQuantity(name, value, path, add);
    const overcommit = nativeResource(name) && !name.startsWith("hugepages-");
    if (!parsedLimits.has(name)) {
      if (!overcommit) add(field + ".limits", "limit must be set for non overcommitable resources", required);
      continue;
    }
    const limit = parsedLimits.get(name);
    if (request === undefined || limit === undefined) continue;
    const difference = compare(request, limit);
    if (!overcommit && difference !== 0n) add(field + ".requests", `must be equal to the ${name} limit`);
    else if (difference > 0n) add(field + ".requests", `must be less than or equal to the ${name} limit`);
  }
  const names = [...Object.keys(limits), ...Object.keys(requests)];
  if (names.some((name) => name.startsWith("hugepages-")) && !names.includes("cpu") && !names.includes("memory")) {
    add(field, "hugepages require cpu or memory", forbidden);
  }
  const seenClaims = new Set<string>();
  values(resources.claims).forEach((claim, index) => {
    const path = `${field}.claims[${index}]`;
    const name = isRecord(claim) ? claim.name : undefined;
    if (!isRecord(claim) || typeof name !== "string" || name === "") {
      add(path, "Required value", required);
      return;
    }
    const request = typeof claim.request === "string" ? claim.request : "";
    if (request !== "" && !dnsLabel(request)) add(path + ".request", "must be a valid DNS label");
    const key = request === "" ? name : name + "/" + request;
    if (seenClaims.has(name) || seenClaims.has(key) ||
      (request === "" && [...seenClaims].some((seen) => seen.startsWith(name + "/")))) {
      add(path, "claim is already referenced", duplicate);
    }
    seenClaims.add(key);
    if (!claimNames.has(name)) add(path, "must be one of the names in spec.resourceClaims", "FieldValueNotFound");
  });
}

function validateResizePolicy(container: Fields, field: string, initContainer: boolean, podRestartPolicy: unknown, add: AddCause): void {
  const seen = new Set<unknown>();
  records(container.resizePolicy).forEach((policy, index) => {
    if (seen.has(policy.resourceName)) add(`${field}[${index}]`, "resource names must be unique", duplicate);
    seen.add(policy.resourceName);
    if (policy.resourceName !== "cpu" && policy.resourceName !== "memory") add(field, "must be cpu or memory", notSupported);
    if (policy.restartPolicy !== "NotRequired" && policy.restartPolicy !== "RestartContainer") {
      add(field, "must be NotRequired or RestartContainer", notSupported);
    }
    if (podRestartPolicy === "Never" && policy.restartPolicy !== "NotRequired") {
      add(field, "must be NotRequired when the pod restartPolicy is Never");
    }
    if (initContainer && container.restartPolicy !== "Always" && policy.restartPolicy === "RestartContainer") {
      add(`${field}[${index}].restartPolicy`, "must not be RestartContainer for init containers without restartPolicy=Always");
    }
  });
}

function validateContainers(spec: Fields, path: string, pod: boolean, claimNames: Set<string>, add: AddCause): void {
  if (values(spec.containers).length === 0) add(path + ".containers", "at least one container is required", required);
  const names = new Set<string>();
  for (const group of containerGroups) {
    values(spec[group]).forEach((container, index) => {
      if (!isRecord(container)) return;
      const field = `${path}.${group}[${index}]`;
      if (typeof container.name === "string" && container.name !== "") {
        if (names.has(container.name)) add(field + ".name", "must be unique across all container types", duplicate);
        names.add(container.name);
      }
      // The rules for ephemeral containers check their names and images.
      if (group !== "ephemeralContainers") {
        if (typeof container.name !== "string" || container.name === "") add(field + ".name", "name is required", required);
        else if (!dnsLabel(container.name)) add(field + ".name", "must be a valid DNS label");
        if (typeof container.image !== "string" || container.image === "") add(field + ".image", "image is required", required);
      }
      if (pod && typeof container.image === "string" && container.image.trim() !== container.image) {
        add(field + ".image", "must not have leading or trailing whitespace");
      }
      if (container.terminationMessagePolicy !== undefined &&
        container.terminationMessagePolicy !== "File" && container.terminationMessagePolicy !== "FallbackToLogsOnError") {
        add(field + ".terminationMessagePolicy", "must be File or FallbackToLogsOnError", notSupported);
      }
      if (container.imagePullPolicy !== undefined && !["Always", "IfNotPresent", "Never"].includes(String(container.imagePullPolicy))) {
        add(field + ".imagePullPolicy", "must be Always, IfNotPresent, or Never", notSupported);
      }
      if (isRecord(container.resources)) validateResources(container.resources, field + ".resources", claimNames, add);
      validateResizePolicy(container, field + ".resizePolicy", group === "initContainers", spec.restartPolicy, add);
    });
  }
}

function hasEphemeralContainerFieldValue(value: unknown): boolean {
  if (value === undefined || value === null || value === false || value === 0 || value === "") return false;
  if (Array.isArray(value)) return true;
  if (isRecord(value)) return Object.keys(value).length > 0;
  return true;
}

function validateEphemeralContainers(spec: Fields, causes: StatusCause[]): void {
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
      if (!validateDnsLabel(name)) {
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

function validateNodeSelectorTerm(term: unknown, field: string, allowInvalidValues: boolean, add: AddCause): void {
  if (!isRecord(term)) return;
  records(term.matchExpressions).forEach((expression, index) => {
    const path = `${field}.matchExpressions[${index}]`;
    const entries = values(expression.values);
    if (expression.operator === "In" || expression.operator === "NotIn") {
      if (entries.length === 0) add(path + ".values", "must be specified when operator is In or NotIn", required);
    } else if (expression.operator === "Exists" || expression.operator === "DoesNotExist") {
      if (entries.length > 0) add(path + ".values", "may not be specified when operator is Exists or DoesNotExist", forbidden);
    } else if (expression.operator === "Gt" || expression.operator === "Lt") {
      if (entries.length !== 1) add(path + ".values", "must be a single value when operator is Gt or Lt", required);
    } else add(path + ".operator", "must be In, NotIn, Exists, DoesNotExist, Gt, or Lt");
    if (!validQualifiedName(expression.key)) add(path + ".key", "must be a valid label key");
    if (!allowInvalidValues) entries.forEach((value, valueIndex) => {
      if (!labelValue(value)) add(`${path}.values[${valueIndex}]`, "must be a valid label value");
    });
  });
  records(term.matchFields).forEach((expression, index) => {
    const path = `${field}.matchFields[${index}]`;
    const entries = values(expression.values);
    if (expression.operator !== "In" && expression.operator !== "NotIn") add(path + ".operator", "must be In or NotIn");
    else if (entries.length !== 1) add(path + ".values", "must be a single value for a node field selector", required);
    if (expression.key !== "metadata.name") add(path + ".key", "must be metadata.name");
    else entries.forEach((value, valueIndex) => {
      if (typeof value !== "string" || !validateDnsSubdomain(value)) add(`${path}.values[${valueIndex}]`, "must be a valid node name");
    });
  });
}

function validateWeight(term: Fields, field: string, add: AddCause): void {
  const weight = term.weight;
  if (typeof weight !== "number" || !Number.isInteger(weight) || weight < 1 || weight > 100) {
    add(field + ".weight", "must be in the range 1-100");
  }
}

function validateNodeAffinity(affinity: Fields, field: string, add: AddCause): void {
  const selector = affinity.requiredDuringSchedulingIgnoredDuringExecution;
  if (isRecord(selector)) {
    const path = field + ".requiredDuringSchedulingIgnoredDuringExecution.nodeSelectorTerms";
    const terms = values(selector.nodeSelectorTerms);
    if (terms.length === 0) add(path, "must have at least one node selector term", required);
    terms.forEach((term, index) => validateNodeSelectorTerm(term, `${path}[${index}]`, false, add));
  }
  records(affinity.preferredDuringSchedulingIgnoredDuringExecution).forEach((term, index) => {
    const path = `${field}.preferredDuringSchedulingIgnoredDuringExecution[${index}]`;
    validateWeight(term, path, add);
    validateNodeSelectorTerm(term.preference, path + ".preference", true, add);
  });
}

// Pods get their match label keys merged into the selector on creation, so upstream rejects a key that the selector
// already uses. In a template a key only conflicts when the selector itself repeats it.
function selectorConflicts(selector: Fields, pod: boolean): Set<string> {
  const seen = new Set(Object.keys(isRecord(selector.matchLabels) ? selector.matchLabels : {}));
  const conflicts = new Set(pod ? seen : []);
  for (const expression of records(selector.matchExpressions)) {
    if (typeof expression.key !== "string") continue;
    if (pod || seen.has(expression.key)) conflicts.add(expression.key);
    seen.add(expression.key);
  }
  return conflicts;
}

function validateMatchLabelKeys(term: Fields, field: string, name: "matchLabelKeys" | "mismatchLabelKeys", pod: boolean, add: AddCause): void {
  const keys = list(term[name], `${field}.${name}`, add);
  if (keys.length === 0) return;
  if (!isRecord(term.labelSelector)) {
    add(`${field}.${name}`, "must not be specified when labelSelector is not set", forbidden);
    return;
  }
  const conflicts = name === "matchLabelKeys" ? selectorConflicts(term.labelSelector, pod) : new Set<string>();
  const mismatched = new Set(name === "matchLabelKeys" ? values(term.mismatchLabelKeys) : []);
  const seen = new Set<unknown>();
  keys.forEach((key, index) => {
    const path = `${field}.${name}[${index}]`;
    if (!validQualifiedName(key)) {
      add(path, "must be a valid label key");
      return;
    }
    if (pod && seen.has(key)) add(path, "label key must be unique", duplicate);
    seen.add(key);
    if (conflicts.has(key)) add(path, "exists in both matchLabelKeys and labelSelector");
    if (mismatched.has(key)) add(path, "exists in both matchLabelKeys and mismatchLabelKeys");
  });
}

function validatePodAffinityTerm(term: unknown, field: string, pod: boolean, causes: StatusCause[], add: AddCause): void {
  if (!isRecord(term)) {
    add(field + ".topologyKey", "can not be empty", required);
    return;
  }
  if (typeof term.topologyKey !== "string" || term.topologyKey === "") add(field + ".topologyKey", "can not be empty", required);
  else if (!validQualifiedName(term.topologyKey)) add(field + ".topologyKey", "must be a valid label key");
  for (const name of ["labelSelector", "namespaceSelector"]) {
    if (term[name] !== undefined) validateLabelSelector(term[name], `${field}.${name}`, causes);
  }
  list(term.namespaces, field + ".namespaces", add).forEach((namespace, index) => {
    if (!dnsLabel(namespace)) add(`${field}.namespaces[${index}]`, "must be a valid namespace name");
  });
  validateMatchLabelKeys(term, field, "matchLabelKeys", pod, add);
  validateMatchLabelKeys(term, field, "mismatchLabelKeys", pod, add);
}

function validateAffinity(affinity: Fields, field: string, pod: boolean, causes: StatusCause[], add: AddCause): void {
  const nodeAffinity = object(affinity.nodeAffinity, field + ".nodeAffinity", add);
  if (nodeAffinity !== undefined) validateNodeAffinity(nodeAffinity, field + ".nodeAffinity", add);
  for (const kind of ["podAffinity", "podAntiAffinity"]) {
    const configured = object(affinity[kind], `${field}.${kind}`, add) ?? {};
    const requiredField = `${field}.${kind}.requiredDuringSchedulingIgnoredDuringExecution`;
    list(configured.requiredDuringSchedulingIgnoredDuringExecution, requiredField, add).forEach((term, index) =>
      validatePodAffinityTerm(term, `${requiredField}[${index}]`, pod, causes, add));
    const preferredField = `${field}.${kind}.preferredDuringSchedulingIgnoredDuringExecution`;
    list(configured.preferredDuringSchedulingIgnoredDuringExecution, preferredField, add).filter(isRecord).forEach((term, index) => {
      const path = `${preferredField}[${index}]`;
      validateWeight(term, path, add);
      validatePodAffinityTerm(term.podAffinityTerm, path + ".podAffinityTerm", pod, causes, add);
    });
  }
}

function validateTopologySpreadConstraints(spec: Fields, path: string, pod: boolean, causes: StatusCause[], add: AddCause): void {
  const seen = new Set<string>();
  const positive = (value: unknown): boolean =>
    typeof value === "number" && Number.isInteger(value) && value >= 1 && value <= 2_147_483_647;
  list(spec.topologySpreadConstraints, path + ".topologySpreadConstraints", add).forEach((constraint, index) => {
    if (!isRecord(constraint)) return;
    const field = `${path}.topologySpreadConstraints[${index}]`;
    const { maxSkew, topologyKey, whenUnsatisfiable, minDomains, labelSelector } = constraint;
    if (!positive(maxSkew)) add(field + ".maxSkew", "must be a positive int32");
    if (typeof topologyKey !== "string" || topologyKey === "") add(field + ".topologyKey", "must not be empty", required);
    if (whenUnsatisfiable !== "DoNotSchedule" && whenUnsatisfiable !== "ScheduleAnyway") {
      add(field + ".whenUnsatisfiable", "must be DoNotSchedule or ScheduleAnyway", notSupported);
    }
    const kind = `${String(topologyKey)}\u0000${String(whenUnsatisfiable)}`;
    if (seen.has(kind)) add(field, "topologyKey and whenUnsatisfiable must be unique", duplicate);
    seen.add(kind);
    if (minDomains !== undefined) {
      if (!positive(minDomains)) add(field + ".minDomains", "must be a positive int32");
      if (whenUnsatisfiable !== "DoNotSchedule") add(field + ".minDomains", "can only be used when whenUnsatisfiable is DoNotSchedule");
    }
    for (const policy of ["nodeAffinityPolicy", "nodeTaintsPolicy"]) {
      if (constraint[policy] !== undefined && constraint[policy] !== "Honor" && constraint[policy] !== "Ignore") {
        add(`${field}.${policy}`, "must be Honor or Ignore", notSupported);
      }
    }
    if (labelSelector !== undefined) validateLabelSelector(labelSelector, field + ".labelSelector", causes);
    validateMatchLabelKeys(constraint, field, "matchLabelKeys", pod, add);
  });
}

function validateResourceClaims(spec: Fields, path: string, add: AddCause): Set<string> {
  const names = new Set<string>();
  records(spec.resourceClaims).forEach((claim, index) => {
    const field = `${path}.resourceClaims[${index}]`;
    if (typeof claim.name !== "string" || claim.name === "") add(field + ".name", "Required value", required);
    else if (names.has(claim.name)) add(field + ".name", "must be unique", duplicate);
    else {
      if (!dnsLabel(claim.name)) add(field + ".name", "must be a valid DNS label");
      names.add(claim.name);
    }
    const sources = ["resourceClaimName", "resourceClaimTemplateName"].filter((key) => claim[key] !== undefined);
    if (sources.length !== 1) add(field, "must specify exactly one of resourceClaimName and resourceClaimTemplateName");
    for (const key of sources) {
      const name = claim[key];
      if (typeof name !== "string" || !validateDnsSubdomain(name)) add(`${field}.${key}`, "must be a valid DNS subdomain name");
    }
  });
  return names;
}

function validateWindowsHostProcess(spec: Fields, path: string, add: AddCause): void {
  const hostProcess = (owner: Fields): unknown => isRecord(owner.securityContext) && isRecord(owner.securityContext.windowsOptions)
    ? owner.securityContext.windowsOptions.hostProcess : undefined;
  const podValue = hostProcess(spec);
  let total = 0, enabled = 0;
  for (const group of containerGroups) values(spec[group]).forEach((container, index) => {
    if (!isRecord(container)) return;
    const value = hostProcess(container);
    total++;
    if (value ?? podValue) enabled++;
    if (podValue !== undefined && value !== undefined && podValue !== value) {
      add(`${path}.${group}[${index}].securityContext.windowsOptions.hostProcess`, "must match the pod value when both are specified");
    }
  });
  if (enabled === 0) return;
  if (enabled !== total) add(path, "all containers must be hostProcess containers when any of them is");
  if (spec.hostNetwork !== true) add(path + ".hostNetwork", "must be true if the pod contains any hostProcess containers");
}

/** Checks that ValidatePodSpec makes for pods and pod templates alike and that no more specific module covers. */
function podSpecCauses(spec: Fields, path: string, pod: boolean): StatusCause[] {
  const causes: StatusCause[] = [];
  const add: AddCause = (field, message, reason = "FieldValueInvalid") => { causes.push({ reason, field, message }); };
  const claimNames = validateResourceClaims(spec, path, add);
  validateContainers(spec, path, pod, claimNames, add);
  if (pod) validateEphemeralContainers(spec, causes);
  if (spec.restartPolicy !== undefined && !["Always", "OnFailure", "Never"].includes(String(spec.restartPolicy))) {
    add(path + ".restartPolicy", "must be Always, OnFailure, or Never", notSupported);
  }
  validateLabels(spec.nodeSelector, path + ".nodeSelector", causes);
  if (spec.shareProcessNamespace === true && spec.hostPID === true) {
    add(path + ".shareProcessNamespace", "shareProcessNamespace and hostPID cannot both be enabled");
  }
  const affinity = object(spec.affinity, path + ".affinity", add);
  if (affinity !== undefined) validateAffinity(affinity, path + ".affinity", pod, causes, add);
  records(spec.readinessGates).forEach((gate, index) => {
    if (!validQualifiedName(gate.conditionType)) add(`${path}.readinessGates[${index}].conditionType`, "must be a qualified name");
  });
  const gates = new Set<unknown>();
  records(spec.schedulingGates).forEach((gate, index) => {
    if (!validQualifiedName(gate.name)) add(`${path}.schedulingGates[${index}]`, "must be a qualified name");
    if (gates.has(gate.name)) add(`${path}.schedulingGates[${index}]`, "must be unique", duplicate);
    gates.add(gate.name);
  });
  validateTopologySpreadConstraints(spec, path, pod, causes, add);
  for (const field of ["serviceAccountName", "nodeName", "priorityClassName", "runtimeClassName"]) {
    const value = spec[field];
    // Only the runtime class name is a pointer, so an empty string counts as set for it alone.
    if (value === undefined || (value === "" && field !== "runtimeClassName")) continue;
    if (typeof value !== "string" || !validateDnsSubdomain(value)) add(`${path}.${field}`, "must be a valid DNS subdomain name");
  }
  if (spec.preemptionPolicy !== undefined && spec.preemptionPolicy !== "PreemptLowerPriority" && spec.preemptionPolicy !== "Never") {
    add(path + ".preemptionPolicy", "must be PreemptLowerPriority or Never", notSupported);
  }
  if (isRecord(spec.overhead)) validateResources({ limits: spec.overhead }, path + ".overhead", new Set(), add);
  if (isRecord(spec.os)) {
    const os = spec.os.name;
    if (os === undefined || os === "") add(path + ".os.name", "Required value", required);
    else if (os !== "linux" && os !== "windows") add(path + ".os", "must be linux or windows", notSupported);
    if (os === "windows") {
      if (spec.shareProcessNamespace !== undefined) {
        add(path + ".shareProcessNamespace", "cannot be set for a windows pod", forbidden);
      }
      for (const field of ["hostPID", "hostIPC"]) {
        if (spec[field] === true) add(`${path}.${field}`, "cannot be set for a windows pod", forbidden);
      }
    }
  }
  validateWindowsHostProcess(spec, path, add);
  return causes;
}

/** Checks a pod template's metadata and the pod fields that a template may not use. */
function podTemplateCauses(template: Fields, path: string): StatusCause[] {
  const causes: StatusCause[] = [];
  const metadata = isRecord(template.metadata) ? template.metadata : {};
  validateLabels(metadata.labels, path + ".labels", causes);
  validateAnnotations(metadata.annotations, path + ".annotations", causes);
  if (isRecord(template.spec) && values(template.spec.ephemeralContainers).length > 0) {
    causes.push({ reason: forbidden, field: path + ".spec.ephemeralContainers", message: "ephemeral containers are not allowed in a pod template" });
  }
  return causes;
}

/** Drops the failures an update did not introduce, so objects stored under looser rules stay updatable. */
export function introducedCauses(causes: StatusCause[], previous: () => StatusCause[]): StatusCause[] {
  if (causes.length === 0) return causes;
  const key = (cause: StatusCause): string => JSON.stringify([cause.reason, cause.field, cause.message]);
  const known = new Set(previous().map(key));
  return causes.filter((cause) => !known.has(key(cause)));
}

/** Checks the pod or pod template at the given pod spec path of an object. */
export function workloadPodCauses(object: KubernetesObject, path: string): StatusCause[] {
  let owner: unknown = object;
  for (const key of path.split(".").slice(0, -1)) owner = isRecord(owner) ? owner[key] : undefined;
  const template = isRecord(owner) ? owner : {};
  const spec = isRecord(template.spec) ? template.spec : {};
  if (path === "spec") return podSpecCauses(spec, path, true);
  return [
    ...podTemplateCauses(template, path.slice(0, -".spec".length)),
    ...podSpecCauses(object.kind === "StatefulSet" && isRecord(object.spec) ? statefulSetPodSpec(object.spec, spec) : spec, path, false),
  ];
}
