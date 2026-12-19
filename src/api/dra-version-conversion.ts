import { isRecord, type KubernetesObject } from "./types.js";

const requestFields = [
  "deviceClassName", "selectors", "allocationMode", "count", "adminAccess",
  "tolerations", "capacity", "derivedAttributes",
] as const;
const deviceFields = [
  "attributes", "capacity", "consumesCounters", "nodeName", "nodeSelector", "allNodes",
  "taints", "bindsToNode", "bindingConditions", "bindingFailureConditions",
  "allowMultipleAllocations", "nodeAllocatableResources",
] as const;

function moveFields(source: Record<string, unknown>, target: Record<string, unknown>, fields: readonly string[]): void {
  for (const field of fields) {
    if (Object.hasOwn(source, field)) {
      target[field] = source[field];
      delete source[field];
    }
  }
}

function requestVersion(request: Record<string, unknown>, toV1: boolean): void {
  if (toV1) {
    const exact: Record<string, unknown> = {};
    moveFields(request, exact, requestFields);
    if (Object.entries(exact).some(([key, value]) => value != null &&
      (key === "deviceClassName" || key === "allocationMode" ? value !== "" : key === "count" ? value !== 0 : true))) {
      request.exactly = exact;
    }
  } else if (isRecord(request.exactly)) {
    moveFields(request.exactly, request, requestFields);
    delete request.exactly;
  }
}

function deviceVersion(device: Record<string, unknown>, toV1: boolean): void {
  if (toV1) {
    if (isRecord(device.basic)) moveFields(device.basic, device, deviceFields);
    delete device.basic;
  } else {
    const basic: Record<string, unknown> = {};
    moveFields(device, basic, deviceFields);
    device.basic = basic;
  }
}

function claimSpecVersion(spec: unknown, toV1: boolean): void {
  if (!isRecord(spec) || !isRecord(spec.devices) || !Array.isArray(spec.devices.requests)) return;
  for (const request of spec.devices.requests) {
    if (isRecord(request)) requestVersion(request, toV1);
  }
}

export function convertDraVersion(object: KubernetesObject, version: string): KubernetesObject {
  const result = structuredClone(object);
  const fromBeta1 = object.apiVersion === "resource.k8s.io/v1beta1";
  const toBeta1 = version === "v1beta1";
  if (fromBeta1 !== toBeta1) {
    if (object.kind === "ResourceClaim") claimSpecVersion(result.spec, fromBeta1);
    if (object.kind === "ResourceClaimTemplate") claimSpecVersion(result.spec?.spec, fromBeta1);
    if (object.kind === "ResourceSlice" && isRecord(result.spec)) {
      if (Array.isArray(result.spec.devices)) {
        for (const device of result.spec.devices) if (isRecord(device)) deviceVersion(device, fromBeta1);
      }
      if (result.spec.nodeName === "") delete result.spec.nodeName;
      if (result.spec.allNodes === false) delete result.spec.allNodes;
    }
  }
  result.apiVersion = "resource.k8s.io/" + version;
  return result;
}

export function defaultDraRequests(object: KubernetesObject): void {
  if (object.kind !== "ResourceClaim" && object.kind !== "ResourceClaimTemplate") return;
  const spec = object.kind === "ResourceClaimTemplate" && isRecord(object.spec?.spec) ? object.spec.spec : object.spec;
  if (!isRecord(spec) || !isRecord(spec.devices) || !Array.isArray(spec.devices.requests)) return;
  const apply = (request: Record<string, unknown>): void => {
    if (request.allocationMode === undefined || request.allocationMode === "") request.allocationMode = "ExactCount";
    if (request.allocationMode === "ExactCount" && (request.count === undefined || request.count === 0)) request.count = 1;
  };
  for (const request of spec.devices.requests) {
    if (!isRecord(request)) continue;
    if (object.apiVersion === "resource.k8s.io/v1beta1" && typeof request.deviceClassName === "string" && request.deviceClassName !== "") apply(request);
    if (isRecord(request.exactly)) apply(request.exactly);
    if (Array.isArray(request.firstAvailable)) {
      for (const alternative of request.firstAvailable) if (isRecord(alternative)) apply(alternative);
    }
  }
}
