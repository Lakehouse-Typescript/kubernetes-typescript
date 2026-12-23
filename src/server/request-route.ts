import { ApiError } from "../api/errors.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";

export interface ParsedRoute {
  resource?: ResourceDefinition;
  group: string;
  version: string;
  namespace?: string;
  name?: string;
  subresource?: string;
  proxyPath?: string[];
  legacyProxy?: boolean;
  legacyWatch?: boolean;
}

export function isTruthy(value: string | null): boolean {
  return value !== null && value !== "0" && value.toLowerCase() !== "false";
}

export function parseResourceRoute(segments: string[], registry: ResourceRegistry): ParsedRoute {
  let group: string;
  let version: string;
  let tail: string[];
  if (segments[0] === "api" && segments[1] === "v1") {
    group = "";
    version = "v1";
    tail = segments.slice(2);
  } else if (
    segments[0] === "apis" &&
    segments[1] !== undefined &&
    segments[2] !== undefined
  ) {
    group = segments[1];
    version = segments[2];
    tail = segments.slice(3);
  } else {
    throw new ApiError("NotFound", "API path not found");
  }
  const legacyProxy = tail[0] === "proxy";
  const legacyWatch = tail[0] === "watch";
  if (legacyProxy || legacyWatch) tail = tail.slice(1);
  if (tail.length === 0) throw new ApiError("BadRequest", "resource path is required");

  let resourceName: string;
  let namespace: string | undefined;
  let name: string | undefined;
  let subresource: string | undefined;
  let remainder: string[] = [];

  if (tail[0] === "namespaces" && tail.length === 2) {
    resourceName = "namespaces";
    name = tail[1];
  } else if (tail[0] === "namespaces" && tail.length >= 3) {
    const namespacedResource = registry.getByPlural(tail[2] ?? "", group, version);
    if (namespacedResource === undefined) {
      resourceName = "namespaces";
      name = tail[1];
      remainder = tail.slice(2);
    } else {
      namespace = tail[1];
      resourceName = tail[2] ?? "";
      name = tail[3];
      remainder = tail.slice(4);
    }
  } else {
    resourceName = tail[0] ?? "";
    name = tail[1];
    remainder = tail.slice(2);
  }
  if (legacyProxy) {
    if (name === undefined) throw new ApiError("BadRequest", "proxy resource name is required");
    subresource = "proxy";
  } else if (remainder[0] === "proxy") {
    subresource = "proxy";
    remainder = remainder.slice(1);
  } else {
    subresource = remainder.join("/") || undefined;
  }
  if (legacyWatch && subresource !== undefined) throw new ApiError("NotFound", "watch subresource not found");

  const resource = registry.getByPlural(resourceName, group, version);
  if (resource === undefined) throw new ApiError("NotFound", "the server could not find the requested resource");
  if (resource.namespaced && resourceName !== "namespaces" && namespace === undefined && name !== undefined) {
    throw new ApiError("BadRequest", "a namespace is required when addressing a namespaced object");
  }
  if (!resource.namespaced && namespace !== undefined) {
    throw new ApiError("BadRequest", resource.kind + " is cluster-scoped");
  }
  return {
    resource, group, version, namespace, name, subresource,
    ...(legacyWatch ? { legacyWatch: true } : {}),
    ...(subresource === "proxy" ? { proxyPath: remainder, ...(legacyProxy ? { legacyProxy: true } : {}) } : {}),
  };
}

