import type { IncomingMessage } from "node:http";
import { ApiError } from "../api/errors.js";
import type { ResourceRegistry } from "../api/resources.js";
import { parseFieldSelector } from "../api/selectors.js";
import type { KubernetesObject } from "../api/types.js";
import type { AuthorizationAttributes } from "../auth/rbac-authorizer.js";
import { isTruthy, parseResourceRoute, type ParsedRoute } from "./request-route.js";

function requestNameFromFieldSelector(url: URL): string | undefined {
  const nameRequirements = parseFieldSelector(url.searchParams.get("fieldSelector"))
    .filter((requirement) => requirement.key === "metadata.name");
  if (nameRequirements.length !== 1 || nameRequirements[0]?.operator !== "equals") return undefined;
  const name = nameRequirements[0].values[0];
  if (name === undefined || name === "" || name === "." || name === ".." || name.includes("/") || name.includes("%")) {
    return undefined;
  }
  return name;
}

async function aggregatedAuthorizationAttributes(
  request: IncomingMessage,
  url: URL,
  segments: string[],
  apiServiceFor: (group: string, version: string) => Promise<KubernetesObject | undefined>,
): Promise<AuthorizationAttributes | undefined> {
  if (segments[0] !== "apis" || segments.length < 4 || segments[1] === undefined || segments[2] === undefined) {
    return undefined;
  }
  const group = segments[1];
  const version = segments[2];
  if (await apiServiceFor(group, version) === undefined) return undefined;
  const tail = segments.slice(3);
  let resource: string;
  let namespace: string | undefined;
  let name: string | undefined;
  let subresource: string | undefined;
  if (tail[0] === "namespaces" && tail.length >= 3) {
    namespace = tail[1];
    resource = tail[2] ?? "";
    name = tail[3];
    subresource = tail.slice(4).join("/") || undefined;
  } else {
    resource = tail[0] ?? "";
    name = tail[1];
    subresource = tail.slice(2).join("/") || undefined;
  }
  const method = request.method ?? "GET";
  let verb: string;
  if ((method === "GET" || method === "HEAD") && isTruthy(url.searchParams.get("watch"))) {
    verb = "watch";
  } else if (method === "GET" || method === "HEAD") {
    verb = name === undefined ? "list" : "get";
  } else if (method === "POST") {
    verb = "create";
  } else if (method === "PUT") {
    verb = "update";
  } else if (method === "PATCH") {
    verb = "patch";
  } else if (method === "DELETE") {
    verb = name === undefined ? "deletecollection" : "delete";
  } else {
    verb = method.toLowerCase();
  }
  if (name === undefined && (method === "GET" || method === "HEAD")) {
    name = requestNameFromFieldSelector(url);
  }
  return {
    verb,
    group,
    resource,
    ...(subresource === undefined ? {} : { subresource }),
    ...(namespace === undefined ? {} : { namespace }),
    ...(name === undefined ? {} : { name }),
  };
}

export async function requestAuthorizationAttributes(
  request: IncomingMessage,
  url: URL,
  segments: string[],
  registry: ResourceRegistry,
  apiServiceFor: (group: string, version: string) => Promise<KubernetesObject | undefined>,
): Promise<AuthorizationAttributes> {
  const method = request.method ?? "GET";
  const isResourcePath =
    (segments[0] === "api" && segments.length >= 3) ||
    (segments[0] === "apis" && segments.length >= 4);
  if (!isResourcePath) {
    return {
      verb: method === "HEAD" ? "get" : method.toLowerCase(),
      nonResourceURL: url.pathname,
    };
  }

  let route: ParsedRoute;
  try {
    route = parseResourceRoute(segments, registry);
  } catch (error) {
    if (error instanceof ApiError && error.reason === "NotFound") {
      const aggregated = await aggregatedAuthorizationAttributes(request, url, segments, apiServiceFor);
      if (aggregated !== undefined) return aggregated;
    }
    throw error;
  }
  const resource = route.resource;
  if (resource === undefined) throw new ApiError("NotFound", "resource not found");
  let verb: string;
  if (route.legacyProxy === true) {
    return { verb: "proxy", group: resource.group, resource: resource.plural,
      ...(route.namespace === undefined ? {} : { namespace: route.namespace }),
      ...(route.name === undefined ? {} : { name: route.name }) };
  }
  if (resource.plural === "pods" &&
      (route.subresource === "exec" || route.subresource === "attach" || route.subresource === "portforward")) {
    verb = "create";
  } else if ((method === "GET" || method === "HEAD") && (route.legacyWatch === true ||
      (route.name === undefined && isTruthy(url.searchParams.get("watch"))))) {
    verb = "watch";
  } else if (method === "GET" || method === "HEAD") {
    verb = route.name === undefined ? "list" : "get";
  } else if (method === "POST") {
    verb = "create";
  } else if (method === "PUT") {
    verb = "update";
  } else if (method === "PATCH") {
    verb = "patch";
  } else if (method === "DELETE") {
    verb = route.name === undefined ? "deletecollection" : "delete";
  } else {
    verb = method === "OPTIONS" ? "" : method.toLowerCase();
  }

  let name = route.name;
  if (name === undefined && (method === "GET" || method === "HEAD")) {
    name = requestNameFromFieldSelector(url);
  }
  return {
    verb,
    group: resource.group,
    resource: resource.plural,
    ...(route.subresource === undefined ? {} : { subresource: route.subresource }),
    ...(route.namespace === undefined ? {} : { namespace: route.namespace }),
    ...(name === undefined ? {} : { name }),
    ...(["list", "watch", "deletecollection"].includes(verb) && url.searchParams.get("fieldSelector") !== null
      ? { fieldSelector: url.searchParams.get("fieldSelector")! } : {}),
  };
}

