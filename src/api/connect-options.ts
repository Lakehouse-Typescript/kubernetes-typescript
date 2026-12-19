import { ApiError } from "./errors.js";
import type { ResourceDefinition } from "./resources.js";
import { isRecord, type KubernetesObject } from "./types.js";

export function podConnectKind(subresource: string | undefined): string | undefined {
  switch (subresource) {
    case "exec": return "PodExecOptions";
    case "attach": return "PodAttachOptions";
    case "portforward": return "PodPortForwardOptions";
    default: return undefined;
  }
}

export function proxyConnectKind(resource: ResourceDefinition, subresource: string | undefined): string | undefined {
  return resource.group === "" && subresource === "proxy" && ["pods", "services", "nodes"].includes(resource.plural)
    ? resource.kind + "ProxyOptions" : undefined;
}

export function podConnectOptions(subresource: string, url: URL): KubernetesObject {
  const kind = podConnectKind(subresource);
  if (kind === undefined) throw new ApiError("BadRequest", "unsupported Pod connection");
  const result: KubernetesObject = { apiVersion: "v1", kind, metadata: {} };
  if (subresource === "portforward") {
    const ports = url.searchParams.getAll("ports").flatMap((value) => value.split(","));
    if (ports.some((port) => !/^[0-9]+$/.test(port) || Number(port) > 65_535)) {
      throw new ApiError("BadRequest", "ports must be integers");
    }
    if (ports.length > 0) result.ports = ports.map(Number);
    return result;
  }
  for (const key of ["stdin", "stdout", "stderr", "tty"]) {
    const raw = url.searchParams.get(key);
    if (raw !== null && raw !== "0" && raw.toLowerCase() !== "false") result[key] = true;
  }
  const container = url.searchParams.get("container");
  if (container) result.container = container;
  if (subresource === "exec") {
    const commands = url.searchParams.getAll("command");
    result.command = commands.length === 0 ? null : commands;
  }
  return result;
}

export function connectWireObject(object: KubernetesObject): Record<string, unknown> {
  const { metadata: _metadata, ...options } = object;
  return options;
}

export function connectObjectSelectorMatches(selector: unknown): boolean {
  if (!isRecord(selector)) return true;
  const labels = isRecord(selector.matchLabels) ? selector.matchLabels : {};
  const expressions = Array.isArray(selector.matchExpressions) ? selector.matchExpressions : [];
  return Object.keys(labels).length === 0 && expressions.length === 0;
}

export function connectSchema(resource: ResourceDefinition, kind: string): ResourceDefinition {
  const properties: Record<string, unknown> = {
    apiVersion: { type: "string" }, kind: { type: "string" },
  };
  if (kind.endsWith("ProxyOptions")) {
    properties.path = { type: "string" };
  } else if (kind === "PodPortForwardOptions") {
    properties.ports = { type: "array", "x-kubernetes-list-type": "atomic", items: { type: "integer" } };
  } else {
    for (const key of ["stdin", "stdout", "stderr", "tty"]) properties[key] = { type: "boolean" };
    properties.container = { type: "string" };
    if (kind === "PodExecOptions") properties.command = { type: "array", "x-kubernetes-list-type": "atomic", items: { type: "string" } };
  }
  return { ...resource, kind, openApiSchema: { type: "object", properties } };
}

export function podConnectUrl(url: URL, options: KubernetesObject): URL {
  const result = new URL(url);
  const keys = options.kind === "PodPortForwardOptions" ? ["ports"] :
    options.kind === "PodExecOptions" ? ["stdin", "stdout", "stderr", "tty", "container", "command"] :
      ["stdin", "stdout", "stderr", "tty", "container"];
  for (const key of Object.keys(options)) {
    if (key !== "apiVersion" && key !== "kind" && key !== "metadata" && !keys.includes(key)) {
      throw new ApiError("BadRequest", "unknown Pod connection option " + key);
    }
  }
  for (const key of keys) {
    result.searchParams.delete(key);
    const value = options[key];
    if (value === undefined || value === null) continue;
    const valid = key === "command" ? Array.isArray(value) && value.every((item) => typeof item === "string")
      : key === "ports" ? Array.isArray(value) && value.every((item) => Number.isInteger(item) && item >= -2_147_483_648 && item <= 2_147_483_647)
        : key === "container" ? typeof value === "string" : typeof value === "boolean";
    if (!valid) throw new ApiError("BadRequest", "invalid Pod connection option " + key);
    if (value === false || value === "") continue;
    const values = Array.isArray(value) ? value : [value];
    if (values.some((item) => typeof item !== "string" && typeof item !== "number" && typeof item !== "boolean")) {
      throw new ApiError("BadRequest", "invalid Pod connection option " + key);
    }
    for (const item of values) result.searchParams.append(key, String(item));
  }
  if (!isRecord(options.metadata)) throw new ApiError("BadRequest", "invalid Pod connection options");
  return result;
}
