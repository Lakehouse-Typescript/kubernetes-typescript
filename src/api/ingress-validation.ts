import { isIP } from "node:net";
import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";
import { validateDnsSubdomain } from "./validation-names.js";

const dnsLabel = /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/;
const controllerPath = /^[A-Za-z0-9/\-._~%!$&'()*+,;=:]+$/;
const invalidPathParts = ["//", "/./", "/../", "%2f", "%2F"];
const classAnnotation = "kubernetes.io/ingress.class";

function label(value: unknown): value is string {
  return typeof value === "string" && value.length <= 63 && dnsLabel.test(value);
}

function subdomain(value: unknown): value is string {
  return typeof value === "string" && validateDnsSubdomain(value);
}

function host(value: string): boolean {
  return value.startsWith("*.") ? value.length <= 253 && subdomain(value.slice(2)) : subdomain(value);
}

function ip(value: string): boolean {
  if (isIP(value) !== 0) return true;
  const parts = value.split(".");
  return parts.length === 4 && parts.every((part) => /^\d{1,3}$/.test(part) && Number(part) <= 255);
}

function pathSegment(value: unknown): value is string {
  return typeof value === "string" && value !== "" && value !== "." && value !== ".." && !/[/%]/.test(value);
}

function add(causes: StatusCause[], field: string, message: string, reason = "FieldValueInvalid"): void {
  causes.push({ reason, message, field });
}

function reference(value: Record<string, unknown>, field: string, causes: StatusCause[]): void {
  if (value.apiGroup != null && !subdomain(value.apiGroup)) {
    add(causes, field + ".apiGroup", "must be a valid DNS subdomain");
  }
  for (const key of ["kind", "name"]) {
    if (value[key] == null || value[key] === "") add(causes, field + "." + key, "is required", "FieldValueRequired");
    else if (!pathSegment(value[key])) add(causes, field + "." + key, "must be a valid path segment");
  }
}

function portName(value: unknown): boolean {
  return typeof value === "string" && value.length <= 15 && /^[a-z0-9]+(?:-[a-z0-9]+)*$/.test(value) && /[a-z]/.test(value);
}

function backend(value: unknown, field: string, causes: StatusCause[]): void {
  const object = isRecord(value) ? value : {};
  const service = isRecord(object.service) ? object.service : undefined;
  const resource = isRecord(object.resource) ? object.resource : undefined;
  if (service !== undefined && resource !== undefined) {
    add(causes, field, "cannot set both resource and service backends");
  } else if (resource !== undefined) {
    reference(resource, field + ".resource", causes);
  } else if (service !== undefined) {
    if (service.name == null || service.name === "") add(causes, field + ".service.name", "is required", "FieldValueRequired");
    else if (!label(service.name)) add(causes, field + ".service.name", "must be a valid DNS label");
    const port = isRecord(service.port) ? service.port : {};
    const hasName = port.name != null && port.name !== "";
    const hasNumber = port.number != null && port.number !== 0;
    if (hasName && hasNumber) add(causes, field, "cannot set both port name and port number");
    else if (hasName && !portName(port.name)) add(causes, field + ".service.port.name", "must be a valid port name");
    else if (hasNumber && (typeof port.number !== "number" || !Number.isInteger(port.number) || port.number < 1 || port.number > 65535)) {
      add(causes, field + ".service.port.number", "must be between 1 and 65535");
    } else if (!hasName && !hasNumber) add(causes, field, "port name or number is required", "FieldValueRequired");
  } else add(causes, field, "resource or service backend is required");
}

function ruleValue(rule: Record<string, unknown>, field: string, causes: StatusCause[]): void {
  if (!isRecord(rule.http)) return;
  const paths = Array.isArray(rule.http.paths) ? rule.http.paths : [];
  if (paths.length === 0) add(causes, field + ".http.paths", "is required", "FieldValueRequired");
  for (const [index, value] of paths.entries()) {
    const path = isRecord(value) ? value : {};
    const pathField = field + ".http.paths[" + index + "]";
    if (path.pathType == null) {
      add(causes, pathField + ".pathType", "pathType must be specified", "FieldValueRequired");
      continue;
    }
    const text = typeof path.path === "string" ? path.path : "";
    if (path.pathType === "Exact" || path.pathType === "Prefix") {
      if (!text.startsWith("/")) add(causes, pathField + ".path", "must be an absolute path");
      for (const part of invalidPathParts) {
        if (text.includes(part)) add(causes, pathField + ".path", "must not contain '" + part + "'");
      }
      for (const suffix of ["/..", "/."]) {
        if (text.endsWith(suffix)) add(causes, pathField + ".path", "cannot end with '" + suffix + "'");
      }
    } else if (path.pathType === "ImplementationSpecific") {
      if (text !== "" && !text.startsWith("/")) add(causes, pathField + ".path", "must be an absolute path");
    } else add(causes, pathField + ".pathType", "must be Exact, Prefix or ImplementationSpecific", "FieldValueNotSupported");
    backend(path.backend, pathField + ".backend", causes);
  }
}

export function defaultIngressClass(object: KubernetesObject): void {
  const parameters = object.spec?.parameters;
  if (isRecord(parameters) && parameters.scope == null) parameters.scope = "Cluster";
}

export function ingressClassCauses(object: KubernetesObject, previous?: KubernetesObject): StatusCause[] {
  const causes: StatusCause[] = [];
  const spec = object.spec ?? {};
  const controller = spec.controller;
  if (controller == null || controller === "") add(causes, "spec.controller", "is required", "FieldValueRequired");
  else if (typeof controller !== "string") add(causes, "spec.controller", "must be a domain-prefixed path");
  else {
    const slash = controller.indexOf("/");
    if (controller.length > 250) add(causes, "spec.controller", "must be at most 250 characters");
    if (slash < 1 || !subdomain(controller.slice(0, slash)) || !controllerPath.test(controller.slice(slash + 1))) {
      add(causes, "spec.controller", "must be a domain-prefixed path");
    }
  }
  if (previous !== undefined && (controller ?? "") !== (previous.spec?.controller ?? "")) {
    add(causes, "spec.controller", "field is immutable", "FieldValueForbidden");
  }
  if (isRecord(spec.parameters)) {
    const parameters = spec.parameters;
    reference(parameters, "spec.parameters", causes);
    if (parameters.scope == null) add(causes, "spec.parameters.scope", "is required", "FieldValueRequired");
    else if (parameters.scope !== "Cluster" && parameters.scope !== "Namespace") {
      add(causes, "spec.parameters.scope", "must be Cluster or Namespace", "FieldValueNotSupported");
    } else if (parameters.scope === "Namespace") {
      if (parameters.namespace == null) add(causes, "spec.parameters.namespace", "is required for Namespace scope", "FieldValueRequired");
      else if (!label(parameters.namespace)) add(causes, "spec.parameters.namespace", "must be a valid namespace name");
    } else if (parameters.namespace != null) add(causes, "spec.parameters.namespace", "must be unset for Cluster scope", "FieldValueForbidden");
  }
  return causes;
}

export function ingressCauses(object: KubernetesObject, previous?: KubernetesObject): StatusCause[] {
  const causes: StatusCause[] = [];
  const spec = object.spec ?? {};
  const rules = Array.isArray(spec.rules) ? spec.rules : [];
  if (rules.length === 0 && spec.defaultBackend == null) add(causes, "spec", "either defaultBackend or rules must be specified");
  if (spec.defaultBackend != null) backend(spec.defaultBackend, "spec.defaultBackend", causes);
  const oldTLS = Array.isArray(previous?.spec?.tls) ? previous.spec.tls : [];
  const allowInvalidSecret = oldTLS.some((tls) => isRecord(tls) && tls.secretName != null && tls.secretName !== "" && !subdomain(tls.secretName));
  const oldRules = Array.isArray(previous?.spec?.rules) ? previous.spec.rules : [];
  const allowInvalidWildcard = oldRules.some((rule) => {
    if (!isRecord(rule) || typeof rule.host !== "string" || !rule.host.includes("*")) return false;
    const errors: StatusCause[] = [];
    ruleValue(rule, "spec.rules", errors);
    return errors.length > 0;
  });
  for (const [index, value] of rules.entries()) {
    if (!isRecord(value)) continue;
    const field = "spec.rules[" + index + "]";
    const name = typeof value.host === "string" ? value.host : "";
    if (name !== "") {
      if (ip(name)) add(causes, field + ".host", "must be a DNS name, not an IP address");
      if (!host(name)) add(causes, field + ".host", "must be a valid DNS name or wildcard DNS name");
    }
    if (!name.includes("*") || !allowInvalidWildcard) ruleValue(value, field, causes);
  }
  for (const [index, value] of (Array.isArray(spec.tls) ? spec.tls : []).entries()) {
    if (!isRecord(value)) continue;
    const field = "spec.tls[" + index + "]";
    for (const [hostIndex, name] of (Array.isArray(value.hosts) ? value.hosts : []).entries()) {
      if (typeof name !== "string" || !host(name)) add(causes, field + ".hosts[" + hostIndex + "]", "must be a valid DNS name or wildcard DNS name");
    }
    if (!allowInvalidSecret && value.secretName != null && value.secretName !== "" && !subdomain(value.secretName)) {
      add(causes, field + ".secretName", "must be a valid secret name");
    }
  }
  if (spec.ingressClassName != null && !subdomain(spec.ingressClassName)) {
    add(causes, "spec.ingressClassName", "must be a valid DNS subdomain");
  }
  const annotation = object.metadata.annotations?.[classAnnotation];
  if (previous === undefined && annotation !== undefined && spec.ingressClassName != null && annotation !== spec.ingressClassName) {
    add(causes, "annotations." + classAnnotation, "must match ingressClassName when both are specified");
  }
  return causes;
}

export function ingressStatusCauses(object: KubernetesObject, previous?: KubernetesObject): StatusCause[] {
  const causes: StatusCause[] = [];
  const status = isRecord(object.status?.loadBalancer) ? object.status.loadBalancer : {};
  const oldStatus = isRecord(previous?.status?.loadBalancer) ? previous.status.loadBalancer : {};
  const oldIngress = Array.isArray(oldStatus.ingress) ? oldStatus.ingress : [];
  const oldIPs = new Set(oldIngress.filter(isRecord).map((entry) => entry.ip));
  for (const [index, value] of (Array.isArray(status.ingress) ? status.ingress : []).entries()) {
    if (!isRecord(value)) continue;
    const field = "status.loadBalancer.ingress[" + index + "]";
    if (typeof value.ip === "string" && value.ip !== "" && (!ip(value.ip) || value.ip.includes("%")) && !oldIPs.has(value.ip)) {
      add(causes, field + ".ip", "must be a valid IP address");
    }
    if (typeof value.hostname === "string" && value.hostname !== "") {
      if (!subdomain(value.hostname)) add(causes, field + ".hostname", "must be a valid DNS subdomain");
      if (ip(value.hostname)) add(causes, field + ".hostname", "must be a DNS name, not an IP address");
    }
  }
  return causes;
}
