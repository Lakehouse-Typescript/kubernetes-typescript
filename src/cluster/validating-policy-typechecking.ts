import type { Environment, TypeCheckResult } from "@marcbachmann/cel-js";
import { openApiV3SchemaAtPath } from "../api/openapi-v3.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import { isRecord, type KubernetesObject } from "../api/types.js";
import { typedAdmissionCELEnvironment } from "../server/admission-cel.js";

interface ExpressionWarning { fieldRef: string; warning: string }

function policyTypeError(message: string): string {
  const overload = /^no such overload: (\S+) (\S+) (\S+)/.exec(message);
  if (overload !== null) {
    return `found no matching overload for '_${overload[2]}_' applied to '(${overload[1]}, ${overload[3]})'` + message.slice(overload[0].length);
  }
  const missingField = /^No such key: ([^\n]+)/.exec(message);
  return missingField === null ? message : `undefined field '${missingField[1]}'` + message.slice(missingField[0].length);
}

function typeWarning(expression: string, result: TypeCheckResult): string {
  const error = result.error;
  const detail = policyTypeError(error?.summary ?? error?.message ?? "type checking failed");
  const position = Math.max(0, Math.min(expression.length, error?.node?.pos ?? error?.range?.start ?? 0));
  const preceding = expression.slice(0, position).split("\n");
  const line = preceding.length;
  const column = (preceding.at(-1)?.length ?? 0) + 1;
  const source = expression.split("\n")[line - 1] ?? "";
  return `ERROR: <input>:${line}:${column}: ${detail}\n | ${source}\n | ${".".repeat(column - 1)}^`;
}

const environments = new WeakMap<ResourceDefinition, Map<ResourceDefinition | undefined, Environment>>();
class SchemaType {}

function registerAdmissionTypes(environment: Environment): void {
  const register = (name: string, fields: Record<string, string>): void => {
    environment.registerType(name, { ctor: SchemaType, fields });
  };
  register("AdmissionRequestKind", { group: "string", version: "string", kind: "string" });
  register("AdmissionRequestResource", { group: "string", version: "string", resource: "string" });
  register("AdmissionRequestUser", {
    username: "string", uid: "string", groups: "list<string>", extra: "map<string, list<string>>",
  });
  register("AdmissionRequest", {
    kind: "AdmissionRequestKind", resource: "AdmissionRequestResource", subResource: "string",
    requestKind: "AdmissionRequestKind", requestResource: "AdmissionRequestResource", requestSubResource: "string",
    name: "string", namespace: "string", operation: "string", userInfo: "AdmissionRequestUser",
    dryRun: "bool", options: "dyn",
  });
  register("AdmissionNamespaceMetadata", {
    name: "string", generateName: "string", namespace: "string", labels: "map<string, string>",
    annotations: "map<string, string>", UID: "string", creationTimestamp: "timestamp",
    deletionGracePeriodSeconds: "int", deletionTimestamp: "timestamp", generation: "int",
    resourceVersion: "string", finalizers: "list<string>",
  });
  register("AdmissionNamespaceSpec", { finalizers: "list<string>" });
  register("AdmissionNamespaceCondition", {
    status: "string", type: "string", lastTransitionTime: "timestamp", message: "string", reason: "string",
  });
  register("AdmissionNamespaceStatus", { conditions: "list<AdmissionNamespaceCondition>", phase: "string" });
  register("AdmissionNamespace", {
    metadata: "AdmissionNamespaceMetadata", spec: "AdmissionNamespaceSpec", status: "AdmissionNamespaceStatus",
  });
}

function celFieldName(name: string): string {
  return name.replaceAll("__", "__underscores__").replaceAll(".", "__dot__")
    .replaceAll("-", "__dash__").replaceAll("/", "__slash__");
}

function schemaType(environment: Environment, resource: ResourceDefinition, prefix: string): string {
  let next = 0;
  const visit = (path: string[], depth: number): string => {
    if (depth > 12 || next > 2_000) return "dyn";
    const schema = openApiV3SchemaAtPath(resource, path);
    if (schema === undefined || schema["x-kubernetes-int-or-string"] === true) return "dyn";
    if (schema.type === "integer") return "int";
    if (schema.type === "number") return "double";
    if (schema.type === "boolean") return "bool";
    if (schema.type === "string") {
      if (schema.format === "date-time") return "timestamp";
      if (schema.format === "byte") return "bytes";
      return "string";
    }
    if (schema.type === "array") return "list<" + visit([...path, "@item"], depth + 1) + ">";
    if (schema.type !== "object" && !isRecord(schema.properties)) return "dyn";
    const properties = isRecord(schema.properties) ? schema.properties : {};
    if (Object.keys(properties).length === 0) {
      if (isRecord(schema.additionalProperties)) {
        return "map<string, " + visit([...path, "__value"], depth + 1) + ">";
      }
      return "map<string, dyn>";
    }
    const name = prefix + "Type" + (++next);
    const fields: Record<string, string> = {};
    for (const key of Object.keys(properties)) fields[celFieldName(key)] = visit([...path, key], depth + 1);
    environment.registerType(name, { ctor: SchemaType, fields });
    return name;
  };
  return visit([], 0);
}

function baseEnvironment(resource: ResourceDefinition, param: ResourceDefinition | undefined): Environment {
  let byParam = environments.get(resource);
  if (byParam === undefined) { byParam = new Map(); environments.set(resource, byParam); }
  const cached = byParam.get(param);
  if (cached !== undefined) return cached;
  const environment = typedAdmissionCELEnvironment();
  registerAdmissionTypes(environment);
  const objectType = schemaType(environment, resource, "Object");
  environment.registerVariable("object", objectType).registerVariable("oldObject", objectType)
    .registerVariable("request", "AdmissionRequest").registerVariable("namespaceObject", "AdmissionNamespace")
    .registerVariable("authorizer", "AdmissionPolicyAuthorizer");
  if (param !== undefined) environment.registerVariable("params", schemaType(environment, param, "Param"));
  byParam.set(param, environment);
  return environment;
}

function referencedResources(spec: Record<string, unknown>, registry: ResourceRegistry): ResourceDefinition[] {
  const constraints = isRecord(spec.matchConstraints) ? spec.matchConstraints : {};
  const rules = Array.isArray(constraints.resourceRules) ? constraints.resourceRules.filter(isRecord) : [];
  const result = new Map<string, ResourceDefinition>();
  let count = 0;
  rulesLoop: for (const rule of rules) {
    const groups = Array.isArray(rule.apiGroups) ? rule.apiGroups.filter((v): v is string => typeof v === "string") : [];
    const versions = Array.isArray(rule.apiVersions) ? rule.apiVersions.filter((v): v is string => typeof v === "string") : [];
    const resources = Array.isArray(rule.resources) ? rule.resources.filter((v): v is string => typeof v === "string" && !/[*/]/.test(v)) : [];
    if (groups.some((v) => v.includes("*")) || versions.some((v) => v.includes("*"))) continue;
    for (const group of [...groups].sort()) for (const version of [...versions].sort()) for (const plural of [...resources].sort()) {
      const resource = registry.getByPlural(plural, group, version);
      if (resource !== undefined) {
        result.set(group + "/" + version + "/" + plural, resource);
        if (++count >= 10) break rulesLoop;
      }
    }
  }
  return [...result.values()].sort((left, right) =>
    left.group.localeCompare(right.group) || left.version.localeCompare(right.version) || left.kind.localeCompare(right.kind));
}

export function validatingPolicyTypeWarnings(policy: KubernetesObject, registry: ResourceRegistry): ExpressionWarning[] {
  const spec = isRecord(policy.spec) ? policy.spec : {};
  const paramKind = isRecord(spec.paramKind) ? spec.paramKind : undefined;
  let param: ResourceDefinition | undefined;
  if (paramKind !== undefined && typeof paramKind.apiVersion === "string" && typeof paramKind.kind === "string") {
    const parts = paramKind.apiVersion.split("/");
    param = registry.getByKind(paramKind.kind, parts.length === 1 ? "" : parts[0], parts.at(-1));
  }
  const validations = Array.isArray(spec.validations) ? spec.validations : [];
  const warnings = new Map<string, string[]>();
  for (const resource of referencedResources(spec, registry)) {
    let environment = baseEnvironment(resource, param).clone();
    if (paramKind !== undefined && param === undefined) environment.registerVariable("params", "dyn");
    const fields: Record<string, string> = {};
    environment.registerType("PolicyVariables", { ctor: SchemaType, fields }).registerVariable("variables", "PolicyVariables");
    for (const variable of Array.isArray(spec.variables) ? spec.variables.filter(isRecord) : []) {
      if (typeof variable.name !== "string" || typeof variable.expression !== "string") continue;
      const result = environment.check(variable.expression);
      fields[variable.name] = result.valid && result.type !== undefined ? result.type : "dyn";
      environment = baseEnvironment(resource, param).clone();
      if (paramKind !== undefined && param === undefined) environment.registerVariable("params", "dyn");
      environment.registerType("PolicyVariables", { ctor: SchemaType, fields }).registerVariable("variables", "PolicyVariables");
    }
    for (const [index, validation] of validations.entries()) {
      if (!isRecord(validation)) continue;
      for (const key of ["expression", "messageExpression"]) {
        const expression = validation[key];
        if (typeof expression !== "string" || expression === "") continue;
        const result = environment.check(expression);
        if (result.valid) continue;
        const field = "spec.validations[" + index + "]." + key;
        const groupVersion = resource.group === "" ? resource.version : resource.group + "/" + resource.version;
        const message = groupVersion + ", Kind=" + resource.kind + ": " + typeWarning(expression, result);
        warnings.set(field, [...(warnings.get(field) ?? []), message]);
      }
    }
  }
  return validations.flatMap((_validation, index) => ["expression", "messageExpression"].flatMap((key) => {
    const fieldRef = "spec.validations[" + index + "]." + key;
    const messages = warnings.get(fieldRef);
    return messages === undefined ? [] : [{ fieldRef, warning: messages.join("\n") }];
  }));
}
