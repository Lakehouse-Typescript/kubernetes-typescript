import { isDeepStrictEqual } from "node:util";
import { ApiError, invalid } from "../api/errors.js";
import { connectObjectSelectorMatches, connectSchema, connectWireObject } from "../api/connect-options.js";
import { applyJsonPatch, mergeAppliedValue } from "../api/patch.js";
import { openApiV3SchemaAtPath } from "../api/openapi-v3.js";
import type { ResourceDefinition } from "../api/resources.js";
import { isRecord, type KubernetesObject, type StatusCause } from "../api/types.js";
import { checkAdmissionPolicyExpression } from "../server/admission-cel.js";
import { policyExpressionEvaluator } from "./policy-variables.js";
import { policyMatchConditions } from "./policy-match-conditions.js";
import { checkMutationExpression, evaluateMutationExpression } from "../server/mutation-cel.js";
import { policyResultToJson } from "../server/admission-cel.js";
import { CelCostBudget, celCostBudget, celMatchConditionCostBudget, shareCelBudget } from "../server/kubernetes-cel-cost.js";
import {
  objectSelectorMatches, rulesMatch, validateAdmissionPolicyConfiguration,
  ValidatingAdmissionPolicyAdmission, type ValidatingAdmissionPolicyRequest,
} from "./validating-admission-policy.js";

const group = "admissionregistration.k8s.io";
const protectedKinds = new Set([
  "mutatingadmissionpolicies", "mutatingadmissionpolicybindings",
  "validatingadmissionpolicies", "validatingadmissionpolicybindings",
]);
const virtualGroups = new Set(["authentication.k8s.io", "authorization.k8s.io"]);
const virtualKinds = new Set(["TokenReview", "SelfSubjectReview", "LocalSubjectAccessReview", "SelfSubjectRulesReview", "SubjectAccessReview", "SelfSubjectAccessReview"]);

function object(value: unknown): Record<string, unknown> { return isRecord(value) ? value : {}; }
function array(value: unknown): unknown[] { return Array.isArray(value) ? value : []; }
function strings(value: unknown): string[] { return array(value).filter((item): item is string => typeof item === "string"); }

export function validateMutatingAdmissionPolicyConfiguration(resource: ResourceDefinition, value: KubernetesObject): void {
  if (resource.group !== group || !["v1", "v1beta1", "v1alpha1"].includes(resource.version) ||
    !["mutatingadmissionpolicies", "mutatingadmissionpolicybindings"].includes(resource.plural)) return;
  const spec = object(value.spec);
  const binding = resource.plural === "mutatingadmissionpolicybindings";
  const commonResource = { ...resource, version: "v1", plural: binding ? "validatingadmissionpolicybindings" : "validatingadmissionpolicies" };
  const commonObject = {
    ...value,
    spec: binding ? { ...spec, validationActions: ["Deny"] }
      : { ...spec, validations: [{ expression: "true" }], auditAnnotations: [] },
  };
  validateAdmissionPolicyConfiguration(commonResource, commonObject, checkAdmissionPolicyExpression, true);
  const causes: StatusCause[] = [];
  const add = (field: string, message: string): void => { causes.push({ reason: "FieldValueInvalid", field, message }); };
  const matches = object(binding ? spec.matchResources : spec.matchConstraints);
  for (const [index, raw] of array(matches.resourceRules).entries()) {
    if (strings(object(raw).operations).some((op) => !["*", "CREATE", "UPDATE", "CONNECT"].includes(op))) {
      add("spec." + (binding ? "matchResources" : "matchConstraints") + ".resourceRules[" + index + "].operations", "must be *, CREATE, UPDATE, or CONNECT");
    }
  }
  if (!binding) {
    if (!["Never", "IfNeeded"].includes(String(spec.reinvocationPolicy))) {
      add("spec.reinvocationPolicy", "must be Never or IfNeeded");
    }
    const mutations = array(spec.mutations);
    if (mutations.length === 0) add("spec.mutations", "must contain at least one mutation");
    mutations.forEach((raw, index) => {
      const mutation = object(raw);
      const field = "spec.mutations[" + index + "]";
      const type = mutation.patchType;
      const key = type === "JSONPatch" ? "jsonPatch" : type === "ApplyConfiguration" ? "applyConfiguration" : undefined;
      if (key === undefined) { add(field + ".patchType", "must be JSONPatch or ApplyConfiguration"); return; }
      if (mutation[key === "jsonPatch" ? "applyConfiguration" : "jsonPatch"] !== undefined) add(field, "must specify only the selected patch type");
      const expression = object(mutation[key]).expression;
      if (typeof expression !== "string" || expression.trim() === "") { add(field + "." + key + ".expression", "is required"); return; }
      try {
        const checked = checkMutationExpression(expression);
        if (!checked.valid) throw checked.error ?? new Error("expression is invalid");
        const expected = key === "jsonPatch" ? "list" : "map";
        if (checked.type !== undefined && checked.type !== "dyn" && !checked.type.startsWith(expected)) {
          add(field + "." + key + ".expression", "must evaluate to " + expected);
        }
      } catch (error) {
        add(field + "." + key + ".expression", error instanceof Error ? error.message : String(error));
      }
    });
  }
  if (causes.length > 0) throw invalid(resource.kind, value.metadata.name, causes);
}

function rejectAtomic(value: unknown, resource: ResourceDefinition, path: string[] = []): void {
  const schema = openApiV3SchemaAtPath(resource, path);
  if (schema === undefined) {
    const parent = path.length === 0 ? undefined : openApiV3SchemaAtPath(resource, path.slice(0, -1));
    if (parent?.["x-kubernetes-preserve-unknown-fields"] === true || parent?.additionalProperties === true) return;
    throw new Error("invalid ApplyConfiguration: field is not declared in schema: ." + path.join("."));
  }
  const type = schema.type;
  if (value != null && ((type === "object" && !isRecord(value)) || (type === "array" && !Array.isArray(value)) ||
    (type === "string" && typeof value !== "string") || (type === "boolean" && typeof value !== "boolean") ||
    (type === "integer" && !Number.isInteger(value)) || (type === "number" && typeof value !== "number"))) {
    throw new Error("invalid ApplyConfiguration: type mismatch at ." + path.join("."));
  }
  if (Array.isArray(value)) {
    if (schema?.["x-kubernetes-list-type"] === undefined || schema["x-kubernetes-list-type"] === "atomic") {
      throw new Error("invalid ApplyConfiguration: may not mutate atomic arrays, maps or structs: ." + path.join("."));
    }
    for (const item of value) rejectAtomic(item, resource, [...path, "@item"]);
  } else if (isRecord(value)) {
    if (schema?.["x-kubernetes-map-type"] === "atomic") {
      throw new Error("invalid ApplyConfiguration: may not mutate atomic arrays, maps or structs: ." + path.join("."));
    }
    for (const [key, child] of Object.entries(value)) rejectAtomic(child, resource, [...path, key]);
  }
}

export class MutatingAdmissionPolicyAdmission extends ValidatingAdmissionPolicyAdmission {
  async mutate(request: ValidatingAdmissionPolicyRequest, reinvocable = new Set<string>(), reinvocation = false): Promise<KubernetesObject | undefined> {
    const resource = request.resource;
    if ((resource.group === group && protectedKinds.has(resource.plural)) ||
      (virtualGroups.has(resource.group) && virtualKinds.has(resource.kind)) || request.operation === "DELETE") return request.object;
    const policiesResource = this.registry.getByPlural("mutatingadmissionpolicies", group);
    const bindingsResource = this.registry.getByPlural("mutatingadmissionpolicybindings", group);
    if (policiesResource === undefined || bindingsResource === undefined) return request.object;
    const [policies, bindings] = await Promise.all([this.store.list(policiesResource), this.store.list(bindingsResource)]);
    const byName = new Map(policies.items.map((policy) => [policy.metadata.name, policy]));
    const nsResource = this.registry.getByPlural("namespaces");
    const namespace = resource.namespaced && request.route.namespace !== undefined && nsResource !== undefined
      ? await this.store.get(nsResource, undefined, request.route.namespace) : undefined;
    let current = request.object;
    const matchedBindings = new Set<string>();
    const eligible: Array<{ policy: KubernetesObject; binding: KubernetesObject; after: KubernetesObject | undefined }> = [];
    const invoke = async (policy: KubernetesObject, binding: KubernetesObject): Promise<void> => {
      const spec = object(policy.spec);
      const bindingSpec = object(binding.spec);
      const constraints = object(spec.matchConstraints);
      const matches = object(bindingSpec.matchResources);
      const failurePolicy = spec.failurePolicy === "Ignore" ? "Ignore" : "Fail";
      const fail = (error: unknown): void => {
        if (failurePolicy === "Ignore") return;
        throw new ApiError("Invalid", "MutatingAdmissionPolicy '" + String(policy.metadata.name) + "' with binding '" +
          String(binding.metadata.name) + "' failed: " + (error instanceof Error ? error.message : String(error)));
      };
      if (!rulesMatch(constraints.resourceRules, resource, request.route.subresource, request.operation, constraints.matchPolicy, this.registry) ||
        rulesMatch(constraints.excludeResourceRules, resource, request.route.subresource, request.operation, constraints.matchPolicy, this.registry)) return;
      if (array(matches.resourceRules).length > 0 && !rulesMatch(matches.resourceRules, resource, request.route.subresource, request.operation, matches.matchPolicy, this.registry)) return;
      if (rulesMatch(matches.excludeResourceRules, resource, request.route.subresource, request.operation, matches.matchPolicy, this.registry)) return;
      const selectorMatches = (selector: unknown): boolean => request.operation === "CONNECT"
        ? connectObjectSelectorMatches(selector) : objectSelectorMatches(selector, current, request.oldObject);
      if (!(await this.namespaceSelectorMatches(constraints.namespaceSelector, request, namespace)) ||
        !(await this.namespaceSelectorMatches(matches.namespaceSelector, request, namespace)) ||
        !selectorMatches(constraints.objectSelector) || !selectorMatches(matches.objectSelector)) return;
      let params: Array<KubernetesObject | null>;
      try {
        params = await this.parametersFor(spec, bindingSpec, request);
        if (params.length === 0) {
          if (object(bindingSpec.paramRef).parameterNotFoundAction === "Allow") return;
          throw new Error("no parameters matched the policy binding");
        }
      } catch (error) { fail(error); return; }
      for (const param of params) {
        const context = this.celContext({ ...request, ...(current === undefined ? {} : { object: current }) }, namespace, param, spec.paramKind !== undefined);
        context.object = request.operation === "CONNECT" && current !== undefined ? connectWireObject(current) : current ?? null;
        try {
          const matchContext = shareCelBudget<Record<string, unknown>>({ ...context, namespaceObject: null }, new CelCostBudget(celMatchConditionCostBudget));
          shareCelBudget(context, new CelCostBudget(celCostBudget));
          delete matchContext.variables;
          if (!(await policyMatchConditions(spec.matchConditions, (expression) =>
            evaluateMutationExpression(expression, matchContext)))) continue;
          if (binding.metadata.name !== undefined) matchedBindings.add(binding.metadata.name);
          const evaluate = policyExpressionEvaluator(spec, context, evaluateMutationExpression);
          for (const raw of array(spec.mutations)) {
            if (current === undefined) break;
            try {
              const mutation = object(raw);
              const key = mutation.patchType === "JSONPatch" ? "jsonPatch" : "applyConfiguration";
              const expression = object(mutation[key]).expression;
              if (typeof expression !== "string") throw new Error("mutation expression is required");
              const connecting = request.operation === "CONNECT";
              const target = connecting ? connectWireObject(current) : current;
              const schema = connecting ? connectSchema(resource, current.kind) : resource;
              context.object = target;
              const patch = policyResultToJson(await evaluate(expression));
              let patched: unknown;
              if (key === "jsonPatch") {
                if (!Array.isArray(patch)) throw new Error("JSONPatch expression must return an array");
                try { patched = applyJsonPatch(target, patch); }
                catch (error) {
                  if (!(error instanceof ApiError && error.reason === "Conflict")) throw error;
                  patched = target;
                }
              } else {
                if (!isRecord(patch)) throw new Error("ApplyConfiguration expression must return an object");
                rejectAtomic(patch, schema);
                patched = mergeAppliedValue(target, patch, schema);
              }
              if (connecting && (!isRecord(patched) || Object.hasOwn(patched, "metadata"))) throw new Error("mutation changed connection options identity");
              const next = (connecting && isRecord(patched) ? { ...patched, metadata: {} } : patched) as KubernetesObject;
              if (!isRecord(next) || !isRecord(next.metadata) || next.apiVersion !== request.object?.apiVersion ||
                next.kind !== request.object?.kind || next.metadata.name !== request.object?.metadata.name ||
                next.metadata.namespace !== request.object?.metadata.namespace) throw new Error("mutation changed object identity");
              current = next;
            } catch (error) {
              if (failurePolicy !== "Ignore") throw error;
            }
          }
        } catch (error) { fail(error); }
      }
    };
    for (const binding of bindings.items) {
      if (reinvocation && !reinvocable.has(binding.metadata.name ?? "")) continue;
      const policy = byName.get(object(binding.spec).policyName as string);
      if (policy === undefined) continue;
      await invoke(policy, binding);
      if (!reinvocation && object(policy.spec).reinvocationPolicy === "IfNeeded" && matchedBindings.has(binding.metadata.name ?? "")) {
        reinvocable.add(binding.metadata.name ?? "");
        eligible.push({ policy, binding, after: current === undefined ? undefined : structuredClone(current) });
      }
    }
    for (const entry of eligible) {
      if (!isDeepStrictEqual(entry.after, current)) await invoke(entry.policy, entry.binding);
    }
    return current;
  }
}
