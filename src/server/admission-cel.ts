import { Environment, type ParseResult } from "@marcbachmann/cel-js";
import { registerAdmissionPolicyAuthorizerCel } from "../cluster/validating-admission-policy.js";
import { registerKubernetesQuantityCel } from "./kubernetes-quantity-cel.js";
import { registerKubernetesSemverCel } from "./kubernetes-semver-cel.js";
import { registerKubernetesNetworkCel } from "./kubernetes-network-cel.js";
import { registerKubernetesListsCel } from "./kubernetes-lists-cel.js";
import { registerKubernetesRegexCel, useKubernetesRegex } from "./kubernetes-regex-cel.js";
import { registerKubernetesURLCel } from "./kubernetes-url-cel.js";
import { registerKubernetesFormatCel } from "./kubernetes-format-cel.js";
import { registerKubernetesSetsCel } from "./kubernetes-sets-cel.js";
import { registerKubernetesStringsCel, useKubernetesStrings } from "./kubernetes-strings-cel.js";
import { validateKubernetesLiterals } from "./kubernetes-cel-validation.js";

const admissionCelEnvironment = new Environment({
  unlistedVariablesAreDyn: true,
  homogeneousAggregateLiterals: false,
  enableOptionalTypes: true,
  limits: {
    maxAstNodes: 4_096,
    maxDepth: 128,
    maxListElements: 1_000,
    maxMapEntries: 1_000,
    maxCallArguments: 32,
  },
});
registerAdmissionPolicyAuthorizerCel(admissionCelEnvironment);
registerKubernetesQuantityCel(admissionCelEnvironment);
registerKubernetesSemverCel(admissionCelEnvironment);
registerKubernetesNetworkCel(admissionCelEnvironment);
registerKubernetesListsCel(admissionCelEnvironment);
registerKubernetesRegexCel(admissionCelEnvironment);
registerKubernetesURLCel(admissionCelEnvironment);
registerKubernetesFormatCel(admissionCelEnvironment);
registerKubernetesSetsCel(admissionCelEnvironment);
registerKubernetesStringsCel(admissionCelEnvironment);
admissionCelEnvironment.registerFunction("escapeJsonPatchKey(string): string", (key) =>
  key.replaceAll("~", "~0").replaceAll("/", "~1"));
const admissionCelExpressions = new Map<string, ParseResult>();
const customResourceEnvironments = new Map<string, Environment>();
const customResourceExpressions = new Map<string, ParseResult>();

export function typedAdmissionCELEnvironment(): Environment {
  return admissionCelEnvironment.clone({ unlistedVariablesAreDyn: false });
}

export function customResourceCELEnvironment(): Environment {
  return typedAdmissionCELEnvironment();
}

export function parseCustomResourceCondition(expression: string, type: string, optionalOldSelf: boolean): ParseResult {
  if (expression.length > 8192) throw new Error("CEL expression exceeds the size limit");
  const environmentKey = `${type}:${optionalOldSelf}`;
  let environment = customResourceEnvironments.get(environmentKey);
  if (environment === undefined) {
    environment = admissionCelEnvironment.clone({ unlistedVariablesAreDyn: false });
    environment.registerVariable("self", type).registerVariable("oldSelf", optionalOldSelf ? `optional<${type}>` : type);
    customResourceEnvironments.set(environmentKey, environment);
  }
  const key = environmentKey + "\0" + expression;
  let parsed = customResourceExpressions.get(key);
  if (parsed === undefined) {
    parsed = environment.parse(expression);
    useKubernetesRegex(parsed.ast);
    useKubernetesStrings(parsed.ast);
    parsed = validateKubernetesLiterals(parsed, environment);
    customResourceExpressions.set(key, parsed);
    if (customResourceExpressions.size > 512) {
      const oldest = customResourceExpressions.keys().next().value;
      if (oldest !== undefined) customResourceExpressions.delete(oldest);
    }
  }
  return parsed;
}

export function parseAdmissionCondition(expression: string): ParseResult {
  if (expression.length > 8_192) throw new Error("CEL match condition exceeds the expression size limit");
  let parsed = admissionCelExpressions.get(expression);
  if (parsed === undefined) {
    parsed = admissionCelEnvironment.parse(expression);
    useKubernetesRegex(parsed.ast);
    useKubernetesStrings(parsed.ast);
    parsed = validateKubernetesLiterals(parsed, admissionCelEnvironment);
    admissionCelExpressions.set(expression, parsed);
    if (admissionCelExpressions.size > 512) {
      const oldest = admissionCelExpressions.keys().next().value;
      if (oldest !== undefined) admissionCelExpressions.delete(oldest);
    }
  } else {
    admissionCelExpressions.delete(expression);
    admissionCelExpressions.set(expression, parsed);
  }
  return parsed;
}

export function evaluateAdmissionCondition(expression: string, context: Record<string, unknown>): boolean {
  const parsed = parseAdmissionCondition(expression);
  const result: unknown = parsed(context);
  if (typeof result !== "boolean") throw new Error("CEL match condition must evaluate to a boolean");
  return result;
}

function celJsonValue(value: unknown): unknown {
  if (typeof value === "number" && Number.isSafeInteger(value)) return BigInt(value);
  if (Array.isArray(value)) return value.map(celJsonValue);
  if (typeof value === "object" && value !== null) {
    return Object.fromEntries(Object.entries(value).map(([key, entry]) => [key, celJsonValue(entry)]));
  }
  return value;
}

export function evaluatePolicyExpression(expression: string, context: Record<string, unknown>): unknown {
  const projected = { ...context };
  for (const key of ["object", "oldObject", "params", "namespaceObject", "request"]) {
    if (Object.hasOwn(context, key)) projected[key] = celJsonValue(context[key]);
  }
  return parseAdmissionCondition(expression)(projected);
}

export function policyResultToJson(value: unknown): unknown {
  if (typeof value === "bigint") {
    const number = Number(value);
    if (!Number.isSafeInteger(number)) throw new Error("CEL integer exceeds the JSON safe integer range");
    return number;
  }
  if (Array.isArray(value)) return value.map(policyResultToJson);
  if (typeof value === "object" && value !== null) {
    return Object.fromEntries(Object.entries(value).map(([key, entry]) => [key, policyResultToJson(entry)]));
  }
  return value;
}

export function checkAdmissionPolicyExpression(expression: string): { valid: boolean; type?: string; error?: Error } {
  const result = parseAdmissionCondition(expression).check();
  return {
    valid: result.valid,
    ...(result.type === undefined ? {} : { type: result.type }),
    ...(result.error === undefined ? {} : { error: result.error }),
  };
}
