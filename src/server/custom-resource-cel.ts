import { isDeepStrictEqual } from "node:util";
import type { ASTNode, ParseResult } from "@marcbachmann/cel-js";
import { invalid } from "../api/errors.js";
import type { ResourceDefinition } from "../api/resources.js";
import { parseFormatDate, parseFormatDateTime, parseFormatDuration } from "../api/string-formats.js";
import { isRecord, type KubernetesObject, type StatusCause } from "../api/types.js";
import { customResourceCELEnvironment, parseCustomResourceCondition } from "./admission-cel.js";
import { CelCostBudget, celCostBudget, CelCostError, shareCelBudget } from "./kubernetes-cel-cost.js";
import { parseKubernetesExpression } from "./kubernetes-cel-expression.js";
import { durationFromNanoseconds } from "./kubernetes-time-cel.js";
import { markCelHiddenFields, markCelList } from "./kubernetes-values-cel.js";

type Schema = Record<string, unknown>;
const reasons = new Set(["FieldValueInvalid", "FieldValueForbidden", "FieldValueRequired", "FieldValueDuplicate"]);
const reserved = new Set(["true", "false", "null", "in", "as", "break", "const", "continue", "else", "for", "function", "if", "import", "let", "loop", "package", "namespace", "return", "var", "void", "while"]);

function escapeProperty(name: string): string | undefined {
  if (!/^[a-zA-Z_][a-zA-Z0-9_./-]*$/.test(name)) return undefined;
  if (reserved.has(name)) return `__${name}__`;
  return name.replace(/__|[./-]/g, (part) => ({ "__": "__underscores__", ".": "__dot__", "-": "__dash__", "/": "__slash__" })[part] ?? part);
}

function celType(schema: Schema): string {
  if (schema["x-kubernetes-int-or-string"] === true) return "dyn";
  switch (schema.type) {
    case "integer": return "int";
    case "number": return "double";
    case "boolean": return "bool";
    case "string":
      if (schema.format === "byte") return "bytes";
      if (schema.format === "duration") return "google.protobuf.Duration";
      if (schema.format === "date" || schema.format === "date-time") return "google.protobuf.Timestamp";
      return "string";
    case "array": return "list<dyn>";
    case "object": return "map<string, dyn>";
    default: return "dyn";
  }
}

/**
 * The fields that rules can use. Resources, including embedded ones, always expose their type, name and generateName,
 * and no other metadata unless an embedded resource's schema describes all of these fields.
 */
function exposedProperties(schema: Schema, root: boolean): Schema {
  const properties = isRecord(schema.properties) ? schema.properties : {};
  if (!root && schema["x-kubernetes-embedded-resource"] !== true) return properties;
  const type = (value: unknown): unknown => isRecord(value) ? value.type : undefined;
  const metadata = isRecord(properties.metadata) && isRecord(properties.metadata.properties) ? properties.metadata.properties : {};
  if (type(properties.kind) === "string" && type(properties.apiVersion) === "string" && type(properties.metadata) === "object" &&
    type(metadata.name) === "string" && type(metadata.generateName) === "string") return properties;
  const text = { type: "string" };
  return { ...properties, apiVersion: text, kind: text, metadata: { type: "object", properties: { name: text, generateName: text } } };
}

const schemaCheckers = new WeakMap<Schema, Map<boolean, ReturnType<typeof customResourceCELEnvironment>>>();

function schemaExpression(schema: Schema, expression: string, optional: boolean, root: boolean): ParseResult {
  let variants = schemaCheckers.get(schema);
  if (variants === undefined) { variants = new Map(); schemaCheckers.set(schema, variants); }
  let environment = variants.get(optional);
  if (environment === undefined) {
    environment = customResourceCELEnvironment();
    let next = 0;
    // Rules cannot use values whose schema has no type, nor the lists and maps that contain them.
    const typeOf = (node: Schema, depth: number): string | undefined => {
      if (depth > 64 || next > 2000 || node["x-kubernetes-int-or-string"] === true) return "dyn";
      const listOrMap = (child: unknown, wrap: (type: string) => string): string | undefined => {
        const type = isRecord(child) ? typeOf(child, depth + 1) : undefined;
        return type === undefined ? undefined : wrap(type);
      };
      if (node.type === "array") return listOrMap(node.items, (type) => `list<${type}>`);
      if (node.type !== "object") return typeof node.type === "string" ? celType(node) : undefined;
      if (isRecord(node.additionalProperties)) return listOrMap(node.additionalProperties, (type) => `map<string, ${type}>`);
      const properties = exposedProperties(node, root && depth === 0);
      const fields: Record<string, string> = {};
      for (const [name, child] of Object.entries(properties)) {
        const escaped = escapeProperty(name), type = escaped !== undefined && isRecord(child) ? typeOf(child, depth + 1) : undefined;
        if (escaped === undefined || type === undefined) continue;
        fields[escaped] = type;
        // Fields with a reserved name can be selected with and without escaping them.
        if (reserved.has(name)) fields[name] = type;
      }
      const name = `CRDSchemaType${++next}`;
      environment!.registerType(name, { fields });
      // This environment only checks types. Rules are evaluated on plain maps.
      environment!.registerOperator(`${name} == ${name}`, () => false).registerOperator(`${name} == null`, () => false);
      return name;
    };
    const type = typeOf(schema, 0) ?? "dyn";
    environment.registerVariable("self", type).registerVariable("oldSelf", optional ? `optional<${type}>` : type);
    variants.set(optional, environment);
  }
  if (expression.length > 8192) throw new Error("CEL expression exceeds the size limit");
  return parseKubernetesExpression(environment, expression);
}

function usesOldSelf(node: ASTNode): boolean {
  if (node.op === "id" && node.args === "oldSelf") return true;
  const visit = (value: unknown): boolean => {
    if (Array.isArray(value)) return value.some(visit);
    return typeof value === "object" && value !== null && "op" in value && "args" in value && usesOldSelf(value as ASTNode);
  };
  return visit(node.args);
}

function fieldPath(schema: Schema, path: string): string | undefined {
  let current = schema;
  let remaining = path;
  let result = "";
  while (remaining !== "") {
    const match = /^(?:\.([^.[\]]+)|\['((?:[^'\\]|\\.)*)'\])/.exec(remaining);
    if (match === null) return undefined;
    const name = (match[1] ?? match[2] ?? "").replace(/\\(['\\])/g, "$1");
    if (isRecord(current.properties) && isRecord(current.properties[name])) {
      current = current.properties[name];
      result += (result === "" ? "" : ".") + name;
    } else if (isRecord(current.additionalProperties)) {
      current = current.additionalProperties;
      result += `[${JSON.stringify(name)}]`;
    } else return undefined;
    remaining = remaining.slice(match[0].length);
  }
  return result === "" ? undefined : result;
}

function children(schema: Schema): Array<[string, Schema, boolean]> {
  const result: Array<[string, Schema, boolean]> = [];
  if (isRecord(schema.properties)) {
    for (const [name, child] of Object.entries(schema.properties)) if (isRecord(child)) result.push([`.properties.${name}`, child, true]);
  }
  if (isRecord(schema.items)) result.push([".items", schema.items, schema["x-kubernetes-list-type"] === "map"]);
  if (isRecord(schema.additionalProperties)) result.push([".additionalProperties", schema.additionalProperties, true]);
  if (Array.isArray(schema.allOf)) schema.allOf.forEach((child: unknown, index: number) => {
    if (isRecord(child)) result.push([`.allOf[${index}]`, child, true]);
  });
  return result;
}

const schemasWithRules = new WeakMap<Schema, boolean>();

function hasRules(schema: Schema): boolean {
  let result = schemasWithRules.get(schema);
  if (result === undefined) {
    result = (Array.isArray(schema["x-kubernetes-validations"]) && schema["x-kubernetes-validations"].length > 0) ||
      children(schema).some(([, child]) => hasRules(child));
    schemasWithRules.set(schema, result);
  }
  return result;
}

export function validateCustomResourceCELSchema(definition: KubernetesObject): void {
  if (!Array.isArray(definition.spec?.versions)) return;
  const causes: StatusCause[] = [];
  const visit = (schema: Schema, path: string, correlatable: boolean, root = false): void => {
    const rules = schema["x-kubernetes-validations"];
    const add = (field: string, message: string): void => { causes.push({ reason: "FieldValueInvalid", field, message }); };
    if (rules !== undefined && !Array.isArray(rules)) add(path + ".x-kubernetes-validations", "must be an array");
    if (Array.isArray(rules)) rules.forEach((rule: unknown, index: number) => {
      const prefix = `${path}.x-kubernetes-validations[${index}]`;
      if (!isRecord(rule)) { add(prefix, "must be an object"); return; }
      if (typeof rule.rule !== "string" || rule.rule.trim() === "") { add(prefix + ".rule", "rule is required"); return; }
      if (rule.message !== undefined && (typeof rule.message !== "string" || rule.message.trim() === "" || /[\r\n]/.test(rule.message))) {
        add(prefix + ".message", "must be a non-empty single line");
      } else if (/[\r\n]/.test(rule.rule.trim()) && rule.message === undefined) add(prefix + ".message", "message is required for multiline rules");
      if (rule.reason !== undefined && (typeof rule.reason !== "string" || !reasons.has(rule.reason))) add(prefix + ".reason", "unsupported reason");
      if (rule.fieldPath !== undefined && (typeof rule.fieldPath !== "string" || fieldPath(schema, rule.fieldPath) === undefined)) {
        add(prefix + ".fieldPath", "must be a valid path within the schema");
      }
      if (rule.optionalOldSelf !== undefined && typeof rule.optionalOldSelf !== "boolean") add(prefix + ".optionalOldSelf", "must be a boolean");
      const optional = rule.optionalOldSelf === true;
      try {
        const expression = parseCustomResourceCondition(rule.rule, celType(schema), optional);
        const checked = schemaExpression(schema, rule.rule, optional, root).check();
        if (!checked.valid || checked.type !== "bool") add(prefix + ".rule", checked.error?.message ?? "rule must evaluate to a boolean");
        const transition = usesOldSelf(expression.ast);
        if (transition && !correlatable) add(prefix + ".rule", "oldSelf cannot be used in an uncorrelatable portion of the schema");
        if (!transition && rule.optionalOldSelf !== undefined) add(prefix + ".optionalOldSelf", "may only be set when oldSelf is used");
        if (rule.messageExpression !== undefined) {
          if (typeof rule.messageExpression !== "string" || rule.messageExpression.trim() === "") add(prefix + ".messageExpression", "must be a non-empty expression");
          else {
            const message = schemaExpression(schema, rule.messageExpression, optional, root).check();
            if (!message.valid || message.type !== "string") add(prefix + ".messageExpression", message.error?.message ?? "messageExpression must evaluate to a string");
          }
        }
      } catch (error) { add(prefix + ".rule", error instanceof Error ? error.message : "invalid expression"); }
    });
    for (const [suffix, child, correlated] of children(schema)) visit(child, path + suffix, correlatable && correlated);
  };
  definition.spec.versions.forEach((version: unknown, index: number) => {
    if (!isRecord(version) || !isRecord(version.schema) || !isRecord(version.schema.openAPIV3Schema)) return;
    visit(version.schema.openAPIV3Schema, `spec.versions[${index}].schema.openAPIV3Schema`, true, true);
  });
  if (causes.length > 0) throw invalid(definition.kind, definition.metadata.name, causes);
}

function project(value: unknown, schema: Schema, root = false): unknown {
  if (value === null || value === undefined) return value;
  if (typeof value === "number" && (schema.type === "integer" || schema["x-kubernetes-int-or-string"] === true)) return BigInt(value);
  if (typeof value === "string" && schema.type === "string") {
    if (schema.format === "byte") return Buffer.from(value, "base64");
    if (schema.format === "date" || schema.format === "date-time" || schema.format === "duration") {
      const duration = schema.format === "duration" ? parseFormatDuration(value) : undefined;
      const converted = schema.format === "date" ? parseFormatDate(value)
        : schema.format === "date-time" ? parseFormatDateTime(value)
        : duration === undefined ? undefined : durationFromNanoseconds(duration);
      if (converted === undefined) throw new Error(`invalid ${schema.format} ${JSON.stringify(value)}`);
      return converted;
    }
  }
  if (Array.isArray(value) && isRecord(schema.items)) {
    const list = value.map((item: unknown) => project(item, schema.items as Schema)), listType = schema["x-kubernetes-list-type"];
    if (listType === "set") return markCelList(list, { type: "set" });
    const keys = schema["x-kubernetes-list-map-keys"];
    return listType !== "map" || !Array.isArray(keys) ? list
      : markCelList(list, { type: "map", keys: keys.map((key) => escapeProperty(String(key)) ?? String(key)) });
  }
  if (isRecord(value)) {
    const result: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
    if (isRecord(schema.additionalProperties)) {
      for (const [key, entry] of Object.entries(value)) result[key] = project(entry, schema.additionalProperties);
      return result;
    }
    const properties = exposedProperties(schema, root), hidden: Record<string, unknown> = {};
    for (const [name, entry] of Object.entries(value)) {
      const key = escapeProperty(name), child = Object.hasOwn(properties, name) ? properties[name] : undefined;
      if (key === undefined || !isRecord(child) || (child.type === undefined && child["x-kubernetes-int-or-string"] !== true)) {
        if (entry !== undefined) hidden[name] = entry;
      } else if (entry !== undefined && entry !== null) {
        result[key] = project(entry, child);
        if (reserved.has(name)) Object.defineProperty(result, name, { value: result[key], enumerable: false });
      }
    }
    markCelHiddenFields(result, hidden);
    return result;
  }
  return value;
}

function evaluate(expression: ParseResult, self: unknown, old: unknown, type: string, optional: boolean, budget: CelCostBudget): unknown {
  const context: Record<string, unknown> = shareCelBudget({ self }, budget);
  if (optional) {
    context.oldSelf = old === undefined || old === null
      ? parseCustomResourceCondition("optional.none()", type, true)({})
      : parseCustomResourceCondition("optional.of(self)", type, true)({ self: old });
  } else if (old !== undefined && old !== null) context.oldSelf = old;
  const result: unknown = expression(context);
  if (result instanceof Promise) throw new Error("asynchronous functions are unavailable in custom resource validation");
  return result;
}

/** Checks the rules of a custom resource. They share a budget, and no other rule runs once it is spent. */
export function validateCustomResourceCEL(resource: ResourceDefinition, value: KubernetesObject, old?: KubernetesObject,
  budget = new CelCostBudget(celCostBudget)): void {
  if (resource.customResourceDefinition === undefined || resource.openApiSchema === undefined || !hasRules(resource.openApiSchema)) return;
  const causes: StatusCause[] = [];
  let visited = 0;
  const visit = (schema: Schema, current: unknown, previous: unknown, path: string, root = false): void => {
    if (current === undefined || current === null) return;
    if (++visited > 100_000) throw invalid(resource.kind, value.metadata.name, [{ reason: "FieldValueInvalid", field: path, message: "validation cost limit exceeded" }]);
    const rules = schema["x-kubernetes-validations"];
    let values: { self: unknown; oldSelf: unknown } | undefined;
    if (Array.isArray(rules)) for (const rule of rules) {
      if (!isRecord(rule) || typeof rule.rule !== "string") continue;
      const type = celType(schema);
      const optional = rule.optionalOldSelf === true;
      try {
        const expression = parseCustomResourceCondition(rule.rule, type, optional);
        const transition = usesOldSelf(expression.ast);
        if (transition && (previous === undefined || previous === null) && !optional) continue;
        const { self, oldSelf } = values ??= { self: project(current, schema, root), oldSelf: project(previous, schema, root) };
        const result = evaluate(expression, self, oldSelf, type, optional, budget);
        if (result === true) continue;
        if (result !== false) throw new Error("rule did not evaluate to a boolean");
        if (!transition && previous !== undefined && isDeepStrictEqual(current, previous)) continue;
        let message = typeof rule.message === "string" && rule.message.trim() !== "" ? rule.message.trim() : `failed rule: ${rule.rule}`;
        if (typeof rule.messageExpression === "string") {
          try {
            const expression = parseCustomResourceCondition(rule.messageExpression, type, optional);
            const dynamic = evaluate(expression, self, oldSelf, type, optional, budget);
            if (typeof dynamic === "string" && dynamic.trim() !== "" && !/[\r\n]/.test(dynamic)) message = dynamic.trim();
          } catch (error) {
            // Use the configured message when the expression cannot produce one.
            if (error instanceof CelCostError) throw error;
          }
        }
        const relative = typeof rule.fieldPath === "string" ? fieldPath(schema, rule.fieldPath) : undefined;
        const field = relative === undefined ? path : path === "" ? relative : path + "." + relative;
        causes.push({ reason: typeof rule.reason === "string" && reasons.has(rule.reason) ? rule.reason : "FieldValueInvalid", field, message });
      } catch (error) {
        if (error instanceof CelCostError) {
          causes.push({ reason: "FieldValueInvalid", field: path, message: error.budgetExhausted ? error.message
            : `'${error.message}': no further validation rules will be run due to call cost exceeds limit for rule: ${rule.rule}` });
          throw invalid(resource.kind, value.metadata.name, causes);
        }
        causes.push({ reason: "FieldValueInvalid", field: path, message: (error instanceof Error ? error.message : String(error)) + ` evaluating rule: ${rule.rule}` });
      }
    }
    if (isRecord(current)) {
      const prior = isRecord(previous) ? previous : {};
      if (isRecord(schema.properties)) for (const [key, child] of Object.entries(schema.properties)) {
        if (isRecord(child) && hasRules(child)) visit(child, current[key], prior[key], path === "" ? key : path + "." + key);
      }
      if (isRecord(schema.additionalProperties) && hasRules(schema.additionalProperties)) for (const [key, entry] of Object.entries(current)) {
        visit(schema.additionalProperties, entry, prior[key], `${path}[${JSON.stringify(key)}]`);
      }
    } else if (Array.isArray(current) && isRecord(schema.items) && hasRules(schema.items)) {
      const keys = schema["x-kubernetes-list-type"] === "map" && Array.isArray(schema["x-kubernetes-list-map-keys"])
        ? schema["x-kubernetes-list-map-keys"].filter((key): key is string => typeof key === "string") : [];
      const prior = Array.isArray(previous) ? previous : [];
      const identity = (entry: unknown): string | undefined => isRecord(entry) && keys.length > 0
        ? JSON.stringify(keys.map((key) => entry[key])) : undefined;
      const indexed = new Map<string, unknown>();
      for (const entry of prior) {
        const key = identity(entry);
        if (key !== undefined) indexed.set(key, entry);
      }
      current.forEach((entry: unknown, index: number) => {
        const key = identity(entry);
        const oldEntry = key === undefined ? undefined : indexed.get(key);
        visit(schema.items as Schema, entry, oldEntry, `${path}[${index}]`);
      });
    }
    if (Array.isArray(schema.allOf)) for (const child of schema.allOf) if (isRecord(child)) visit(child, current, previous, path, root);
  };
  visit(resource.openApiSchema, value, old, "", true);
  if (causes.length > 0) throw invalid(resource.kind, value.metadata.name, causes);
}
