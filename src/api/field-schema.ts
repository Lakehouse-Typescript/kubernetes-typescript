import { identityJson } from "./json.js";
import { openApiV3SchemaAtPath } from "./openapi-v3.js";
import { isRawExtensionAtPath, openApiSchemaAtPath, type ResourceDefinition } from "./resources.js";
import { isRecord } from "./types.js";

export type ValueKind = "map" | "scalar" | "list";

const objectMeta = {
  schemaName: "io.k8s.apimachinery.pkg.apis.meta.v1.ObjectMeta", group: "", version: "v1", apiVersion: "v1", kind: "ObjectMeta",
} as unknown as ResourceDefinition;

/** True for path elements that select list items. All others select fields. */
export function isListElement(element: string): boolean {
  return !element.startsWith("f:");
}

/**
 * The merge rules of one field, reached by walking down from the resource's root. They follow the way Kubernetes derives
 * them from OpenAPI: a field without a schema or a type takes any value, and lists are atomic unless they say otherwise.
 * Fields described by additionalProperties share a node, so arbitrary names such as labels do not grow the cache.
 */
export class FieldSchema {
  private readonly schema: Record<string, unknown> | undefined;
  private readonly properties: Record<string, unknown> | undefined;
  private readonly children = new Map<string, FieldSchema>();
  private additional: FieldSchema | undefined;
  private element: FieldSchema | undefined;
  private listKeyDefaults: Map<string, unknown> | undefined;
  /** The only kind of value this field takes, or undefined when it takes all of them. */
  private readonly only: ValueKind | undefined;
  /** The fields that identify an item, or undefined for a set of plain values. */
  private readonly listKeys: string[] | undefined;
  readonly atomicMap: boolean;
  readonly atomicList: boolean;

  private constructor(private readonly resource: ResourceDefinition, private readonly path: string[]) {
    const schema = this.schema = openApiSchemaAtPath(resource, path);
    this.properties = isRecord(schema?.properties) ? schema.properties : undefined;
    const type = schema?.type, raw = path.length > 0 && isRawExtensionAtPath(resource, path);
    this.only = raw || type === undefined ? undefined : type === "object" ? "map" : type === "array" ? "list" : "scalar";
    this.atomicMap = raw || path.length > 0 && schema?.["x-kubernetes-map-type"] === "atomic";
    const shape = schema?.["x-kubernetes-list-type"], declared = schema?.["x-kubernetes-list-map-keys"];
    if (typeof shape === "string") {
      this.atomicList = shape !== "map" && shape !== "set";
      if (shape === "map") this.listKeys = Array.isArray(declared) ? declared.filter((key) => typeof key === "string").sort() : [];
    } else {
      this.atomicList = !this.mergesList;
      if (this.mergeKey !== undefined) this.listKeys = [this.mergeKey];
    }
  }

  private static readonly builtin = new Map<string, FieldSchema>();
  private static readonly custom = new WeakMap<object, FieldSchema>();

  static of(resource: ResourceDefinition): FieldSchema {
    if (resource.openApiSchema !== undefined) {
      let root = FieldSchema.custom.get(resource.openApiSchema);
      if (root === undefined) FieldSchema.custom.set(resource.openApiSchema, root = new FieldSchema(resource, []));
      return root;
    }
    // Requests may copy a definition, so built-in schemas are found by name instead of by object.
    const key = [resource.schemaVersion ?? "", resource.group, resource.version, resource.schemaName ?? ""].join("/");
    let root = FieldSchema.builtin.get(key);
    if (root === undefined) FieldSchema.builtin.set(key, root = new FieldSchema(resource, []));
    return root;
  }

  field(name: string): FieldSchema {
    // Custom resources do not describe their metadata.
    if (name === "metadata" && this.resource.openApiSchema !== undefined &&
        (this.path.length === 0 || this.schema?.["x-kubernetes-embedded-resource"] === true)) return FieldSchema.of(objectMeta);
    if (this.declares(name)) {
      let child = this.children.get(name);
      if (child === undefined) this.children.set(name, child = new FieldSchema(this.resource, [...this.path, name]));
      return child;
    }
    return this.additional ??= new FieldSchema(this.resource, [...this.path, name]);
  }

  /** True for a field with a name of its own in the schema, and false for an entry of a map. */
  declares(name: string): boolean {
    return this.properties !== undefined && Object.hasOwn(this.properties, name) && isRecord(this.properties[name]);
  }

  get item(): FieldSchema {
    return this.element ??= new FieldSchema(this.resource, [...this.path, "@item"]);
  }

  /** The rules for the value that a path element selects. */
  child(element: string): FieldSchema {
    return isListElement(element) ? this.item : this.field(element.slice(2));
  }

  /** Decides which rules apply to a value. A field that takes any value treats null as a map. */
  kindOf(value: unknown): ValueKind {
    if (this.only !== undefined) return this.only;
    if (value === null || value === undefined) return "map";
    return typeof value !== "object" ? "scalar" : Array.isArray(value) ? "list" : "map";
  }

  /** True when a value with fields or items of its own can only be owned as a whole. */
  get ownedWhole(): boolean {
    return this.only === "list" ? this.atomicList : this.only !== "scalar" && this.atomicMap;
  }

  /** True when strategic merge patches merge this list. */
  get mergesList(): boolean {
    const strategy = this.schema?.["x-kubernetes-patch-strategy"];
    return typeof strategy === "string" && strategy.split(",").some((entry) => entry.trim() === "merge");
  }

  get mergeKey(): string | undefined {
    const key = this.schema?.["x-kubernetes-patch-merge-key"];
    return typeof key === "string" ? key : undefined;
  }

  private keyDefault(key: string): unknown {
    this.listKeyDefaults ??= new Map();
    if (!this.listKeyDefaults.has(key)) {
      this.listKeyDefaults.set(key, openApiV3SchemaAtPath(this.resource, [...this.path, "@item", key])?.default);
    }
    return this.listKeyDefaults.get(key);
  }

  /**
   * The path element of a list item, such as k:{"name":"web"} or v:"value". Keys that are missing and have no default are
   * left out, and an item without any key has no path element.
   */
  itemElement(item: unknown): string | undefined {
    const keys = this.listKeys;
    if (keys === undefined) return item === null || item === undefined ? undefined : "v:" + identityJson(item);
    if (!isRecord(item)) return undefined;
    let element = "";
    for (const key of keys) {
      const own = Object.hasOwn(item, key) ? item[key] : undefined;
      const value = own === undefined ? this.keyDefault(key) : own;
      if (value !== undefined) element += (element === "" ? "k:{" : ",") + JSON.stringify(key) + ":" + identityJson(value);
    }
    return element === "" ? undefined : element + "}";
  }

  /** Explains why an item has no path element, in the words of structured-merge-diff. */
  missingKeyProblem(item: unknown): string {
    if (this.listKeys === undefined) return "associative list without keys has an element that's an explicit null";
    if (!isRecord(item)) return `associative list with keys may not have ${item === null ? "a null element" : "non-map elements"}`;
    return `associative list with keys has an element that omits all key fields [${this.listKeys.map((key) => JSON.stringify(key)).join(" ")}] ` +
      "(and doesn't have default values for any key fields)";
  }
}
