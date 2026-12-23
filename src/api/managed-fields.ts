import { copyPlainObject } from "../util/clone.js";
import { ApiError } from "./errors.js";
import { FieldSchema, isListElement } from "./field-schema.js";
import {
  difference, displayPaths, fieldSet, formatFieldSet, includes, intersection, parseFieldSet, union, withNamedFields, type FieldSet,
} from "./field-set.js";
import { canonicalJson } from "./json.js";
import { annotationLimit, canDecodeManagedFields, isManagedFieldsReset } from "./metadata-validation.js";
import type { ResourceDefinition } from "./resources.js";
import { filterStatusApplyMetadata, isResetField } from "./status-strategy.js";
import {
  compareValues, equalValues, fieldsOf, invalidLists, mergeValues, removeFields, unchangedFields, writtenFields, type Change,
} from "./structured-merge.js";
import { isRecord, type KubernetesObject, type ManagedFieldsEntry } from "./types.js";

type RecordValue = Record<string, unknown>;

const lastAppliedAnnotation = "kubectl.kubernetes.io/last-applied-configuration";
/** With more managers from updates than this, the oldest ones are joined. */
const maximumUpdateManagers = 10;

/** Nobody owns these fields. The ones of metadata are fields of every object. */
const unownedFields = new Set(["f:apiVersion", "f:kind", "f:metadata"]);
const unownedMetadata = new Set([
  "f:name", "f:namespace", "f:creationTimestamp", "f:selfLink", "f:uid", "f:clusterName", "f:generation", "f:managedFields",
  "f:resourceVersion",
]);

/** One entry of metadata.managedFields. Its fields are read when they matter and written again only when they change. */
class Manager {
  private known: { fields: FieldSet | undefined } | undefined;

  constructor(readonly entry: ManagedFieldsEntry, private readonly schema: FieldSchema, fields?: { fields: FieldSet | undefined }) {
    this.known = fields;
  }

  get fields(): FieldSet | undefined {
    this.known ??= { fields: parseFieldSet(this.entry.fieldsV1, this.schema) };
    return this.known.fields;
  }

  get empty(): boolean {
    return this.known === undefined ? Object.keys(this.entry.fieldsV1 ?? {}).length === 0 : this.known.fields === undefined;
  }

  /** The manager with the fields that a write left to it. */
  after(change: Change | undefined): Manager {
    if (change === undefined || this.known === undefined && !mayTouch(this.entry.fieldsV1, change)) return this;
    const fields = unchangedFields(this.fields, change);
    if (fields === this.fields) return this;
    return new Manager(fields === undefined ? this.entry : { ...this.entry, fieldsV1: formatFieldSet(fields) }, this.schema, { fields });
  }
}

/** Tells cheaply that a write cannot concern an entry, by the names of the outermost fields. */
function mayTouch(fields: unknown, change: Change): boolean {
  if (!isRecord(fields) || change.added || change.modified || change.removed) return true;
  for (const [element, child] of change.children ?? []) {
    if (isListElement(element) || Object.hasOwn(fields, element) && mayTouch(fields[element], child)) return true;
  }
  return false;
}

/** An apply of one manager replaces its previous one, whatever version it used. */
function managerIdentity(entry: ManagedFieldsEntry): string {
  return JSON.stringify([entry.manager ?? "", entry.operation, entry.operation === "Apply" ? "" : entry.apiVersion ?? "", entry.subresource ?? ""]);
}

/** Tells whether a set of fields is written the way this server writes it. Clients can store anything in managedFields. */
function isWellFormed(fields: unknown): boolean {
  if (!isRecord(fields)) return false;
  const elements = Object.keys(fields);
  if (elements.length === 1 && elements[0] === ".") return false;
  return elements.every((element) => element === "." ? isRecord(fields[element]) && Object.keys(fields[element]).length === 0
    : /^[fkvi]:/.test(element) && isWellFormed(fields[element]));
}

function readManagers(entries: readonly ManagedFieldsEntry[], schema: FieldSchema): Map<string, Manager> {
  return new Map(entries.map((entry) => {
    if (isWellFormed(entry.fieldsV1)) return [managerIdentity(entry), new Manager(entry, schema)];
    const fields = parseFieldSet(entry.fieldsV1, schema);
    return [managerIdentity(entry), new Manager(fields === undefined ? entry : { ...entry, fieldsV1: formatFieldSet(fields) }, schema, { fields })];
  }));
}

function newManager(
  manager: string, operation: "Apply" | "Update", resource: ResourceDefinition, subresource: string | undefined, time: string | undefined,
  fields: FieldSet, schema: FieldSchema,
): Manager {
  return new Manager({
    manager, operation, apiVersion: resource.apiVersion, ...(time === undefined ? {} : { time }), fieldsType: "FieldsV1",
    fieldsV1: formatFieldSet(fields), ...(subresource === undefined ? {} : { subresource }),
  }, schema, { fields });
}

function currentTime(): string {
  return new Date().toISOString().replace(/\.\d+Z$/, "Z");
}

function seconds(entry: ManagedFieldsEntry): number {
  return entry.time === undefined ? 0 : Math.floor(Date.parse(entry.time) / 1000) || 0;
}

function compareText(left = "", right = ""): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

function writeManagers(object: KubernetesObject, managers: ReadonlyMap<string, Manager>): void {
  const entries = [...managers.values()].filter((manager) => !manager.empty).map(({ entry }) => entry);
  entries.sort((left, right) => compareText(left.operation, right.operation) || seconds(left) - seconds(right) ||
    compareText(left.manager, right.manager) || compareText(left.apiVersion, right.apiVersion) ||
    compareText(left.subresource, right.subresource));
  if (entries.length > 0) object.metadata.managedFields = entries;
  else delete object.metadata.managedFields;
}

function withoutUnownedFields(set: FieldSet | undefined): FieldSet | undefined {
  if (set?.children === undefined) return set;
  const children = new Map(set.children);
  for (const element of unownedFields) {
    const fields = children.get(element)?.children;
    children.delete(element);
    if (element !== "f:metadata" || fields === undefined) continue;
    const metadata = fieldSet(false, new Map([...fields].filter(([name]) => !unownedMetadata.has(name))));
    if (metadata !== undefined) children.set(element, metadata);
  }
  return fieldSet(false, children);
}

/** The part of an object that a request can own: everything but the managed fields and what the request's strategy resets. */
function ownedPart(object: KubernetesObject | undefined, resource: ResourceDefinition, subresource: string | undefined): RecordValue {
  const part: RecordValue = {};
  for (const [name, value] of Object.entries(object ?? {})) {
    if (isResetField(resource, subresource, [name])) continue;
    if (!isRecord(value) || name === "spec") { part[name] = value; continue; }
    part[name] = Object.fromEntries(Object.entries(value).filter(([field]) =>
      !(name === "metadata" && field === "managedFields") && !isResetField(resource, subresource, [name, field])));
  }
  return part;
}

/** Removes what the request's strategy resets. Entries of old versions may still claim such fields. */
function withoutResetFields(set: FieldSet | undefined, resource: ResourceDefinition, subresource: string | undefined): FieldSet | undefined {
  const filter = (fields: FieldSet, path: string[]): FieldSet | undefined => {
    if (path.length > 0 && isResetField(resource, subresource, path)) return undefined;
    if (path.length === 2 || fields.children === undefined) return fields;
    const children = new Map<string, FieldSet>();
    for (const [element, child] of fields.children) {
      const kept = filter(child, [...path, element.slice(2)]);
      if (kept !== undefined) children.set(element, kept);
    }
    return fieldSet(fields.member, children);
  };
  return set === undefined ? undefined : filter(set, []);
}

/** Joins the oldest updates with others of the same version, so that clients with changing names cannot grow an object forever. */
function capUpdateManagers(managers: Map<string, Manager>, schema: FieldSchema): void {
  const updates = [...managers].filter(([, manager]) => manager.entry.operation === "Update" && !manager.empty);
  let excess = updates.length - maximumUpdateManagers;
  if (excess <= 0) return;
  updates.sort(([leftKey, left], [rightKey, right]) => seconds(left.entry) - seconds(right.entry) || compareText(leftKey, rightKey));
  const first = new Map<string, string>();
  for (const [key, { entry, fields }] of updates) {
    if (excess === 0) return;
    const version = entry.apiVersion ?? "", known = first.get(version);
    if (known === undefined) { first.set(version, key); continue; }
    const bucket: ManagedFieldsEntry = { manager: "ancient-changes", operation: "Update", apiVersion: version, fieldsType: "FieldsV1" };
    const bucketKey = managerIdentity(bucket);
    let joined = managers.get(bucketKey)?.fields;
    if (joined === undefined) {
      joined = managers.get(known)?.fields;
      managers.delete(known);
    }
    joined = union(fields, joined)!;
    managers.delete(key);
    managers.set(bucketKey, new Manager(
      { ...bucket, ...(entry.time === undefined ? {} : { time: entry.time }), fieldsV1: formatFieldSet(joined) }, schema, { fields: joined }));
    excess--;
  }
}

/** Gives the fields that a write changed to its manager and takes them from all others. */
function recordUpdate(
  managers: Map<string, Manager>, change: Change | undefined, resource: ResourceDefinition, manager: string, subresource: string | undefined,
  schema: FieldSchema,
): void {
  if (change === undefined) return;
  for (const [key, known] of managers) managers.set(key, known.after(change));
  const written = withoutUnownedFields(writtenFields(change));
  if (written === undefined) return;
  const key = managerIdentity({ manager, operation: "Update", apiVersion: resource.apiVersion, ...(subresource === undefined ? {} : { subresource }) });
  const known = withoutResetFields(managers.get(key)?.fields, resource, subresource);
  managers.set(key, newManager(manager, "Update", resource, subresource, currentTime(), union(known, written)!, schema));
}

/** Records in the updated object which of its fields the manager owns after a create, an update or a patch. */
export function trackUpdateManagedFields(
  current: KubernetesObject | undefined,
  updated: KubernetesObject,
  resource: ResourceDefinition,
  manager: string,
  subresource?: string,
): void {
  const requested = updated.metadata.managedFields, live = current?.metadata.managedFields ?? [];
  const entries = subresource !== undefined ? live : isManagedFieldsReset(requested) ? []
    : canDecodeManagedFields(requested) ? requested : live;
  // An object that nobody tracks, such as one that a controller created, stays that way until the first apply.
  if (entries.length === 0 && current !== undefined) {
    delete updated.metadata.managedFields;
    return;
  }
  const schema = FieldSchema.of(resource);
  const change = compareValues(ownedPart(current, resource, subresource), ownedPart(updated, resource, subresource), schema);
  if (change === undefined && live.length <= maximumUpdateManagers && (entries === live || equalValues(entries, live))) {
    updated.metadata.managedFields = [...live];
    return;
  }
  const managers = readManagers(entries, schema);
  recordUpdate(managers, change, resource, manager, subresource, schema);
  capUpdateManagers(managers, schema);
  writeManagers(updated, managers);
}

/** The fields of an applied configuration. Its lists must not repeat an item or have one without any key. */
function configurationFields(value: unknown, schema: FieldSchema, resource: ResourceDefinition): FieldSet | undefined {
  return fieldsOf(value, schema, () => {
    const metadata = isRecord(value) && isRecord(value.metadata) ? value.metadata as { namespace?: string; name?: string } : {};
    const problems = invalidLists(value, schema);
    throw new ApiError("BadRequest", `failed to create typed patch object (${metadata.namespace ?? ""}/${metadata.name ?? ""}; ` +
      `${resource.group}/${resource.version}, Kind=${resource.kind}): ` + (problems.length === 1 ? problems[0]! : ["errors:", ...problems].join("\n  ")));
  });
}

/** Merges an applied value into the current one by the schema's list and map types. */
export function mergeAppliedValue(current: unknown, applied: unknown, resource: ResourceDefinition): unknown {
  const schema = FieldSchema.of(resource);
  configurationFields(applied, schema, resource);
  if (!isRecord(applied) || !isRecord(applied.metadata)) return mergeValues(current, applied, schema);
  // The managed fields stay as they are, whatever the configuration says.
  const { managedFields: _ignored, ...metadata } = applied.metadata;
  return mergeValues(current, { ...applied, metadata }, schema);
}

function cleanApplyManifest(value: KubernetesObject, resource: ResourceDefinition, subresource?: string): RecordValue {
  const manifest = { ...value } as unknown as RecordValue;
  const metadata = isRecord(manifest.metadata) ? { ...manifest.metadata } : {};
  for (const field of ["uid", "resourceVersion", "generation", "creationTimestamp", "deletionTimestamp", "deletionGracePeriodSeconds", "managedFields"]) {
    delete metadata[field];
  }
  manifest.metadata = metadata;
  if (subresource === undefined && resource.subresources?.includes("status")) delete manifest.status;
  if (subresource === "status") {
    filterStatusApplyMetadata(resource, metadata);
    for (const field of Object.keys(manifest)) if (field !== "apiVersion" && field !== "kind" && field !== "metadata" && field !== "status") delete manifest[field];
  }
  if (subresource === "approval" && resource.group === "certificates.k8s.io" && resource.kind === "CertificateSigningRequest") {
    for (const field of Object.keys(manifest)) if (!["apiVersion", "kind", "metadata", "status"].includes(field)) delete manifest[field];
    if (isRecord(manifest.status)) manifest.status = Object.hasOwn(manifest.status, "conditions") ? { conditions: manifest.status.conditions } : {};
  }
  return manifest;
}

/**
 * Finds what a manager applied before and leaves out now, unless somebody else owns it.
 * Fields that nobody ever owned stay, except below a list item or a map that goes away.
 */
function droppedFields(merged: unknown, previous: FieldSet | undefined, owned: FieldSet | undefined, schema: FieldSchema): FieldSet | undefined {
  if (previous === undefined || includes(owned, previous)) return undefined;
  const last = withNamedFields(previous, schema)!, all = withNamedFields(fieldsOf(merged, schema), schema);
  const remaining = (removed: FieldSet | undefined): FieldSet | undefined =>
    withNamedFields(fieldsOf(withoutFields(merged, removed, schema, null), schema), schema);
  const kept = union(remaining(last), withNamedFields(owned, schema));
  return intersection(difference(all, remaining(difference(all, kept))), last);
}

function withoutFields(object: unknown, removed: FieldSet | undefined, schema: FieldSchema, empty: null | undefined): unknown {
  return removed === undefined ? object : removeFields(object, removed, schema, empty) ?? {};
}

function applyConflict(conflicts: ReadonlyMap<string, FieldSet>, managers: ReadonlyMap<string, Manager>): ApiError {
  const owners = [...conflicts].sort(([left], [right]) => compareText(left, right)).map(([key, fields]) => {
    const { entry } = managers.get(key)!;
    return {
      name: JSON.stringify(entry.manager ?? "") + (entry.subresource ? ` with subresource ${JSON.stringify(entry.subresource)}` : "") +
        (entry.operation === "Update" ? ` using ${entry.apiVersion ?? ""}` : ""),
      paths: displayPaths(fields),
    };
  });
  const causes = owners.flatMap(({ name, paths }) =>
    paths.map((field) => ({ reason: "FieldManagerConflict", message: "conflict with " + name, field })));
  return new ApiError("Conflict", causes.length === 1
    ? `Apply failed with 1 conflict: ${causes[0]!.message}: ${causes[0]!.field}`
    : `Apply failed with ${causes.length} conflicts: ` +
      owners.map(({ name, paths }) => [`conflicts with ${name}:`, ...paths.map((path) => "- " + path)].join("\n")).join("\n"),
  { causes });
}

function lastAppliedConfiguration(object: unknown): string | undefined {
  const metadata = isRecord(object) ? object.metadata : undefined;
  const annotations = isRecord(metadata) ? metadata.annotations : undefined;
  const value = isRecord(annotations) && Object.hasOwn(annotations, lastAppliedAnnotation) ? annotations[lastAppliedAnnotation] : undefined;
  return typeof value === "string" && value !== "" ? value : undefined;
}

/** The fields that kubectl set with its last client-side apply and that still have that value. */
function clientSideAppliedFields(live: RecordValue, resource: ResourceDefinition, schema: FieldSchema): FieldSet | undefined {
  const source = lastAppliedConfiguration(live);
  if (source === undefined) return undefined;
  try {
    const applied: unknown = JSON.parse(source);
    if (!isRecord(applied) || applied.apiVersion !== resource.apiVersion) return undefined;
    const fields = fieldsOf(applied, schema, () => { throw new Error("client-side apply accepted a list that cannot be merged"); });
    return unchangedFields(fields, compareValues(applied, live, schema));
  } catch {
    return undefined;
  }
}

/** Keeps the annotation of client-side apply in step, so that users can still go back to it. */
function updateLastApplied(merged: RecordValue, manifest: RecordValue): void {
  if (lastAppliedConfiguration(merged) === undefined) return;
  const metadata = isRecord(manifest.metadata) ? { ...manifest.metadata } : {};
  if (isRecord(metadata.annotations)) {
    const { [lastAppliedAnnotation]: _previous, ...annotations } = metadata.annotations;
    metadata.annotations = annotations;
  }
  const annotations = (merged.metadata as RecordValue).annotations as RecordValue;
  annotations[lastAppliedAnnotation] = canonicalJson({ ...manifest, metadata }) + "\n";
  const bytes = Object.entries(annotations).reduce((total, [key, value]) => total + Buffer.byteLength(key) + Buffer.byteLength(String(value)), 0);
  if (bytes > annotationLimit) delete annotations[lastAppliedAnnotation];
}

export function applyServerSideApply(
  current: KubernetesObject | undefined,
  manifestValue: unknown,
  resource: ResourceDefinition,
  fieldManager: string,
  force: boolean,
  subresource?: string,
): KubernetesObject {
  if (!isRecord(manifestValue)) throw new ApiError("BadRequest", "server-side apply body must be an object");
  if (isRecord(manifestValue.metadata) && Object.hasOwn(manifestValue.metadata, "managedFields")) {
    throw new ApiError("BadRequest", "metadata.managedFields cannot be set in a server-side apply request");
  }
  if (manifestValue.apiVersion !== resource.apiVersion || manifestValue.kind !== resource.kind) {
    throw new ApiError("BadRequest", "server-side apply apiVersion and kind must match the request resource");
  }
  const schema = FieldSchema.of(resource);
  const manifest = cleanApplyManifest(manifestValue as unknown as KubernetesObject, resource, subresource);
  const { managedFields, ...liveMetadata } = current?.metadata ?? {};
  const live: RecordValue = current === undefined ? {} : { ...current, metadata: liveMetadata };
  const livePart = ownedPart(current, resource, subresource);
  const managers = readManagers(managedFields ?? [], schema);
  if (managers.size === 0 && current !== undefined) {
    // Somebody set these fields before anybody was tracked, so changing them is a conflict too.
    recordUpdate(managers, compareValues({}, livePart, schema), resource, "before-first-apply", subresource, schema);
  }

  const applied = configurationFields(ownedPart(manifest as unknown as KubernetesObject, resource, subresource), schema, resource);
  const identity = managerIdentity({ manager: fieldManager, operation: "Apply", ...(subresource === undefined ? {} : { subresource }) });
  const previous = managers.get(identity);
  managers.delete(identity);
  let owned = applied;
  for (const { fields } of managers.values()) owned = union(owned, fields);
  const complete = mergeValues(live, manifest, schema), dropped = droppedFields(complete,
    withoutResetFields(previous?.fields, resource, subresource), owned, schema);
  const merged = withoutFields(complete, dropped, schema, undefined) as RecordValue;
  // A map that loses its last field counts as null here, so whoever owns the map itself keeps it.
  const compared = dropped === undefined ? merged : withoutFields(complete, dropped, schema, null);

  // Without other managers nobody can lose a field.
  const change = managers.size === 0 ? undefined
    : compareValues(livePart, ownedPart(compared as KubernetesObject, resource, subresource), schema);
  const conflicts = new Map<string, FieldSet>(), written = writtenFields(change);
  for (const [key, { fields }] of managers) {
    const taken = intersection(fields, written);
    if (taken !== undefined) conflicts.set(key, taken);
  }
  if (!force && conflicts.size > 0) {
    const allowed = fieldManager === "kubectl" ? clientSideAppliedFields(live, resource, schema) : undefined;
    for (const [key, fields] of conflicts) {
      const refused = difference(fields, allowed);
      if (refused === undefined) conflicts.delete(key);
      else conflicts.set(key, refused);
    }
    if (conflicts.size > 0) throw applyConflict(conflicts, managers);
  }
  for (const [key, manager] of managers) managers.set(key, manager.after(change));
  const own = withoutUnownedFields(applied);
  if (own !== undefined) {
    // Repeating an apply keeps its time, so it leaves the object as it is.
    const time = change === undefined && equalValues(live, merged) ? previous?.entry.time : currentTime();
    managers.set(identity, newManager(fieldManager, "Apply", resource, subresource, time, own, schema));
  }
  if (fieldManager === "kubectl") updateLastApplied(merged, manifestValue);

  // Nobody owns these fields, but a manifest that names a revision or an object still means that one only.
  const requested = manifestValue.metadata;
  const preconditions = current === undefined || !isRecord(requested) ? [] : ["resourceVersion", "uid"].flatMap((field) =>
    typeof requested[field] === "string" && requested[field] !== "" ? [[field, requested[field]]] : []);
  merged.metadata = { ...merged.metadata as RecordValue, ...Object.fromEntries(preconditions) };
  writeManagers(merged as unknown as KubernetesObject, managers);
  return merged as unknown as KubernetesObject;
}

/**
 * Restores the live managed fields when a request changed nothing except their times. Repeating an apply or an update
 * then leaves the object as it is, instead of writing a new revision that every watcher has to process.
 */
export function keepUnchangedFieldTimes(current: KubernetesObject, updated: KubernetesObject): void {
  const before = current.metadata.managedFields, after = updated.metadata.managedFields;
  if (before === undefined || after === undefined || before.length !== after.length) return;
  const live = new Map(before.map((entry) => [managerIdentity(entry) + (entry.apiVersion ?? ""), entry]));
  if (live.size !== before.length) return;
  const sameOwners = after.every((entry) => {
    const key = managerIdentity(entry) + (entry.apiVersion ?? ""), known = live.get(key);
    return known !== undefined && live.delete(key) && equalValues(known.fieldsV1, entry.fieldsV1);
  });
  if (!sameOwners) return;
  const comparable = (object: KubernetesObject): unknown =>
    ({ ...object, metadata: { ...object.metadata, managedFields: undefined, resourceVersion: undefined } });
  if (equalValues(comparable(current), comparable(updated))) updated.metadata.managedFields = copyPlainObject(before);
}
