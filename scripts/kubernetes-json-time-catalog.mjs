import protobuf from "protobufjs";

const metaPrefix = "k8s.io.apimachinery.pkg.apis.meta.v1.";
const timeTypes = new Set([metaPrefix + "Time", metaPrefix + "MicroTime"]);
const opaqueTypes = new Set([metaPrefix + "FieldsV1", "k8s.io.apimachinery.pkg.runtime.RawExtension"]);

export function createKubernetesJsonTimeCatalog(root, types, jsonFields) {
  const messages = new Map();
  const visit = (node) => {
    if (node instanceof protobuf.Type) messages.set(node.fullName.slice(1), node);
    for (const child of node.nestedArray ?? []) visit(child);
  };
  visit(root);

  // Find every message that can reach a timestamp through its fields.
  const parents = new Map();
  for (const [name, message] of messages) {
    if (opaqueTypes.has(name)) continue;
    for (const field of message.fieldsArray) {
      if (!(field.resolvedType instanceof protobuf.Type)) continue;
      const nested = field.resolvedType.fullName.slice(1);
      const entries = parents.get(nested) ?? [];
      entries.push(name);
      parents.set(nested, entries);
    }
  }
  const withTimes = new Set(timeTypes), pending = [...timeTypes];
  while (pending.length > 0) {
    for (const parent of parents.get(pending.pop()) ?? []) {
      if (!withTimes.has(parent)) { withTimes.add(parent); pending.push(parent); }
    }
  }

  const kinds = Object.entries(types).filter(([, name]) => withTimes.has(name));
  const reachable = new Set(), messagesToVisit = kinds.map(([, name]) => name);
  while (messagesToVisit.length > 0) {
    const name = messagesToVisit.pop();
    if (reachable.has(name)) continue;
    reachable.add(name);
    if (timeTypes.has(name)) continue;
    const message = messages.get(name);
    if (message === undefined) throw new Error("Missing Protobuf message " + name);
    for (const field of message.fieldsArray) {
      if (!(field.resolvedType instanceof protobuf.Type)) continue;
      const nested = field.resolvedType.fullName.slice(1);
      if (withTimes.has(nested)) messagesToVisit.push(nested);
    }
  }

  // Numeric references keep the runtime catalog small while names remain in the generator.
  const names = [...reachable].sort();
  const ids = new Map(names.map((name, index) => [name, index]));
  const plans = [];
  for (const name of names) {
    if (timeTypes.has(name)) {
      plans.push({ time: name.endsWith("MicroTime") ? "micro" : "seconds" });
      continue;
    }
    const message = messages.get(name);
    if (message === undefined) throw new Error("Missing Protobuf message " + name);
    const fields = [];
    let items;
    for (const field of message.fieldsArray) {
      if (!(field.resolvedType instanceof protobuf.Type)) continue;
      const nested = field.resolvedType.fullName.slice(1);
      if (!withTimes.has(nested)) continue;
      const id = ids.get(nested);
      if (id === undefined) throw new Error("Missing timestamp plan " + nested);
      const json = jsonFields[name]?.[field.name];
      fields.push({ key: json?.name ?? field.name, type: id,
        ...(json?.inline ? { inline: true } : {}), ...(field.map ? { map: true } : {}),
        ...(field.repeated ? { repeated: true } : {}) });
      if (field.name === "items" && field.repeated) items = id;
    }
    plans.push({ fields, ...(items === undefined ? {} : { items }) });
  }
  return { types: Object.fromEntries(kinds.map(([kind, name]) => [kind, ids.get(name)])), plans };
}
