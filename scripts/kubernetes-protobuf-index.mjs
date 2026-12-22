import protobuf from "protobufjs";

export function createKubernetesProtobufIndex(root, types) {
  const kinds = Object.keys(types).sort();
  const lists = kinds.filter((kind) => {
    const type = root.lookupType(types[kind]);
    const items = type.fields.items;
    return items?.repeated === true && items.resolvedType instanceof protobuf.Type &&
      !type.fieldsArray.some((field) => field !== items && field.id > items.id);
  });
  return { kinds, lists };
}
