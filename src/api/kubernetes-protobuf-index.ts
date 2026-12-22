import { readFileSync } from "node:fs";

interface ProtobufIndex {
  kinds: Set<string>;
  lists: Set<string>;
}

let index: ProtobufIndex | undefined;

function protobufIndex(): ProtobufIndex {
  if (index === undefined) {
    const source = JSON.parse(readFileSync(new URL("../../upstream/v1.37/kubernetes-protobuf-index.json", import.meta.url), "utf8")) as {
      kinds: string[]; lists: string[];
    };
    index = { kinds: new Set(source.kinds), lists: new Set(source.lists) };
  }
  return index;
}

export function supportsKubernetesProtobuf(apiVersion: string, kind: string): boolean {
  return protobufIndex().kinds.has(apiVersion + "/" + kind);
}

export function supportsKubernetesProtobufList(apiVersion: string, kind: string): boolean {
  return protobufIndex().lists.has(apiVersion + "/" + kind);
}
