import { readFileSync, writeFileSync } from "node:fs";
import protobuf from "protobufjs";
import { createKubernetesProtobufIndex } from "./kubernetes-protobuf-index.mjs";

const upstream = new URL("../upstream/v1.37/", import.meta.url);
const source = JSON.parse(readFileSync(new URL("kubernetes-protobuf.json", upstream), "utf8"));
const root = protobuf.Root.fromJSON(source.schema);
root.resolveAll();
const contents = JSON.stringify(createKubernetesProtobufIndex(root, source.types)) + "\n";
const output = new URL("kubernetes-protobuf-index.json", upstream);
if (process.argv.includes("--check")) {
  if (readFileSync(output, "utf8") !== contents) throw new Error("Kubernetes Protobuf index needs regeneration");
} else {
  writeFileSync(output, contents);
}
