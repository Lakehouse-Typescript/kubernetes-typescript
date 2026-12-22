import { readFileSync, writeFileSync } from "node:fs";
import protobuf from "protobufjs";
import { createKubernetesJsonTimeCatalog } from "./kubernetes-json-time-catalog.mjs";

const upstream = new URL("../upstream/v1.37/", import.meta.url);
const source = JSON.parse(readFileSync(new URL("kubernetes-protobuf.json", upstream), "utf8"));
const root = protobuf.Root.fromJSON(source.schema);
root.resolveAll();
const contents = JSON.stringify(createKubernetesJsonTimeCatalog(root, source.types, source.fields)) + "\n";
const output = new URL("kubernetes-json-times.json", upstream);
if (process.argv.includes("--check")) {
  if (readFileSync(output, "utf8") !== contents) throw new Error("Kubernetes JSON timestamp catalog needs regeneration");
} else {
  writeFileSync(output, contents);
}
