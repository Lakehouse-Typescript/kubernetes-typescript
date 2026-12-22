import { execFileSync } from "node:child_process";
import { readFileSync, readdirSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import protobuf from "protobufjs";
import { createKubernetesJsonTimeCatalog } from "./kubernetes-json-time-catalog.mjs";
import { createKubernetesProtobufIndex } from "./kubernetes-protobuf-index.mjs";

const cache = execFileSync("go", ["env", "GOMODCACHE"], { encoding: "utf8" }).trim();
const modules = ["api", "apimachinery", "apiextensions-apiserver", "kube-aggregator", "metrics"];
const root = new protobuf.Root();
const sources = [];
for (const module of modules) {
  const directory = join(cache, "k8s.io", module + "@v0.37.0");
  for (const file of readdirSync(directory, { recursive: true }).filter((entry) => entry.endsWith("/generated.proto")).sort()) {
    const path = join(directory, file);
    const source = readFileSync(path, "utf8");
    const packageName = /^package\s+([\w.]+);/m.exec(source)?.[1];
    if (packageName === undefined) throw new Error("Missing Protobuf package in " + path);
    sources.push({ Directory: dirname(path), Package: packageName });
    protobuf.parse(source, root, { keepCase: true });
  }
}
root.resolveAll();
const definitions = JSON.parse(readFileSync("upstream/v1.37/swagger.json", "utf8")).definitions;
const types = {};
for (const [name, definition] of Object.entries(definitions)) {
  if (!name.startsWith("io.k8s.")) continue;
  const type = "k8s.io." + name.slice("io.k8s.".length).replaceAll("-", "_");
  try { root.lookupType(type); } catch { continue; }
  for (const gvk of definition["x-kubernetes-group-version-kind"] ?? []) {
    const version = gvk.group ? gvk.group + "/" + gvk.version : gvk.version;
    types[version + "/" + gvk.kind] = type;
  }
}
const fields = JSON.parse(execFileSync("go", ["run", "scripts/generate-protobuf-json-fields.go"], {
  input: JSON.stringify(sources), encoding: "utf8", maxBuffer: 32 * 1024 * 1024,
}));
for (const version of ["v1", "v1beta1"]) {
  for (const kind of ["NodeMetrics", "NodeMetricsList", "PodMetrics", "PodMetricsList"]) {
    types["metrics.k8s.io/" + version + "/" + kind] = "k8s.io.metrics.pkg.apis.metrics." + version + "." + kind;
  }
}
for (const version of ["v1", "v1beta1"]) {
  for (const kind of ["PartialObjectMetadata", "PartialObjectMetadataList"]) {
    const typeVersion = version === "v1beta1" && kind === "PartialObjectMetadata" ? "v1" : version;
    types["meta.k8s.io/" + version + "/" + kind] = "k8s.io.apimachinery.pkg.apis.meta." + typeVersion + "." + kind;
  }
}
writeFileSync("upstream/v1.37/kubernetes-protobuf.json", JSON.stringify({ schema: root.toJSON(), types, fields }) + "\n");
writeFileSync("upstream/v1.37/kubernetes-json-times.json", JSON.stringify(createKubernetesJsonTimeCatalog(root, types, fields)) + "\n");
writeFileSync("upstream/v1.37/kubernetes-protobuf-index.json", JSON.stringify(createKubernetesProtobufIndex(root, types)) + "\n");
console.log("Generated Kubernetes Protobuf schemas for " + Object.keys(types).length + " kinds");
