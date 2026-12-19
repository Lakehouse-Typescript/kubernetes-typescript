import { readFileSync, writeFileSync } from "node:fs";
import { parse } from "yaml";

const source = process.argv[2];
if (source === undefined) throw new Error("Provide the upstream v1.37 conformance.yaml path");
const entries = parse(readFileSync(source, "utf8"));
if (!Array.isArray(entries) || entries.some((entry) => typeof entry?.codename !== "string" || !entry.codename.includes("[Conformance]"))) {
  throw new Error("Invalid upstream conformance entries");
}
const specs = entries.map((entry) => entry.codename).sort();
if (new Set(specs).size !== specs.length) throw new Error("Duplicate upstream conformance names");
const manifest = {
  kubernetesVersion: "v1.37.0",
  source: "https://github.com/kubernetes/kubernetes/blob/v1.37.0/test/conformance/testdata/conformance.yaml",
  license: "Apache-2.0",
  specs,
};
writeFileSync(new URL("../upstream/v1.37/conformance.json", import.meta.url), JSON.stringify(manifest, null, 2) + "\n");
