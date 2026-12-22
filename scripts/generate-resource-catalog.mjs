import { readFileSync, readdirSync, writeFileSync } from "node:fs";
import { deriveUpstreamResourceCatalog } from "../src/api/resources.ts";
import { createOpenApiV3Indexes, createSchemaIndex } from "./openapi-schema-index.mjs";

const check = process.argv.includes("--check");
const upstream = new URL("../upstream/", import.meta.url);

function output(path, contents) {
  const file = new URL(path, upstream);
  if (check) {
    if (readFileSync(file, "utf8") !== contents) throw new Error(`${path} needs regeneration`);
  } else {
    writeFileSync(file, contents);
  }
}

const resources = deriveUpstreamResourceCatalog();
output("v1.37/resource-catalog.json", "[\n" + resources.map((entry) => "  " + JSON.stringify(entry)).join(",\n") + "\n]\n");

for (const version of ["1.36", "1.37"]) {
  const source = readFileSync(new URL(`v${version}/swagger.json`, upstream));
  output(`v${version}/schema-offsets.json`, createSchemaIndex(source));
  const directory = new URL(`v${version}/openapi-v3/`, upstream);
  const files = readdirSync(directory).filter((name) => name.endsWith("_openapi.json")).sort()
    .map((name) => [name, readFileSync(new URL(name, directory))]);
  const v3 = createOpenApiV3Indexes(files);
  output(`v${version}/openapi-v3-schema-index.json`, v3.locations);
  output(`v${version}/openapi-v3-schema-offsets.jsonl`, v3.indexes);
}
