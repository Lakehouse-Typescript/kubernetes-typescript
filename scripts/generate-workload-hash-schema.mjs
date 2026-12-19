import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const directory = mkdtempSync(join(tmpdir(), "workload-hash-schema-"));
const generator = fileURLToPath(new URL("./generate-workload-hash-schema.go", import.meta.url));
const output = new URL("../upstream/v1.37/workload-hash-schema.json", import.meta.url);
try {
  writeFileSync(join(directory, "go.mod"), `module workload-hash-schema

go 1.26.0

require (
  k8s.io/api v0.37.0
  k8s.io/apimachinery v0.37.0
  k8s.io/utils v0.0.0-20260626114624-be93311217bd
)
`);
  const schema = execFileSync("go", ["run", "-mod=mod", generator], { cwd: directory, maxBuffer: 2 ** 20 });
  writeFileSync(output, schema);
  if (process.argv.includes("--vectors")) {
    const vectors = new URL("../tests/fixtures/workload-hashes.json", import.meta.url);
    const reference = fileURLToPath(new URL("./generate-workload-hash-vectors.go", import.meta.url));
    const result = execFileSync("go", ["run", "-mod=mod", reference], {
      cwd: directory, input: readFileSync(vectors), maxBuffer: 2 ** 20,
    });
    writeFileSync(vectors, JSON.stringify(JSON.parse(result.toString()), null, 2) + "\n");
  }
} finally {
  rmSync(directory, { recursive: true, force: true });
}
