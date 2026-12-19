import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const generator = fileURLToPath(new URL("./generate-status-defaults.go", import.meta.url));
const versions = process.argv.length > 2 ? process.argv.slice(2) : ["1.36", "1.37"];
for (const version of versions) {
  if (!["1.36", "1.37"].includes(version)) throw new Error("Unsupported Kubernetes version: " + version);
  const directory = mkdtempSync(join(tmpdir(), "kubernetes-status-defaults-"));
  try {
    const apiVersion = "v0." + version.split(".")[1] + ".0";
    writeFileSync(join(directory, "go.mod"), `module kubernetes-status-defaults

go 1.26.0

require (
  k8s.io/apimachinery ${apiVersion}
  k8s.io/apiextensions-apiserver ${apiVersion}
  k8s.io/client-go ${apiVersion}
  k8s.io/kube-aggregator ${apiVersion}
)
`);
    const defaults = execFileSync("go", ["run", "-mod=mod", generator], { cwd: directory, maxBuffer: 2 ** 20 });
    writeFileSync(new URL(`../upstream/v${version}/status-defaults.json`, import.meta.url), defaults);
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}
