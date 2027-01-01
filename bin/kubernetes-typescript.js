#!/usr/bin/env node
import { readFileSync } from "node:fs";

const invokedName = process.argv[1]?.split(/[\\/]/).pop();
const cliName = invokedName === "kubernetes-ts" || invokedName === "kubernetes-typescript"
  ? invokedName
  : "kubernetes";

const packageJson = JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8"));
const args = process.argv.slice(2);
if (args.length === 1 && ["-h", "--help"].includes(args[0])) {
  process.stdout.write(`Usage: ${cliName}

Start the Kubernetes API server and control plane.
Set KUBERNETES_API_TOKEN and choose ETCD_ENDPOINTS or temporary memory storage.

Options:
  -h, --help     Show this help
  -v, --version  Print the installed version

Example:
  KUBERNETES_STORAGE_BACKEND=memory ${cliName}
`);
} else if (args.length === 1 && ["-v", "--version"].includes(args[0])) {
  process.stdout.write(`${packageJson.version}\n`);
} else if (args.length > 0) {
  process.stderr.write(`${cliName}: Unexpected argument ${args[0]}. Run ${cliName} --help for usage.\n`);
  process.exitCode = 2;
} else {
  await import("../dist/cli.js");
}
