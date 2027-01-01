#!/usr/bin/env node
import { readFileSync } from "node:fs";

const packageJson = JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8"));
const args = process.argv.slice(2);
if (args.length === 1 && ["-h", "--help"].includes(args[0])) {
  process.stdout.write(`Usage: kubernetes-typescript-proxy

Start the Kubernetes Service proxy.
Set KUBERNETES_API_SERVER and KUBERNETES_SERVICE_PROXY_API_TOKEN for the API server.

Options:
  -h, --help     Show this help
  -v, --version  Print the installed version

Example:
  KUBERNETES_NODE_NAME=worker-1 kubernetes-typescript-proxy
`);
} else if (args.length === 1 && ["-v", "--version"].includes(args[0])) {
  process.stdout.write(`${packageJson.version}\n`);
} else if (args.length > 0) {
  process.stderr.write("kubernetes-typescript-proxy: This command accepts no arguments. Run kubernetes-typescript-proxy --help for usage.\n");
  process.exitCode = 2;
} else {
  await import("../dist/node/service-proxy-main.js");
}
