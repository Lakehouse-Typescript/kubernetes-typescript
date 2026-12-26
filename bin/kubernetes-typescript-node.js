#!/usr/bin/env node
import { readFileSync } from "node:fs";

const packageJson = JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8"));
const args = process.argv.slice(2);
if (args.length === 1 && ["-h", "--help"].includes(args[0])) {
  process.stdout.write("Usage: kubernetes-typescript-node\nStart the Kubernetes node services. Configure the node with environment variables.\n\nOptions:\n  -h, --help  Show this help\n  --version   Print the version\n");
} else if (args.length === 1 && ["-v", "--version"].includes(args[0])) {
  process.stdout.write(`${packageJson.version}\n`);
} else if (args.length > 0) {
  process.stderr.write("kubernetes-typescript-node: This command accepts no arguments. Run kubernetes-typescript-node --help for usage.\n");
  process.exitCode = 2;
} else {
  await import("../dist/node/main.js");
}
