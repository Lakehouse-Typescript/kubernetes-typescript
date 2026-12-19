#!/usr/bin/env node
import { readFileSync } from "node:fs";

const packageJson = JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8"));
const args = process.argv.slice(2);
if (args.length === 1 && ["-h", "--help"].includes(args[0])) {
  process.stdout.write("Usage: kubernetes-typescript\nStart the Kubernetes API server and control plane. Configure the server with environment variables.\n");
} else if (args.length === 1 && ["-v", "--version"].includes(args[0])) {
  process.stdout.write(`${packageJson.version}\n`);
} else if (args.length > 0) {
  process.stderr.write("This command accepts no arguments. Use --help for usage.\n");
  process.exitCode = 2;
} else {
  await import("../dist/main.js");
}
