#!/usr/bin/env node
import { readFileSync } from "node:fs";

const packageJson = JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8"));
const args = process.argv.slice(2);
if (args.length === 1 && ["-v", "--version"].includes(args[0])) {
  process.stdout.write(`${packageJson.version}\n`);
} else {
  await import("../dist/backup-main.js");
}
