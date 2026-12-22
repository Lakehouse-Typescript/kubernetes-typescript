import { link, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  files: { type: "string", default: "10000" }, directories: { type: "string", default: "100" },
  iterations: { type: "string", default: "3" }, runs: { type: "string", default: "3" },
  "bytes-per-file": { type: "string", default: "0" }, build: { type: "string" }, "compare-build": { type: "string" },
} });
const files = Number(values.files), directories = Number(values.directories), iterations = Number(values.iterations);
const bytesPerFile = Number(values["bytes-per-file"]), runs = Number(values.runs);
if (![files, directories, iterations, runs].every((n) => Number.isSafeInteger(n) && n > 0) ||
  !Number.isSafeInteger(bytesPerFile) || bytesPerFile < 0 || typeof global.gc !== "function") {
  throw new Error("Use --expose-gc and valid workload sizes");
}
async function loadManager(build) {
  const moduleUrl = build ? pathToFileURL(resolve(build, "dist/node/pod-volume-manager.js")) :
    new URL("../src/node/pod-volume-manager.ts", import.meta.url);
  const { PodVolumeManager } = await import(moduleUrl);
  return Object.create(PodVolumeManager.prototype);
}
const managers = [await loadManager(values.build)];
if (values["compare-build"] !== undefined) managers.push(await loadManager(values["compare-build"]));
const root = await mkdtemp(join(tmpdir(), "volume-usage-benchmark-"));
try {
  const content = Buffer.alloc(bytesPerFile, "x");
  for (let i = 0; i < directories; i++) await mkdir(join(root, `dir-${i}`));
  for (let offset = 0; offset < files; offset += 32) {
    await Promise.all(Array.from({ length: Math.min(32, files - offset) }, (_, index) => {
      const file = offset + index;
      return writeFile(join(root, `dir-${file % directories}`, `file-${file}`), content);
    }));
  }
  await link(join(root, "dir-0", "file-0"), join(root, "hardlink"));
  const expected = await managers[0].pathUsage(root);
  for (const manager of managers) if (await manager.pathUsage(root) !== expected) throw new Error("Unexpected disk usage");
  const measurements = [];
  for (let run = 0; run < runs; run++) {
    const order = managers.length === 2 && run % 2 === 1 ? [1, 0] : managers.map((_, index) => index);
    for (const revision of order) {
      const manager = managers[revision];
      global.gc(); global.gc();
      const before = process.memoryUsage().heapUsed, cpu = process.cpuUsage(), start = performance.now();
      for (let i = 0; i < iterations; i++) if (await manager.pathUsage(root) !== expected) throw new Error("Unexpected disk usage");
      const elapsedMs = performance.now() - start, used = process.cpuUsage(cpu);
      global.gc(); global.gc();
      measurements.push({ run, revision, elapsedMs: +elapsedMs.toFixed(1), cpuMs: +((used.user + used.system) / 1000).toFixed(1),
        retainedHeapDeltaMiB: +((process.memoryUsage().heapUsed - before) / 1048576).toFixed(2) });
    }
  }
  console.log(JSON.stringify({ files, directories, iterations, bytesPerFile, bytes: expected.toString(), measurements,
    peakRssMiB: +(process.resourceUsage().maxRSS / 1024).toFixed(1) }));
} finally { await rm(root, { recursive: true, force: true }); }
