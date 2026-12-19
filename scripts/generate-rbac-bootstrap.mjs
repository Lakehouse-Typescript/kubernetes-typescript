import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { isDeepStrictEqual } from "node:util";

// Run from any directory with Go 1.26 and Node.js installed.
const root = fileURLToPath(new URL("../", import.meta.url));
const moduleDirectory = join(root, "scripts/rbac-bootstrap");
const temporaryDirectory = mkdtempSync(join(tmpdir(), "kubernetes-rbac-"));
const executable = join(temporaryDirectory, "rbac-export");
const kinds = ["clusterRoles", "clusterRoleBindings", "roles", "roleBindings"];

function key(entry) {
  return (entry.metadata.namespace ?? "") + "/" + entry.metadata.name;
}

function readPolicy(version, flags = []) {
  const data = JSON.parse(execFileSync(executable, ["-version", version, ...flags], { encoding: "utf8", maxBuffer: 8_000_000 }));
  return Object.fromEntries(kinds.map((kind) => {
    const entries = Array.isArray(data[kind]) ? data[kind] : Object.values(data[kind]).flat();
    return [kind, entries.sort((left, right) => key(left) < key(right) ? -1 : key(left) > key(right) ? 1 : 0)];
  }));
}

function difference(before, after) {
  return Object.fromEntries(kinds.map((kind) => {
    const previous = new Map(before[kind].map((entry) => [key(entry), entry]));
    const next = new Map(after[kind].map((entry) => [key(entry), entry]));
    return [kind, {
      remove: [...previous.keys()].filter((name) => !next.has(name)),
      upsert: [...next].filter(([name, entry]) => !isDeepStrictEqual(previous.get(name), entry)).map(([, entry]) => entry),
    }];
  }));
}

try {
  execFileSync("go", ["build", "-mod=readonly", "-o", executable, "."], {
    cwd: moduleDirectory, stdio: "inherit", env: { ...process.env, GOMAXPROCS: process.env.GOMAXPROCS ?? "4" },
  });
  const base136 = readPolicy("1.36");
  const base137 = readPolicy("1.37");
  const generic136 = readPolicy("1.36", ["-generic-workload"]);
  const generic137 = readPolicy("1.37", ["-generic-workload"]);
  const composite137 = readPolicy("1.37", ["-generic-workload", "-composite-pod-group"]);
  const composite = {};
  const changes = difference(generic137, composite137);
  for (const kind of kinds) {
    if (changes[kind].remove.length) throw new Error("CompositePodGroup removed " + kind);
    if (kind !== "clusterRoles" && changes[kind].upsert.length) throw new Error("Unexpected composite change in " + kind);
    for (const entry of changes[kind].upsert) {
      const previous = generic137[kind].find((candidate) => key(candidate) === key(entry));
      if (previous === undefined || !Array.isArray(previous.rules) || !Array.isArray(entry.rules)) throw new Error("Unexpected composite role");
      const withoutRules = (value) => ({ ...value, rules: undefined });
      if (!isDeepStrictEqual(withoutRules(previous), withoutRules(entry)) ||
          !isDeepStrictEqual(previous.rules, entry.rules.slice(0, previous.rules.length))) throw new Error("Composite role is not an append-only change");
      composite[entry.metadata.name] = entry.rules.slice(previous.rules.length);
    }
  }
  const catalog = {
    base: base137,
    emulation136: difference(base137, base136),
    genericWorkload: { "1.36": difference(base136, generic136), "1.37": difference(base137, generic137) },
    compositePodGroup: composite,
  };
  writeFileSync(join(root, "upstream/v1.37/rbac-bootstrap.json"), JSON.stringify(catalog, null, 2) + "\n");
} finally {
  rmSync(temporaryDirectory, { recursive: true, force: true });
}
