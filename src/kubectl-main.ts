import { createRequire } from "node:module";
import { readFile } from "node:fs/promises";
import { parseArgs } from "node:util";
import { setTimeout as delay } from "node:timers/promises";
import { parseAllDocuments, stringify } from "yaml";
import { KubernetesApiClient } from "./client/index.js";

const invokedName = process.argv[1]?.split(/[\\/]/).pop();
const cliName = invokedName === "kubectl-ts" || invokedName === "kubectl-typescript"
  ? invokedName
  : "kubectl";

interface DiscoveryResource {
  name: string;
  singularName?: string;
  kind: string;
  namespaced: boolean;
  shortNames?: string[];
}
interface ResourcePath {
  prefix: string;
  resource: DiscoveryResource;
}

const usage = `Usage: ${cliName} [options] COMMAND

Commands
  get RESOURCE [NAME]
  create -f FILE
  apply -f FILE
  delete -f FILE | RESOURCE NAME
  rollout status RESOURCE NAME

Options
  --server URL      API server URL (KUBERNETES_API_URL)
  --token TOKEN     Bearer token (KUBERNETES_API_TOKEN)
  -n, --namespace  Namespace (default: default)
  -f, --filename    YAML or JSON file, or - for stdin
  -o, --output      json or yaml (default: yaml)
  -h, --help        Show this help
  --version         Print the installed version

Examples:
  ${cliName} get pods --namespace default --output json
  ${cliName} rollout status deployment web
`;

async function main(): Promise<void> {
  if (process.argv.length === 3 && process.argv[2] === "--version") {
    const { version } = createRequire(import.meta.url)("../package.json") as { version: string };
    console.log(version);
    return;
  }
  const { values, positionals } = parseArgs({
    allowPositionals: true,
    options: {
      server: { type: "string" }, token: { type: "string" },
      namespace: { type: "string", short: "n" },
      filename: { type: "string", short: "f" },
      output: { type: "string", short: "o" },
      help: { type: "boolean", short: "h" },
    },
  });
  if (values.help || positionals.length === 0) { process.stdout.write(usage); return; }
  const endpoint = values.server ?? process.env.KUBERNETES_API_URL;
  const token = values.token ?? process.env.KUBERNETES_API_TOKEN;
  if (!endpoint || !token) throw new Error("Set --server and --token or their environment variables");
  if (values.output !== undefined && values.output !== "json" && values.output !== "yaml") {
    throw new Error("Output must be json or yaml");
  }
  const client = new KubernetesApiClient(endpoint, token);
  const namespace = values.namespace ?? "default";
  const [command, ...args] = positionals;
  const cache = new Map<string, DiscoveryResource[]>();

  async function discover(prefix: string): Promise<DiscoveryResource[]> {
    let resources = cache.get(prefix);
    if (resources === undefined) {
      resources = (await client.get<{ resources: DiscoveryResource[] }>(prefix)).resources;
      cache.set(prefix, resources);
    }
    return resources;
  }
  async function resolveResource(name: string, apiVersion?: string, kind?: string): Promise<ResourcePath> {
    const prefixes: string[] = [];
    if (apiVersion !== undefined) {
      prefixes.push(apiVersion.includes("/") ? "/apis/" + apiVersion : "/api/" + apiVersion);
    } else {
      const dot = name.indexOf(".");
      const group = dot < 0 ? undefined : name.slice(dot + 1);
      if (group === undefined) prefixes.push("/api/v1");
      const groups = await client.get<{ groups: Array<{ name: string; preferredVersion: { groupVersion: string } }> }>("/apis");
      for (const entry of groups.groups) {
        if (group === undefined || entry.name === group) prefixes.push("/apis/" + entry.preferredVersion.groupVersion);
      }
      if (group !== undefined) name = name.slice(0, dot);
    }
    for (const prefix of prefixes) {
      const resource = (await discover(prefix)).find((entry) => !entry.name.includes("/") &&
        (kind !== undefined ? entry.kind === kind :
          [entry.name, entry.singularName, entry.kind, ...(entry.shortNames ?? [])]
            .some((alias) => alias?.toLowerCase() === name.toLowerCase())));
      if (resource !== undefined) return { prefix, resource };
    }
    throw new Error("Unknown resource " + (kind ?? name));
  }
  function pathFor({ prefix, resource }: ResourcePath, name?: string, ns = namespace): string {
    const base = prefix + (resource.namespaced ? "/namespaces/" + encodeURIComponent(ns) : "") +
      "/" + encodeURIComponent(resource.name);
    return name === undefined ? base : base + "/" + encodeURIComponent(name);
  }
  function print(value: unknown): void {
    process.stdout.write(values.output === "json" ? JSON.stringify(value, null, 2) + "\n" : stringify(value));
  }
  async function manifests(): Promise<Array<Record<string, unknown>>> {
    if (!values.filename) throw new Error("A filename is required");
    let input: string;
    if (values.filename === "-") {
      const chunks: Buffer[] = [];
      for await (const chunk of process.stdin) chunks.push(Buffer.from(chunk as Uint8Array));
      input = Buffer.concat(chunks).toString("utf8");
    } else {
      input = await readFile(values.filename, "utf8");
    }
    return parseAllDocuments(input).flatMap((document) => {
      if (document.errors.length) throw document.errors[0];
      const value: unknown = document.toJS();
      if (value === null) return [];
      if (typeof value !== "object" || Array.isArray(value)) throw new Error("Expected a Kubernetes object");
      return [value as Record<string, unknown>];
    });
  }
  if (command === "get" || command === "delete" || command === "rollout") {
    if (command === "rollout" && args.shift() !== "status") throw new Error("Expected rollout status");
    let [resource, name] = args;
    if (resource?.includes("/")) [resource, name] = resource.split("/", 2);
    if (!resource && !(command === "delete" && values.filename)) throw new Error("A resource is required");
    if (resource) {
      if (args.length > 2 || (command !== "get" && !name)) throw new Error("Specify one resource and name");
      const resolved = await resolveResource(resource);
      const path = pathFor(resolved, name);
      if (command === "get") { print(await client.get(path)); return; }
      if (command === "delete") { print(await client.delete(path)); return; }
      const deadline = Date.now() + 60_000;
      while (Date.now() < deadline) {
        const object = await client.get<{ metadata?: { generation?: number }; spec?: { replicas?: number };
          status?: { observedGeneration?: number; replicas?: number; updatedReplicas?: number; availableReplicas?: number;
            conditions?: { type: string; reason?: string }[] } }>(path);
        const desired = object.spec?.replicas ?? 1;
        const observed = (object.status?.observedGeneration ?? 0) >= (object.metadata?.generation ?? 1);
        const updated = object.status?.updatedReplicas ?? 0;
        const deployment = resolved.resource.kind === "Deployment";
        if (deployment && observed && object.status?.conditions?.some((condition) =>
          condition.type === "Progressing" && condition.reason === "ProgressDeadlineExceeded")) {
          throw new Error("Deployment exceeded its progress deadline");
        }
        if (observed && updated >= desired && (!deployment || (object.status?.replicas ?? 0) <= updated) &&
          (object.status?.availableReplicas ?? 0) >= (deployment ? updated : desired)) {
          process.stdout.write("Rollout completed\n"); return;
        }
        await delay(500);
      }
      throw new Error("Rollout status timed out");
    }
  }
  if (command !== "create" && command !== "apply" && command !== "delete") throw new Error("Unknown command " + command);
  if (args.length) throw new Error("Use --filename for this command");
  const results: unknown[] = [];
  for (const object of await manifests()) {
    const { apiVersion, kind, metadata } = object as {
      apiVersion?: string; kind?: string; metadata?: { name?: string; namespace?: string };
    };
    if (!apiVersion || !kind || !metadata?.name) throw new Error("Each object needs apiVersion, kind and metadata.name");
    const resource = await resolveResource(kind, apiVersion, kind);
    const base = pathFor(resource, undefined, metadata.namespace ?? namespace);
    const path = pathFor(resource, metadata.name, metadata.namespace ?? namespace);
    results.push(command === "create" ? await client.create(base, object) :
      command === "apply" ? await client.apply(path, object, "kubectl-typescript") : await client.delete(path));
  }
  for (const result of results) print(result);
}

void main().catch((error: unknown) => {
  if (error instanceof Error && "code" in error && error.code === "ERR_PARSE_ARGS_UNKNOWN_OPTION") {
    const message = error.message.split(". To specify a positional argument")[0];
    console.error(`${cliName}: ${message}\nRun ${cliName} --help for usage.`);
  } else {
    process.stderr.write((error instanceof Error ? error.message : String(error)) + "\n");
  }
  process.exitCode = 1;
});
