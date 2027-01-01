import { readFile } from "node:fs/promises";
import { parseArgs } from "node:util";
import { resolve } from "node:path";
import { restoreEtcdSnapshot, saveEtcdSnapshot, verifyEtcdSnapshot } from "./storage/etcd-snapshot.js";

const usage = `Usage:
  kubernetes-typescript-backup save --endpoint URL --file PATH [--ca PATH --cert PATH --key PATH] [--timeout-ms N]
  kubernetes-typescript-backup verify --file PATH
  kubernetes-typescript-backup restore --file PATH --data-dir NEW_PATH --name NAME --peer-url URL --revision-bump N
                 [--initial-cluster CONFIG --cluster-token TOKEN --etcdutl PATH]

Options:
  -h, --help  Show this help
  --version   Print the installed version

Set ETCD_AUTH_TOKEN for an authenticated etcd endpoint.
Restore creates a new data directory and requires etcdutl on PATH or --etcdutl.

Example:
  kubernetes-typescript-backup verify --file ./snapshot.db
`;

async function main(): Promise<void> {
  const { values, positionals } = parseArgs({
    allowPositionals: true, strict: true,
    options: {
      help: { type: "boolean", short: "h" }, file: { type: "string" }, endpoint: { type: "string" },
      ca: { type: "string" }, cert: { type: "string" }, key: { type: "string" }, "timeout-ms": { type: "string" },
      "data-dir": { type: "string" }, name: { type: "string" }, "peer-url": { type: "string" },
      "revision-bump": { type: "string" }, "initial-cluster": { type: "string" },
      "cluster-token": { type: "string" }, etcdutl: { type: "string" },
    },
  });
  if (values.help) { process.stdout.write(usage); return; }
  const [command] = positionals;
  if (positionals.length !== 1 || !["save", "verify", "restore"].includes(command ?? "")) throw new Error(usage);
  const allowed: Record<string, string[]> = {
    save: ["file", "endpoint", "ca", "cert", "key", "timeout-ms"], verify: ["file"],
    restore: ["file", "data-dir", "name", "peer-url", "revision-bump", "initial-cluster", "cluster-token", "etcdutl"],
  };
  for (const key of Object.keys(values)) {
    if (!allowed[command!]!.includes(key)) throw new Error(`--${key} is not supported for ${command}`);
  }
  const required = (value: string | undefined, name: string): string => {
    if (!value) throw new Error(`--${name} is required`);
    return value;
  };
  const file = resolve(required(values.file, "file"));
  const abort = new AbortController();
  const stop = () => abort.abort();
  process.once("SIGINT", stop);
  process.once("SIGTERM", stop);
  try {
    let result: unknown;
    if (command === "save") {
      const read = (path: string | undefined) => path ? readFile(path) : undefined;
      const [ca, certificate, privateKey] = await Promise.all([read(values.ca), read(values.cert), read(values.key)]);
      result = await saveEtcdSnapshot({
        endpoint: required(values.endpoint, "endpoint"), path: file, ca, certificate, privateKey,
        token: process.env.ETCD_AUTH_TOKEN, signal: abort.signal,
        timeoutMs: values["timeout-ms"] === undefined ? undefined : Number(values["timeout-ms"]),
      });
    } else if (command === "verify") {
      result = await verifyEtcdSnapshot(file);
    } else {
      result = await restoreEtcdSnapshot({
        path: file, dataDirectory: resolve(required(values["data-dir"], "data-dir")),
        name: required(values.name, "name"), peerUrl: required(values["peer-url"], "peer-url"),
        revisionBump: required(values["revision-bump"], "revision-bump"),
        initialCluster: values["initial-cluster"], clusterToken: values["cluster-token"], etcdutl: values.etcdutl,
        signal: abort.signal,
      });
    }
    process.stdout.write(JSON.stringify(result) + "\n");
  } finally {
    process.removeListener("SIGINT", stop);
    process.removeListener("SIGTERM", stop);
  }
}

main().catch((error: unknown) => {
  if (error instanceof Error && "code" in error && error.code === "ERR_PARSE_ARGS_UNKNOWN_OPTION") {
    const message = error.message.split(". To specify a positional argument")[0];
    console.error(`kubernetes-typescript-backup: ${message}\nRun kubernetes-typescript-backup --help for usage.`);
  } else {
    process.stderr.write((error instanceof Error ? error.message : "backup command failed") + "\n");
  }
  process.exitCode = 1;
});
