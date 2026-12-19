import { constants } from "node:fs";
import { chmod, mkdir, open, writeFile } from "node:fs/promises";
import { dirname, join, posix } from "node:path";
import { records } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";
import { openContainerLogs } from "./container-logs.js";

const fileLimit = 4096;
const logLimit = 2048;
const logLines = 80;

export function terminationFilePath(root: string, uid: string, name: string, attempt: number): string {
  return join(root, encodeURIComponent(uid), "containers", encodeURIComponent(name), `${attempt}.termination`);
}

export async function createTerminationFile(path: string): Promise<void> {
  await mkdir(dirname(path), { recursive: true, mode: 0o700 });
  await writeFile(path, "", { mode: 0o666 });
  await chmod(path, 0o666);
}

async function readFileTail(path: string, limit: number): Promise<string> {
  const file = await open(path, constants.O_RDONLY | constants.O_NONBLOCK | constants.O_NOFOLLOW);
  try {
    const stat = await file.stat();
    if (!stat.isFile()) throw new Error("termination message is not a regular file");
    const size = Math.min(stat.size, limit);
    const buffer = Buffer.alloc(size);
    const { bytesRead } = await file.read(buffer, 0, size, stat.size - size);
    return buffer.subarray(0, bytesRead).toString("utf8");
  } finally { await file.close(); }
}

export async function terminationMessage(options: {
  spec: Record<string, unknown>;
  status: Record<string, unknown>;
  filePath: string;
  logPath: string;
}): Promise<string> {
  const { spec, status } = options;
  const containerPath = terminationContainerPath(spec);
  const reason = typeof status.reason === "string" ? status.reason : "";
  const fallback = spec.terminationMessagePolicy === "FallbackToLogsOnError" &&
    typeof status.exit_code === "number" && status.exit_code !== 0 && reason !== "ContainerCannotRun";
  let message = "";
  if (containerPath !== "") {
    const mounts = records(status.mounts);
    const mount = mounts.find((entry) => entry.container_path === containerPath);
    const path = typeof mount?.host_path === "string" ? mount.host_path : options.filePath;
    try { message = await readFileTail(path, fileLimit); }
    catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") {
        return `Error on reading termination log ${path}: ${error instanceof Error ? error.message : String(error)}`;
      }
    }
  }
  if (message !== "" || !fallback) return message;
  try {
    const stream = await openContainerLogs(options.logPath, {
      follow: false, previous: false, timestamps: false, insecureSkipTLSVerifyBackend: false, tailLines: logLines,
    }, async () => false, new AbortController().signal);
    let output = Buffer.alloc(0);
    for await (const chunk of stream) {
      output = Buffer.concat([output, chunk]);
      if (output.length > logLimit) output = output.subarray(output.length - logLimit);
    }
    return output.toString("utf8");
  } catch (error) {
    return `Error on reading termination message from logs: ${error instanceof Error ? error.message : String(error)}`;
  }
}

export function terminationContainerPath(spec: Record<string, unknown>): string {
  const path = spec.terminationMessagePath;
  if (path === "") return "";
  return typeof path === "string" ? posix.resolve("/", path) : "/dev/termination-log";
}

export function limitTerminationMessage(message: string, pod: KubernetesObject): string {
  const count = Math.max(1, ["containers", "initContainers", "ephemeralContainers"]
    .reduce((total, key) => total + records(pod.spec?.[key]).length, 0));
  const limit = Math.floor(12 * 1024 / count);
  const bytes = Buffer.from(message, "utf8");
  return bytes.length > limit ? bytes.subarray(0, limit).toString("utf8") : message;
}
