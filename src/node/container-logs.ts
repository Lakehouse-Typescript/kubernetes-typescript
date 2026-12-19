import { constants } from "node:fs";
import { open, stat, type FileHandle } from "node:fs/promises";
import { setTimeout as delay } from "node:timers/promises";
import { formatLogTimestamp, logTimestamp, type PodLogOptions } from "../api/pod-log-options.js";
import { record } from "../api/json.js";

interface LogMessage {
  timestamp: bigint;
  content: Buffer;
}

function parseLogLine(line: Buffer): LogMessage | undefined {
  if (line[0] === 0x7b) {
    try {
      const value = record(JSON.parse(line.toString("utf8")) as unknown);
      const timestamp = typeof value?.time === "string" ? logTimestamp(value.time) : undefined;
      if (timestamp === undefined || (value?.stream !== "stdout" && value?.stream !== "stderr") || typeof value.log !== "string") return undefined;
      return { timestamp, content: Buffer.from(value.log) };
    } catch { return undefined; }
  }
  const first = line.indexOf(0x20);
  const second = line.indexOf(0x20, first + 1);
  const third = line.indexOf(0x20, second + 1);
  if (first < 0 || second < 0 || third < 0) return undefined;
  const timestamp = logTimestamp(line.subarray(0, first).toString("ascii"));
  const stream = line.subarray(first + 1, second).toString("ascii");
  if (timestamp === undefined || (stream !== "stdout" && stream !== "stderr")) return undefined;
  const tag = line.subarray(second + 1, third).toString("ascii").split(":")[0];
  let content = line.subarray(third + 1);
  if (tag === "P" && content.at(-1) === 0x0a) content = content.subarray(0, -1);
  return { timestamp, content };
}

async function tailOffset(file: FileHandle, size: number, lines: number | undefined): Promise<number> {
  if (lines === undefined) return 0;
  let remaining = lines;
  let foundLastNewline = false;
  let position = size;
  const buffer = Buffer.allocUnsafe(64 * 1024);
  while (position > 0) {
    const start = Math.max(0, position - buffer.length);
    const { bytesRead } = await file.read(buffer, 0, position - start, start);
    for (let index = bytesRead - 1; index >= 0; index--) {
      if (buffer[index] !== 0x0a) continue;
      if (!foundLastNewline) {
        foundLastNewline = true;
        if (lines === 0) return start + index + 1;
        continue;
      }
      if (--remaining === 0) return start + index + 1;
    }
    position = start;
  }
  return 0;
}

async function openLog(path: string): Promise<FileHandle> {
  const file = await open(path, constants.O_RDONLY | constants.O_NONBLOCK);
  try {
    if (!(await file.stat()).isFile()) throw new Error("container log is not a regular file");
    return file;
  } catch (error) {
    await file.close();
    throw error;
  }
}

export async function openContainerLogs(
  path: string,
  options: PodLogOptions,
  isRunning: () => Promise<boolean>,
  signal: AbortSignal,
): Promise<AsyncGenerator<Buffer>> {
  let file = await openLog(path);
  let position: number;
  try { position = await tailOffset(file, (await file.stat()).size, options.tailLines); }
  catch (error) { await file.close(); throw error; }
  const since = options.sinceTime ?? (options.sinceSeconds === undefined ? undefined :
    BigInt(Date.now()) * 1_000_000n - BigInt(options.sinceSeconds) * 1_000_000_000n);
  async function* read(): AsyncGenerator<Buffer> {
    let pending = Buffer.alloc(0);
    let newLine = true;
    let remaining = options.limitBytes ?? Number.POSITIVE_INFINITY;
    let remainingLines = options.follow ? undefined : options.tailLines;
    const buffer = Buffer.allocUnsafe(64 * 1024);
    const render = (message: LogMessage): Buffer | undefined => {
      const prefix = options.timestamps && newLine ? Buffer.from(formatLogTimestamp(message.timestamp) + " ") : undefined;
      newLine = message.content.length === 0 || message.content.at(-1) === 0x0a;
      if (since !== undefined && message.timestamp < since) return undefined;
      const output = prefix === undefined ? message.content : Buffer.concat([prefix, message.content]);
      const result = output.subarray(0, Math.min(output.length, remaining));
      remaining -= result.length;
      return result;
    };
    try {
      while (!signal.aborted && remaining > 0 && (remainingLines === undefined || remainingLines > 0)) {
        const { bytesRead } = await file.read(buffer, 0, buffer.length, position);
        if (bytesRead > 0) {
          position += bytesRead;
          pending = Buffer.concat([pending, buffer.subarray(0, bytesRead)]);
          let newline: number;
          while ((newline = pending.indexOf(0x0a)) >= 0 && remaining > 0 && (remainingLines === undefined || remainingLines > 0)) {
            const message = parseLogLine(pending.subarray(0, newline + 1));
            pending = pending.subarray(newline + 1);
            if (message === undefined) continue;
            if (remainingLines !== undefined) remainingLines--;
            const output = render(message);
            if (output?.length) yield output;
          }
          continue;
        }
        if (!options.follow || !(await isRunning())) {
          if (pending.length && remaining > 0) {
            const message = parseLogLine(pending);
            const output = message === undefined ? undefined : render(message);
            if (output?.length) yield output;
          }
          return;
        }
        let current;
        try { current = await stat(path); } catch (error) {
          if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
        }
        const opened = await file.stat();
        if (current !== undefined && (current.dev !== opened.dev || current.ino !== opened.ino)) {
          const replacement = await openLog(path);
          await file.close();
          file = replacement;
          position = 0;
          pending = Buffer.alloc(0);
          continue;
        }
        if (current !== undefined && current.size < position) {
          position = 0;
          pending = Buffer.alloc(0);
          continue;
        }
        try { await delay(250, undefined, { signal }); }
        catch (error) { if (signal.aborted) return; throw error; }
      }
    } finally { await file.close(); }
  }
  return read();
}
