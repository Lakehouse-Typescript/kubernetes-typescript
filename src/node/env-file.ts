import type { FileHandle } from "node:fs/promises";
import { openSubPath } from "./open-subpath.js";

const maxLineBytes = 64 * 1024;

async function* lines(file: FileHandle, signal?: AbortSignal): AsyncGenerator<string> {
  const chunk = Buffer.allocUnsafe(8192);
  let pending = Buffer.alloc(0);
  for (;;) {
    signal?.throwIfAborted();
    const { bytesRead } = await file.read(chunk, 0, chunk.length, null);
    if (bytesRead === 0) {
      if (pending.length > 0) yield pending.toString("utf8").replace(/\r$/, "");
      return;
    }
    const data = Buffer.concat([pending, chunk.subarray(0, bytesRead)]);
    let start = 0;
    for (;;) {
      const end = data.indexOf(10, start);
      if (end < 0) break;
      if (end - start >= maxLineBytes) throw new Error("environment file line is too long");
      yield data.subarray(start, end).toString("utf8").replace(/\r$/, "");
      start = end + 1;
    }
    pending = Buffer.from(data.subarray(start));
    if (pending.length >= maxLineBytes) throw new Error("environment file line is too long");
  }
}

export async function readEnvFile(volumePath: string, path: string, key: string, signal?: AbortSignal): Promise<string> {
  const file = await openSubPath(volumePath, path);
  try {
    if (!(await file.stat()).isFile()) throw new Error("environment file must be a regular file");
    let name: string | undefined;
    let lineNumber = 0;
    let startLine = 0;
    let parts: string[] = [];
    for await (const raw of lines(file, signal)) {
      lineNumber++;
      let value = raw;
      if (name === undefined) {
        const line = raw.replace(/^[ \t]+/, "");
        if (line === "" || line.startsWith("#")) continue;
        const equal = line.indexOf("=");
        if (equal < 1) throw new Error("invalid environment file assignment");
        name = line.slice(0, equal);
        if (/[ \t]$/.test(name)) throw new Error("invalid whitespace before environment assignment");
        value = line.slice(equal + 1);
        if (/^[ \t]/.test(value)) {
          if (name === key) return "";
          name = undefined;
          continue;
        }
        if (!value.startsWith("'")) throw new Error("environment file values must use single quotes");
        value = value.slice(1);
        startLine = lineNumber;
        parts = [];
      }
      const close = value.indexOf("'");
      if (close < 0) {
        if (name === key) parts.push(value);
        continue;
      }
      const after = value.slice(close + 1).replace(/^[ \t]+/, "");
      if (after !== "" && !after.startsWith("#")) throw new Error("unexpected content after environment value");
      if (name === key) return [...parts, value.slice(0, close)].join("\n");
      name = undefined;
    }
    if (name !== undefined) throw new Error("unclosed environment value at line " + startLine);
    return "";
  } finally {
    await file.close();
  }
}
