import { constants } from "node:fs";
import { open, readdir, realpath, stat } from "node:fs/promises";
import type { IncomingMessage, ServerResponse } from "node:http";
import { extname, isAbsolute, join, relative, resolve, sep } from "node:path";
import { pipeline } from "node:stream/promises";

function inside(root: string, path: string): boolean {
  const part = relative(root, path);
  return part !== ".." && !part.startsWith(".." + sep) && !isAbsolute(part);
}

function escapeHTML(value: string): string {
  return value.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
}

function contentType(path: string): string {
  const types: Record<string, string> = {
    ".html": "text/html; charset=utf-8", ".htm": "text/html; charset=utf-8", ".txt": "text/plain; charset=utf-8",
    ".log": "text/plain; charset=utf-8", ".json": "application/json", ".css": "text/css; charset=utf-8",
    ".js": "text/javascript; charset=utf-8", ".gz": "application/gzip",
  };
  return types[extname(path).toLowerCase()] ?? "application/octet-stream";
}

function redirect(response: ServerResponse, path: string, search: string): void {
  response.writeHead(301, { location: path + search }).end();
}

function range(value: string, size: number): { start: number; end: number } | undefined {
  const match = /^bytes=(\d*)-(\d*)$/.exec(value);
  if (match === null || (!match[1] && !match[2]) || size === 0) return undefined;
  const start = match[1] ? Number(match[1]) : Math.max(0, size - Number(match[2]));
  const end = match[1] && match[2] ? Math.min(size - 1, Number(match[2])) : size - 1;
  return Number.isSafeInteger(start) && Number.isSafeInteger(end) && start >= 0 && start <= end && start < size
    ? { start, end } : undefined;
}

export async function serveSystemLogs(
  request: IncomingMessage, response: ServerResponse, url: URL, directory: string,
): Promise<void> {
  try {
    if (url.pathname === "/logs") { redirect(response, "/logs/", url.search); return; }
    if (url.pathname.endsWith("/index.html")) {
      redirect(response, url.pathname.slice(0, -"index.html".length), url.search);
      return;
    }
    let path: string;
    try { path = decodeURIComponent(url.pathname.slice("/logs/".length)); }
    catch { response.writeHead(400).end(); return; }
    if (path.includes("\0") || path.includes("\\") || path.split("/").includes("..")) {
      response.writeHead(400).end();
      return;
    }
    const root = await realpath(directory);
    const candidate = resolve(root, path);
    if (!inside(root, candidate)) { response.writeHead(403).end(); return; }
    const file = await realpath(candidate);
    if (!inside(root, file)) { response.writeHead(403).end(); return; }
    const info = await stat(file);
    if (info.isDirectory()) {
      if (!url.pathname.endsWith("/")) { redirect(response, url.pathname + "/", url.search); return; }
      let index: string | undefined;
      try {
        const candidateIndex = await realpath(join(file, "index.html"));
        if (inside(root, candidateIndex) && (await stat(candidateIndex)).isFile()) index = candidateIndex;
      } catch { /* A directory without an index is listed. */ }
      if (index !== undefined) {
        await serveFile(request, response, index);
        return;
      }
      const entries = await readdir(file, { withFileTypes: true });
      entries.sort((a, b) => a.name < b.name ? -1 : a.name > b.name ? 1 : 0);
      const links = entries.map((entry) => {
        const name = entry.name + (entry.isDirectory() ? "/" : "");
        const href = encodeURIComponent(entry.name) + (entry.isDirectory() ? "/" : "");
        return `<a href="${escapeHTML(href)}">${escapeHTML(name)}</a>\n`;
      }).join("");
      response.writeHead(200, { "content-type": "text/html; charset=utf-8" })
        .end("<!doctype html><meta charset=\"utf-8\"><pre>" + links + "</pre>\n");
      return;
    }
    if (!info.isFile()) { response.writeHead(404).end(); return; }
    if (url.pathname.endsWith("/")) { redirect(response, url.pathname.slice(0, -1), url.search); return; }
    await serveFile(request, response, file);
  } catch (error) {
    if (response.headersSent || response.destroyed) { response.destroy(); return; }
    const code = (error as NodeJS.ErrnoException).code;
    response.writeHead(code === "ENOENT" || code === "ENOTDIR" ? 404 : code === "EACCES" || code === "EPERM" ? 403 : 500).end();
  }
}

async function serveFile(request: IncomingMessage, response: ServerResponse, path: string): Promise<void> {
  const handle = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW);
  try {
    const info = await handle.stat();
    if (!info.isFile()) { response.writeHead(404).end(); return; }
    const modified = Math.floor(info.mtimeMs / 1000) * 1000;
    response.setHeader("last-modified", new Date(modified).toUTCString());
    response.setHeader("accept-ranges", "bytes");
    const since = request.headers["if-modified-since"];
    if (since !== undefined && Number.isFinite(Date.parse(since)) && modified <= Date.parse(since)) {
      response.writeHead(304).end();
      return;
    }
    let selection: { start: number; end: number } | undefined;
    const requestedRange = request.headers.range;
    const ifRange = request.headers["if-range"];
    if (requestedRange !== undefined && (ifRange === undefined || (typeof ifRange === "string" &&
        Number.isFinite(Date.parse(ifRange)) && modified <= Date.parse(ifRange)))) {
      selection = range(requestedRange, info.size);
      if (selection === undefined) {
        response.writeHead(416, { "content-range": "bytes */" + info.size }).end();
        return;
      }
      response.setHeader("content-range", `bytes ${selection.start}-${selection.end}/${info.size}`);
    }
    response.writeHead(selection === undefined ? 200 : 206, { "content-type": contentType(path),
      "content-length": selection === undefined ? info.size : selection.end - selection.start + 1 });
    if (info.size === 0) { response.end(); return; }
    // Logs grow while they are read, and nothing may follow the announced length on this connection.
    await pipeline(handle.createReadStream({ start: 0, end: info.size - 1, ...selection, autoClose: false }), response);
  } finally { await handle.close(); }
}
