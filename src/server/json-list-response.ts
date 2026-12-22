import type { ServerResponse } from "node:http";
import { setImmediate as yieldToEventLoop } from "node:timers/promises";
import { kubernetesJsonListItemNormalizer, normalizeKubernetesJsonTimes } from "../api/kubernetes-json-times.js";
import { canonicalJson } from "../api/json.js";
import { isRecord } from "../api/types.js";
import { auditRequiresResponseObject, captureOwnedAuditResponseObject } from "../audit/audit-logger.js";
import { writeWatchChunk as writeResponseChunk } from "./watch-response.js";

const targetChunkSize = 64 * 1024;

// Each page belongs to the writer and can be released as it is sent.
export async function writeJsonListPages(
  response: ServerResponse, header: Record<string, unknown>, pages: AsyncIterable<unknown[]>,
  options: { field?: "items" | "rows"; canonical?: boolean } = {},
): Promise<void> {
  if (response.writableEnded || response.destroyed) return;
  if (auditRequiresResponseObject(response)) throw new Error("The audit policy requires the complete list");
  const field = options.field ?? "items";
  const normalized = normalizeKubernetesJsonTimes({ ...header, [field]: [] });
  if (!isRecord(normalized)) throw new Error("Invalid JSON list");
  const normalizeItem = field === "items" ? kubernetesJsonListItemNormalizer(normalized) : undefined;
  delete normalized[field];
  captureOwnedAuditResponseObject(response, normalized);
  let prefix: string, suffix: string;
  if (options.canonical) {
    const keys = [...Object.keys(normalized).filter((key) => normalized[key] !== undefined), field]
      .sort((left, right) => Buffer.compare(Buffer.from(left), Buffer.from(right)));
    const position = keys.indexOf(field);
    const entries = (names: string[]): string => names.map((key) => canonicalJson(key) + ":" + canonicalJson(normalized[key])).join(",");
    const before = entries(keys.slice(0, position)), after = entries(keys.slice(position + 1));
    prefix = "{" + (before ? before + "," : "") + canonicalJson(field) + ":[";
    suffix = "]" + (after ? "," + after : "") + "}";
  } else {
    const json = JSON.stringify(normalized);
    prefix = json.slice(0, -1) + (json === "{}" ? "" : ",") + JSON.stringify(field) + ":[";
    suffix = "]}";
  }
  response.statusCode = 200;
  response.setHeader("content-type", "application/json; charset=utf-8");
  response.setHeader("cache-control", "no-cache, private");
  const controller = new AbortController();
  const head = response.req?.method === "HEAD";
  const close = (): void => controller.abort();
  response.once("close", close);
  let parts = [prefix], size = prefix.length, count = 0, workBytes = 0;
  try {
    for await (let page of pages) {
      if (controller.signal.aborted) return;
      if (head) {
        page.fill(undefined);
        continue;
      }
      if (field === "rows") {
        const value = normalizeKubernetesJsonTimes({ ...header, rows: page });
        if (!isRecord(value) || !Array.isArray(value.rows)) throw new Error("Invalid JSON table");
        page = value.rows;
      }
      for (let index = 0; index < page.length; index++) {
        const item = normalizeItem === undefined ? page[index] : normalizeItem(page[index]);
        const part = (count++ === 0 ? "" : ",") + (options.canonical ? canonicalJson(item) : JSON.stringify(item) ?? "null");
        page[index] = undefined;
        parts.push(part);
        size += part.length;
        workBytes += part.length;
        if (size >= targetChunkSize) {
          if (!await writeResponseChunk(response, parts.join(""), controller.signal)) return;
          parts = [];
          size = 0;
        }
        if (workBytes >= 1024 * 1024 || count % 256 === 0) {
          workBytes = 0;
          await yieldToEventLoop();
          if (controller.signal.aborted) return;
        }
      }
      if (controller.signal.aborted) return;
    }
    if (controller.signal.aborted) return;
    parts.push(suffix);
    if (head || await writeResponseChunk(response, parts.join(""), controller.signal)) response.end();
  } finally { response.removeListener("close", close); }
}

// The caller owns the list and its items. Written items can be released as the client reads.
export async function writeJsonList(response: ServerResponse, list: { items: unknown[] }): Promise<void> {
  if (response.writableEnded || response.destroyed) return;
  const captureAudit = auditRequiresResponseObject(response);
  if (!captureAudit) {
    const header: Record<string, unknown> = { ...list };
    delete header.items;
    try {
      await writeJsonListPages(response, header, (async function* () { yield list.items; })());
    } finally { list.items.length = 0; }
    return;
  }
  const normalized = normalizeKubernetesJsonTimes(list);
  if (!isRecord(normalized) || !Array.isArray(normalized.items)) throw new Error("Invalid JSON list");
  const items: unknown[] = normalized.items;
  if (items !== list.items) list.items.length = 0;
  const header = { ...normalized };
  delete header.items;
  captureOwnedAuditResponseObject(response, normalized);
  const jsonHeader = JSON.stringify(header);
  const prefix = jsonHeader.slice(0, -1) + (jsonHeader === "{}" ? "" : ",") + '"items":[';
  response.statusCode = 200;
  response.setHeader("content-type", "application/json; charset=utf-8");
  response.setHeader("cache-control", "no-cache, private");
  const controller = new AbortController();
  const close = (): void => controller.abort();
  response.once("close", close);
  let parts = [prefix];
  let size = prefix.length;
  try {
    for (let index = 0; index < items.length; index++) {
      const part = (index === 0 ? "" : ",") + (JSON.stringify(items[index]) ?? "null");
      parts.push(part);
      size += part.length;
      if (size >= targetChunkSize) {
        if (!await writeResponseChunk(response, parts.join(""), controller.signal)) return;
        parts = [];
        size = 0;
      }
    }
    parts.push("]}");
    if (await writeResponseChunk(response, parts.join(""), controller.signal)) response.end();
  } finally {
    response.removeListener("close", close);
  }
}
