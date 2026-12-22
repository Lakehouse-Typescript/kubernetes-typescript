import type { ServerResponse } from "node:http";
import type { KubernetesProtobufListEncoder } from "../api/kubernetes-protobuf.js";
import { auditRequiresResponseObject, captureOwnedAuditResponseObject } from "../audit/audit-logger.js";
import { writeWatchChunk } from "./watch-response.js";

// The Kubernetes envelope contains the payload length. Keep encoded pages until
// that length is known, then write them with backpressure.
export async function writeProtobufListPages(
  response: ServerResponse, header: Record<string, unknown>, encoder: KubernetesProtobufListEncoder,
  pages: AsyncIterable<unknown[]>,
): Promise<void> {
  if (response.writableEnded || response.destroyed) return;
  if (auditRequiresResponseObject(response)) throw new Error("The audit policy requires the complete list");
  const head = response.req?.method === "HEAD";
  const chunks: Array<Buffer | undefined> = head ? [] : [encoder.header];
  let length = encoder.header.length;
  const controller = new AbortController();
  const close = (): void => controller.abort();
  response.once("close", close);
  try {
    for await (const page of pages) {
      if (controller.signal.aborted || response.writableEnded || response.destroyed) return;
      if (head) {
        length += encoder.itemsByteLength(page);
        page.length = 0;
        continue;
      }
      const chunk = encoder.encodeItems(page);
      page.length = 0;
      if (chunk.length > 0) chunks.push(chunk);
      length += chunk.length;
    }
    if (controller.signal.aborted || response.writableEnded || response.destroyed) return;
    const prefix = encoder.envelopePrefix(length);
    captureOwnedAuditResponseObject(response, header);
    response.statusCode = 200;
    response.setHeader("content-type", "application/vnd.kubernetes.protobuf");
    response.setHeader("cache-control", "no-cache, private");
    response.setHeader("content-length", String(prefix.length + length));
    if (head) { response.end(); return; }
    if (!await writeWatchChunk(response, prefix, controller.signal)) return;
    for (let index = 0; index < chunks.length; index++) {
      const chunk = chunks[index];
      chunks[index] = undefined;
      if (chunk !== undefined && !await writeWatchChunk(response, chunk, controller.signal)) return;
    }
    response.end();
  } finally {
    chunks.length = 0;
    response.removeListener("close", close);
  }
}
