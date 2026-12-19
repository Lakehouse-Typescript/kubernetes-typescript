import type { ServerResponse } from "node:http";

export async function writeWatchChunk(response: ServerResponse, chunk: string | Buffer, signal: AbortSignal): Promise<boolean> {
  if (signal.aborted || response.writableEnded || response.destroyed) return false;
  if (response.write(chunk)) return true;
  return new Promise((resolve, reject) => {
    const cleanup = (): void => {
      response.removeListener("drain", onDrain);
      response.removeListener("close", onClose);
      response.removeListener("error", onError);
      signal.removeEventListener("abort", onClose);
    };
    const onDrain = (): void => { cleanup(); resolve(true); };
    const onClose = (): void => { cleanup(); resolve(false); };
    const onError = (error: Error): void => { cleanup(); reject(error); };
    response.once("drain", onDrain);
    response.once("close", onClose);
    response.once("error", onError);
    signal.addEventListener("abort", onClose, { once: true });
    if (signal.aborted || response.destroyed) onClose();
  });
}
