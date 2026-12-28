import { createServer, request as httpRequest, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";

export type EtcdFault =
  // Lose the request before etcd receives it.
  | "drop-request"
  // Lose the response after etcd has applied the request.
  | "drop-response";

interface PlannedFault {
  path: string;
  fault: EtcdFault;
  before?: () => Promise<unknown>;
}

// Forward requests to an etcd gateway and lose chosen ones.
export class EtcdFaultProxy {
  private readonly server: Server;
  private readonly faults: PlannedFault[] = [];
  private readonly watches = new Set<ServerResponse>();
  private frozen = false;
  readonly requests: Array<{ path: string; body: string }> = [];

  constructor(private readonly target: string) {
    this.server = createServer((request, response) => {
      void this.handle(request, response).catch(() => request.socket.destroy());
    });
  }

  async listen(): Promise<string> {
    await new Promise<void>((resolve) => this.server.listen(0, "127.0.0.1", resolve));
    return `http://127.0.0.1:${(this.server.address() as AddressInfo).port}`;
  }

  async close(): Promise<void> {
    this.server.closeAllConnections();
    await new Promise<void>((resolve) => this.server.close(() => resolve()));
  }

  // The callback runs after etcd has handled the request and before the client notices the failure.
  failNext(path: string, fault: EtcdFault, before?: () => Promise<unknown>): void {
    this.faults.push({ path, fault, before });
  }

  count(path: string): number {
    return this.requests.filter((request) => request.path === path).length;
  }

  get openWatches(): number { return this.watches.size; }

  // Behave like a partitioned or stopped member: keep every connection open and answer nothing.
  freeze(): void { this.frozen = true; }

  // Answer new requests again. Those received while frozen stay lost.
  thaw(): void { this.frozen = false; }

  cutWatches(): void {
    for (const watch of this.watches) watch.socket?.destroy();
  }

  private async handle(request: IncomingMessage, response: ServerResponse): Promise<void> {
    const chunks: Buffer[] = [];
    for await (const chunk of request) chunks.push(chunk as Buffer);
    const path = request.url ?? "";
    const body = Buffer.concat(chunks);
    this.requests.push({ path, body: body.toString("utf8") });
    if (this.frozen) return;
    // Write failures target the commit, even when a read-only transaction checks for unchanged objects first.
    const readOnly = path === "/v3/kv/txn" && !body.includes('"request_put"') && !body.includes('"request_delete_range"');
    const index = readOnly ? -1 : this.faults.findIndex((fault) => fault.path === path);
    const planned = index < 0 ? undefined : this.faults.splice(index, 1)[0];
    if (planned?.fault === "drop-request") {
      await planned.before?.();
      request.socket.destroy();
      return;
    }
    const upstream = httpRequest(this.target + path, { method: "POST", headers: { "content-type": "application/json" } });
    upstream.on("error", () => request.socket.destroy());
    response.on("close", () => { this.watches.delete(response); upstream.destroy(); });
    const received = new Promise<IncomingMessage>((resolve) => upstream.once("response", resolve));
    upstream.end(body);
    const answer = await received;
    answer.on("error", () => request.socket.destroy());
    if (path === "/v3/watch") {
      this.watches.add(response);
      response.writeHead(answer.statusCode ?? 502, { "content-type": "application/json" });
      answer.on("data", (chunk: Buffer) => { if (!this.frozen) response.write(chunk); });
      answer.on("end", () => { if (!this.frozen) response.end(); });
      return;
    }
    const parts: Buffer[] = [];
    for await (const chunk of answer) parts.push(chunk as Buffer);
    if (planned?.fault === "drop-response") {
      await planned.before?.();
      request.socket.destroy();
      return;
    }
    if (this.frozen) return;
    response.writeHead(answer.statusCode ?? 502, { "content-type": "application/json" });
    response.end(Buffer.concat(parts));
  }
}
