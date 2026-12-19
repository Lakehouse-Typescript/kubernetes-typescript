import { appendFile, chmod, mkdir, rename, rm, stat } from "node:fs/promises";
import { dirname } from "node:path";
import { KubeconfigWebhookClient } from "../auth/token-webhook.js";

export interface AuditEventSinkOptions {
  logPath?: string;
  logMaxSizeBytes?: number;
  logMaxBackups?: number;
  webhookConfigFile?: string;
  webhookTimeoutMs?: number;
  webhookBatchSize?: number;
  webhookBufferSize?: number;
  webhookMaxWaitMs?: number;
  webhookInitialBackoffMs?: number;
}

function isMissingFile(error: unknown): boolean {
  return typeof error === "object" && error !== null && "code" in error && error.code === "ENOENT";
}

async function fileSize(path: string): Promise<number> {
  try {
    return (await stat(path)).size;
  } catch (error) {
    if (isMissingFile(error)) return 0;
    throw error;
  }
}

async function renameIfPresent(source: string, destination: string): Promise<void> {
  try {
    await rename(source, destination);
  } catch (error) {
    if (!isMissingFile(error)) throw error;
  }
}

export class AuditEventSinks {
  private readonly logPath: string | undefined;
  private readonly logMaxSizeBytes: number;
  private readonly logMaxBackups: number;
  private readonly webhook: KubeconfigWebhookClient | undefined;
  private readonly webhookBatchSize: number;
  private readonly webhookBufferSize: number;
  private readonly webhookMaxWaitMs: number;
  private readonly webhookInitialBackoffMs: number;
  private readonly webhookQueue: Array<Record<string, unknown>> = [];
  private fileQueue: Promise<void> = Promise.resolve();
  private webhookFlush: Promise<boolean> | undefined;
  private webhookTimer: NodeJS.Timeout | undefined;
  private webhookBackoffMs: number;
  private closed = false;

  constructor(options: AuditEventSinkOptions) {
    this.logPath = options.logPath;
    this.logMaxSizeBytes = options.logMaxSizeBytes ?? 100 * 1024 * 1024;
    this.logMaxBackups = options.logMaxBackups ?? 10;
    this.webhook = options.webhookConfigFile === undefined
      ? undefined
      : new KubeconfigWebhookClient(options.webhookConfigFile, options.webhookTimeoutMs ?? 10_000);
    this.webhookBatchSize = options.webhookBatchSize ?? 400;
    this.webhookBufferSize = options.webhookBufferSize ?? 10_000;
    this.webhookMaxWaitMs = options.webhookMaxWaitMs ?? 30_000;
    this.webhookInitialBackoffMs = options.webhookInitialBackoffMs ?? 1_000;
    this.webhookBackoffMs = this.webhookInitialBackoffMs;
    if (!Number.isSafeInteger(this.logMaxSizeBytes) || this.logMaxSizeBytes < 1) {
      throw new Error("audit log maximum size must be a positive integer");
    }
    if (!Number.isSafeInteger(this.logMaxBackups) || this.logMaxBackups < 0) {
      throw new Error("audit log maximum backups must be a non-negative integer");
    }
    if (!Number.isSafeInteger(this.webhookBatchSize) || this.webhookBatchSize < 1) {
      throw new Error("audit webhook batch size must be a positive integer");
    }
    if (!Number.isSafeInteger(this.webhookBufferSize) || this.webhookBufferSize < this.webhookBatchSize) {
      throw new Error("audit webhook buffer size must be greater than or equal to its batch size");
    }
    if (!Number.isSafeInteger(this.webhookMaxWaitMs) || this.webhookMaxWaitMs < 1) {
      throw new Error("audit webhook batch maximum wait must be a positive integer");
    }
    if (!Number.isSafeInteger(this.webhookInitialBackoffMs) || this.webhookInitialBackoffMs < 1) {
      throw new Error("audit webhook initial backoff must be a positive integer");
    }
  }

  record(event: Record<string, unknown>): void {
    if (this.closed) return;
    if (this.logPath !== undefined) {
      const path = this.logPath;
      const line = JSON.stringify(event) + "\n";
      this.fileQueue = this.fileQueue.then(() => this.writeLogLine(path, line)).catch((error: unknown) => {
        console.error("audit log file write failed", error instanceof Error ? error.message : error);
      });
    }
    if (this.webhook !== undefined) this.enqueueWebhookEvent(event);
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    if (this.webhookTimer !== undefined) clearTimeout(this.webhookTimer);
    this.webhookTimer = undefined;
    await this.fileQueue;
    if (this.webhookFlush !== undefined) await this.webhookFlush;
    while (this.webhookQueue.length > 0) {
      if (!(await this.flushWebhook())) break;
    }
  }

  private async writeLogLine(path: string, line: string): Promise<void> {
    await mkdir(dirname(path), { recursive: true });
    const currentSize = await fileSize(path);
    const lineSize = Buffer.byteLength(line, "utf8");
    if (currentSize > 0 && currentSize + lineSize > this.logMaxSizeBytes) await this.rotate(path);
    await appendFile(path, line, { encoding: "utf8", mode: 0o600 });
    await chmod(path, 0o600);
  }

  private async rotate(path: string): Promise<void> {
    if (this.logMaxBackups === 0) {
      await rm(path, { force: true });
      return;
    }
    for (let index = this.logMaxBackups - 1; index >= 1; index -= 1) {
      await renameIfPresent(path + "." + index, path + "." + (index + 1));
    }
    await renameIfPresent(path, path + ".1");
  }

  private enqueueWebhookEvent(event: Record<string, unknown>): void {
    if (this.webhookQueue.length >= this.webhookBufferSize) {
      console.error("audit webhook event buffer is full; the newest event was dropped");
      return;
    }
    this.webhookQueue.push(event);
    if (this.webhookQueue.length >= this.webhookBatchSize) {
      void this.flushWebhook();
      return;
    }
    this.scheduleWebhookFlush(this.webhookMaxWaitMs);
  }

  private scheduleWebhookFlush(delayMs: number): void {
    if (this.closed || this.webhook === undefined || this.webhookTimer !== undefined) return;
    this.webhookTimer = setTimeout(() => {
      this.webhookTimer = undefined;
      void this.flushWebhook();
    }, delayMs);
    this.webhookTimer.unref();
  }

  private async flushWebhook(): Promise<boolean> {
    if (this.webhook === undefined || this.webhookQueue.length === 0) return true;
    if (this.webhookFlush !== undefined) return this.webhookFlush;
    if (this.webhookTimer !== undefined) clearTimeout(this.webhookTimer);
    this.webhookTimer = undefined;
    const operation = this.deliverWebhookBatch();
    this.webhookFlush = operation;
    try {
      return await operation;
    } finally {
      if (this.webhookFlush === operation) this.webhookFlush = undefined;
    }
  }

  private async deliverWebhookBatch(): Promise<boolean> {
    const batch = this.webhookQueue.splice(0, this.webhookBatchSize);
    if (batch.length === 0 || this.webhook === undefined) return true;
    try {
      await this.webhook.postJson({ apiVersion: "audit.k8s.io/v1", kind: "EventList", items: batch });
      this.webhookBackoffMs = this.webhookInitialBackoffMs;
      if (this.webhookQueue.length > 0 && !this.closed) this.scheduleWebhookFlush(0);
      return true;
    } catch (error) {
      this.webhookQueue.unshift(...batch);
      console.error("audit webhook batch delivery failed", error instanceof Error ? error.message : error);
      const retryAfter = this.webhookBackoffMs;
      this.webhookBackoffMs = Math.min(this.webhookBackoffMs * 2, 30_000);
      this.scheduleWebhookFlush(retryAfter);
      return false;
    }
  }
}
