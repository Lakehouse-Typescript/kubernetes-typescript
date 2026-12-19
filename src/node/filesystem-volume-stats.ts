import type { BigIntStatsFs } from "node:fs";
import { statfs } from "node:fs/promises";

export class FilesystemVolumeStats {
  private readonly pending = new Map<string, Promise<BigIntStatsFs>>();

  async collect(path: string): Promise<{
    capacityBytes: bigint; availableBytes: bigint; usedBytes: bigint; inodes: bigint; inodesFree: bigint; inodesUsed: bigint;
  }> {
    let operation = this.pending.get(path);
    if (operation === undefined) {
      operation = statfs(path, { bigint: true }).finally(() => this.pending.delete(path));
      this.pending.set(path, operation);
    }
    let timer: NodeJS.Timeout | undefined;
    try {
      const info = await Promise.race([operation, new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error(`Volume statistics timed out for ${path}`)), 10_000);
        timer.unref();
      })]);
      return {
        capacityBytes: info.blocks * info.bsize,
        availableBytes: info.bavail * info.bsize,
        usedBytes: (info.blocks > info.bfree ? info.blocks - info.bfree : 0n) * info.bsize,
        inodes: info.files, inodesFree: info.ffree,
        inodesUsed: info.files > info.ffree ? info.files - info.ffree : 0n,
      };
    } finally {
      if (timer !== undefined) clearTimeout(timer);
    }
  }
}
