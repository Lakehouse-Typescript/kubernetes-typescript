import { createHash, randomUUID } from "node:crypto";
import { mkdir, open, rename, unlink } from "node:fs/promises";
import { dirname } from "node:path";

export function checkpointDigest(data: unknown): string {
  return createHash("sha256").update(JSON.stringify(data)).digest("hex");
}

export async function writeResourceCheckpoint(path: string, data: unknown): Promise<void> {
  const directory = dirname(path);
  await mkdir(directory, { recursive: true, mode: 0o700 });
  const temporary = path + "." + randomUUID();
  const file = await open(temporary, "wx", 0o600);
  try {
    try {
      await file.writeFile(JSON.stringify({ data, checksum: checkpointDigest(data) }));
      await file.sync();
    } finally { await file.close(); }
    await rename(temporary, path);
    const dir = await open(directory, "r");
    try { await dir.sync(); } finally { await dir.close(); }
  } catch (error) {
    try { await unlink(temporary); }
    catch (cleanupError) {
      if (!(cleanupError instanceof Error && "code" in cleanupError && cleanupError.code === "ENOENT")) {
        console.error("Resource checkpoint cleanup failed", cleanupError);
      }
    }
    throw error;
  }
}
