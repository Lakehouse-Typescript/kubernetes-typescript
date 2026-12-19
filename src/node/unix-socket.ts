import { lstat, unlink } from "node:fs/promises";
import { createConnection } from "node:net";

export async function prepareUnixSocket(path: string): Promise<void> {
  let original: Awaited<ReturnType<typeof lstat>>;
  try { original = await lstat(path); }
  catch (error) {
    if (error instanceof Error && "code" in error && error.code === "ENOENT") return;
    throw error;
  }
  if (!original.isSocket()) throw new Error("Path is not a Unix socket: " + path);
  const stale = await new Promise<boolean>((resolve, reject) => {
    const socket = createConnection(path);
    socket.setTimeout(1_000);
    socket.once("connect", () => { socket.destroy(); resolve(false); });
    socket.once("timeout", () => { socket.destroy(); reject(new Error("Unix socket is busy: " + path)); });
    socket.once("error", (error: NodeJS.ErrnoException) => {
      if (error.code === "ECONNREFUSED" || error.code === "ENOENT") resolve(true);
      else reject(error);
    });
  });
  if (!stale) throw new Error("Unix socket is already in use: " + path);
  try {
    const current = await lstat(path);
    if (current.isSocket() && current.dev === original.dev && current.ino === original.ino) await unlink(path);
  } catch (error) {
    if (!(error instanceof Error && "code" in error && error.code === "ENOENT")) throw error;
  }
}
