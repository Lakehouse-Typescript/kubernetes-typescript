import { createHash } from "node:crypto";

export function csiAttachmentName(volumeHandle: string, driver: string, nodeName: string): string {
  return "csi-" + createHash("sha256").update(volumeHandle + driver + nodeName).digest("hex");
}
