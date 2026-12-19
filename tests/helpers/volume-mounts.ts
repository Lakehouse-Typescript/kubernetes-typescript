import type { PodVolumeManager } from "../../src/node/pod-volume-manager.js";

export function withoutMemoryMounts(manager: PodVolumeManager): PodVolumeManager {
  Object.assign(manager, { ensureTmpfs: async () => {} });
  return manager;
}
