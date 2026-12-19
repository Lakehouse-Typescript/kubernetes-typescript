import { record } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";

export function podActiveDeadline(pod: KubernetesObject): number | undefined {
  const seconds = record(pod.spec)?.activeDeadlineSeconds;
  const start = record(pod.status)?.startTime;
  if (typeof seconds !== "number" || !Number.isSafeInteger(seconds) || seconds < 0 ||
      seconds > 2_147_483_647 || typeof start !== "string") return undefined;
  const startTime = Date.parse(start);
  return Number.isFinite(startTime) ? startTime + seconds * 1_000 : undefined;
}
