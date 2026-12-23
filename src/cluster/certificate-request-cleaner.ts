import { X509Certificate } from "node:crypto";
import { ApiError } from "../api/errors.js";
import { records } from "../api/json.js";
import type { ResourceDefinition } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";

const finishedExpirationMs = 60 * 60_000;
const pendingExpirationMs = 24 * 60 * 60_000;

function olderThan(value: unknown, ageMs: number, now: number): boolean {
  const time = typeof value === "string" ? Date.parse(value) : Number.NaN;
  return Number.isFinite(time) && now - time > ageMs;
}

function certificateExpired(value: string, now: number): boolean {
  try {
    return Date.parse(new X509Certificate(Buffer.from(value, "base64")).validTo) < now;
  } catch {
    return false;
  }
}

export function certificateRequestIsObsolete(object: KubernetesObject, now: number): boolean {
  const certificate = typeof object.status?.certificate === "string" ? object.status.certificate : "";
  const conditions = records(object.status?.conditions);
  if (conditions.length === 0) return olderThan(object.metadata.creationTimestamp, pendingExpirationMs, now);
  return conditions.some(({ type, lastUpdateTime }) => {
    if (type === "Denied" || type === "Failed") return olderThan(lastUpdateTime, finishedExpirationMs, now);
    if (type !== "Approved") return false;
    return certificate === "" ? olderThan(lastUpdateTime, pendingExpirationMs, now)
      : olderThan(lastUpdateTime, finishedExpirationMs, now) || certificateExpired(certificate, now);
  });
}

// Kubelets create a request for every rotation, so finished and abandoned requests must not pile up.
export async function cleanCertificateRequests(
  store: ObjectStore, resource: ResourceDefinition, onError: (error: unknown) => void, now = Date.now(),
): Promise<void> {
  for (const object of (await store.list(resource)).items) {
    const { name, resourceVersion, finalizers = [], deletionTimestamp } = object.metadata;
    if (name === undefined || deletionTimestamp !== undefined || !certificateRequestIsObsolete(object, now)) continue;
    try {
      if (finalizers.length === 0) await store.delete(resource, undefined, name, resourceVersion);
      else {
        const deleting = structuredClone(object);
        deleting.metadata.deletionTimestamp = new Date(now).toISOString();
        deleting.metadata.deletionGracePeriodSeconds = 0;
        await store.update(resource, deleting, resourceVersion);
      }
    } catch (error) {
      if (!(error instanceof ApiError) || !["Conflict", "NotFound"].includes(error.reason)) onError(error);
    }
  }
}
