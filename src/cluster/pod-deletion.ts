import type { ResourceDefinition } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";

export type PodDeletionHandler = (resource: ResourceDefinition, pod: KubernetesObject) => Promise<void>;

export interface PodDeletionRequestResult {
  handled: boolean;
  deleted: boolean;
  current?: KubernetesObject;
}

export async function requestPodDeletion(
  store: ObjectStore,
  handler: PodDeletionHandler | undefined,
  resource: ResourceDefinition,
  pod: KubernetesObject,
): Promise<PodDeletionRequestResult> {
  if (resource.kind !== "Pod" || handler === undefined) return { handled: false, deleted: false };
  const name = pod.metadata.name;
  if (typeof name !== "string") return { handled: true, deleted: true };
  const namespace = resource.namespaced ? pod.metadata.namespace : undefined;
  await handler(resource, pod);
  const current = await store.get(resource, namespace, name);
  if (current === undefined || current.metadata.uid !== pod.metadata.uid) return { handled: true, deleted: true };
  return { handled: true, deleted: false, current };
}
