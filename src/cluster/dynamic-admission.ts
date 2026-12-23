import { isDeepStrictEqual } from "node:util";
import type { ResourceDefinition } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";

/**
 * Admission policies and webhooks for objects that a controller writes without an API request. They apply to controllers
 * as they do to everyone else: a rule about Pods has to hold for the Pods of a ReplicaSet too.
 */
export interface DynamicAdmission {
  /** False while no policy or webhook exists, so an ordinary write skips the extra work. */
  enabled(): Promise<boolean>;
  /** Returns the object to store. Policies and webhooks can change it, and then need the built-in defaults again. */
  admitCreate(
    resource: ResourceDefinition, object: KubernetesObject, applyDefaults: (object: KubernetesObject) => Promise<void>,
  ): Promise<KubernetesObject>;
  admitUpdate(
    resource: ResourceDefinition, object: KubernetesObject, current: KubernetesObject, subresource: string | undefined,
  ): Promise<KubernetesObject>;
  admitBinding(resource: ResourceDefinition, pod: KubernetesObject): Promise<void>;
  admitDelete(resource: ResourceDefinition, current: KubernetesObject): Promise<void>;
}

/** Controllers often save a status through a plain update. Policies must see that write as the status subresource. */
export function writtenSubresource(resource: ResourceDefinition, object: KubernetesObject, current: KubernetesObject): string | undefined {
  if (resource.subresources?.includes("status") !== true || isDeepStrictEqual(object.status, current.status)) return undefined;
  const withoutStatus = (value: KubernetesObject): unknown => ({
    ...value, status: undefined, metadata: { ...value.metadata, resourceVersion: undefined, managedFields: undefined },
  });
  return isDeepStrictEqual(withoutStatus(object), withoutStatus(current)) ? "status" : undefined;
}
