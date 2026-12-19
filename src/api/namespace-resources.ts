import type { KubernetesObject } from "./types.js";

export interface NamespaceRemoteResource {
  group: string;
  version: string;
  plural: string;
  verbs: string[];
}

export interface NamespaceResourceDiscovery {
  resources: NamespaceRemoteResource[];
  discoveryErrors: string[];
  parsingErrors: string[];
}

export interface NamespaceResourceClient {
  discoverNamespacedResources(): Promise<NamespaceResourceDiscovery>;
  listNamespacedResource(resource: NamespaceRemoteResource, namespace: string): Promise<KubernetesObject[]>;
  deleteNamespacedCollection(resource: NamespaceRemoteResource, namespace: string): Promise<boolean>;
  deleteNamespacedResource(resource: NamespaceRemoteResource, namespace: string, object: KubernetesObject): Promise<void>;
}
