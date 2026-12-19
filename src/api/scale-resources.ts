import type { KubernetesObject } from "./types.js";

export interface DiscoveredApiResource {
  group: string;
  version: string;
  plural: string;
  kind: string;
}

export interface ScaleResourceClient {
  resolveScaleResource(reference: Record<string, unknown>): Promise<DiscoveredApiResource | undefined>;
  resolveMetricResource(reference: Record<string, unknown>): Promise<DiscoveredApiResource | undefined>;
  getScale(resource: DiscoveredApiResource, namespace: string, name: string): Promise<KubernetesObject | undefined>;
  updateScale(resource: DiscoveredApiResource, namespace: string, name: string, scale: KubernetesObject): Promise<void>;
}
