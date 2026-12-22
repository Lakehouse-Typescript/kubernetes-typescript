import { record } from "../api/json.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";

function creationTime(value: unknown): bigint | undefined {
  if (typeof value !== "string") return undefined;
  const milliseconds = Date.parse(value);
  if (!Number.isFinite(milliseconds)) return undefined;
  const fraction = /\.(\d+)(?=Z|[+-]\d{2}:\d{2}$)/.exec(value)?.[1] ?? "";
  return BigInt(milliseconds) * 1_000_000n + BigInt(fraction.padEnd(9, "0").slice(3, 9));
}

export class DefaultIngressClassAdmission {
  constructor(private readonly store: ObjectStore, private readonly registry: ResourceRegistry) {}

  async mutateForCreate(resource: ResourceDefinition, ingress: KubernetesObject): Promise<void> {
    if (resource.group !== "networking.k8s.io" || resource.plural !== "ingresses" ||
      resource.customResourceDefinition !== undefined) return;
    const spec = record(ingress.spec) ?? {};
    if (spec.ingressClassName !== undefined && spec.ingressClassName !== null ||
      Object.hasOwn(ingress.metadata.annotations ?? {}, "kubernetes.io/ingress.class")) return;
    const classes = this.registry.getByPlural("ingressclasses", "networking.k8s.io", "v1");
    if (classes === undefined) return;
    const defaults = (await this.store.list(classes)).items.filter((item): item is KubernetesObject & {
      metadata: KubernetesObject["metadata"] & { name: string };
    } => item.metadata.annotations?.["ingressclass.kubernetes.io/is-default-class"] === "true" &&
      typeof item.metadata.name === "string");
    defaults.sort((left, right) => {
      const a = creationTime(left.metadata.creationTimestamp), b = creationTime(right.metadata.creationTimestamp);
      if (a !== b) {
        if (a === undefined) return 1;
        if (b === undefined) return -1;
        return a > b ? -1 : 1;
      }
      const leftName = left.metadata.name, rightName = right.metadata.name;
      return leftName < rightName ? -1 : leftName > rightName ? 1 : 0;
    });
    const name = defaults[0]?.metadata.name;
    if (name !== undefined) ingress.spec = { ...spec, ingressClassName: name };
  }
}
