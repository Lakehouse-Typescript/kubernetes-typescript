import { isRecord, type KubernetesObject } from "./types.js";

export function dropDisabledGroupPreemptionPolicy(object: KubernetesObject, previous?: KubernetesObject): void {
  const spec = object.spec;
  if (!isRecord(spec)) return;
  const oldSpec = previous?.spec;
  if (object.kind === "PodGroup" || object.kind === "CompositePodGroup") {
    if (!isRecord(oldSpec) || oldSpec.preemptionPolicy == null) delete spec.preemptionPolicy;
    return;
  }
  if (object.kind !== "Workload") return;

  const visit = (parent: Record<string, unknown>, oldParent: unknown): void => {
    for (const field of ["podGroupTemplates", "compositePodGroupTemplates"]) {
      const templates = parent[field];
      if (!Array.isArray(templates)) continue;
      const oldTemplates = isRecord(oldParent) && Array.isArray(oldParent[field]) ? oldParent[field] : [];
      const oldByName = new Map(oldTemplates.filter(isRecord).map((template) => [template.name, template]));
      for (const template of templates) {
        if (!isRecord(template)) continue;
        const old = oldByName.get(template.name);
        if (old?.preemptionPolicy == null) delete template.preemptionPolicy;
        if (field === "compositePodGroupTemplates") visit(template, old);
      }
    }
  };
  visit(spec, oldSpec);
}
