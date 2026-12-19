import { record, records } from "../api/json.js";
import type { ResourceRegistry } from "../api/resources.js";
import type { ObjectStore } from "./object-store.js";

export async function allowsClaimReference(
  store: ObjectStore, registry: Pick<ResourceRegistry, "getByPlural">, sourceNamespace: string, targetNamespace: string,
  targetName: string, targetGroup: string, targetKind: string,
): Promise<boolean> {
  if (sourceNamespace === targetNamespace) return true;
  const group = "gateway.networking.k8s.io";
  const resource = registry.getByPlural("referencegrants", group, "v1beta1") ??
    registry.getByPlural("referencegrants", group, "v1");
  if (resource === undefined) return false;
  return (await store.list(resource, targetNamespace)).items.some((grant) => {
    if (grant.metadata.deletionTimestamp !== undefined) return false;
    const spec = record(grant.spec) ?? {};
    return records(spec.from).some((from) => (from.group ?? "") === "" &&
      from.kind === "PersistentVolumeClaim" && from.namespace === sourceNamespace) &&
      records(spec.to).some((to) => (to.group ?? "") === targetGroup && to.kind === targetKind &&
        (to.name === undefined || to.name === "" || to.name === targetName));
  });
}
