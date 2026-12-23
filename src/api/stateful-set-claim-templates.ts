import { defaultPersistentVolumeSpec, persistentVolumeClaimSpecCauses } from "./persistent-volume-validation.js";
import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";

/** Volume claim templates with the type, phase and volume mode that upstream reports for them. */
export function defaultClaimTemplates(templates: unknown): unknown {
  if (!Array.isArray(templates)) return templates;
  return templates.map((template: unknown) => {
    if (!isRecord(template)) return template;
    const claim = {
      ...template, apiVersion: "v1", kind: "PersistentVolumeClaim",
      ...(isRecord(template.spec) ? { spec: { ...template.spec } } : { spec: {} }),
    } as unknown as KubernetesObject;
    defaultPersistentVolumeSpec(claim);
    claim.status = { ...claim.status, phase: claim.status?.phase || "Pending" };
    return claim;
  });
}

export function claimTemplateCauses(templates: unknown): StatusCause[] {
  if (!Array.isArray(templates)) return [];
  return templates.flatMap((template: unknown, index) => isRecord(template)
    ? persistentVolumeClaimSpecCauses(isRecord(template.spec) ? template.spec : {}, `spec.volumeClaimTemplates[${index}].spec`)
    : []);
}
