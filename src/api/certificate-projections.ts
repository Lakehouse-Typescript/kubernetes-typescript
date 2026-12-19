import { workloadPodSpec } from "./pod-defaults.js";
import { isRecord, type KubernetesObject } from "./types.js";

type CertificateProjection = "clusterTrustBundle" | "podCertificate";

function projectionSources(object: KubernetesObject | undefined): Record<string, unknown>[] {
  if (object === undefined) return [];
  const volumes = workloadPodSpec(object)?.spec.volumes;
  if (!Array.isArray(volumes)) return [];
  return volumes.flatMap((volume) => isRecord(volume) && isRecord(volume.projected) && Array.isArray(volume.projected.sources)
    ? volume.projected.sources.filter(isRecord) : []);
}

export function dropDisabledCertificateProjections(
  object: KubernetesObject, previous: KubernetesObject | undefined, enabled: Record<CertificateProjection, boolean>,
): void {
  const oldSources = projectionSources(previous);
  const sources = projectionSources(object);
  for (const kind of ["clusterTrustBundle", "podCertificate"] as const) {
    if (enabled[kind] || oldSources.some((source) => source[kind] != null)) continue;
    for (const source of sources) delete source[kind];
  }
}
