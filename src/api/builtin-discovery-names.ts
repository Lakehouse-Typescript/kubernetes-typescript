// Names exposed by the Kubernetes built-in resource storage implementations.
const shortNames: Record<string, Record<string, string[]>> = {
  apps: { deployments: ["deploy"], daemonsets: ["ds"], statefulsets: ["sts"], replicasets: ["rs"] },
  autoscaling: { horizontalpodautoscalers: ["hpa"] },
  batch: { cronjobs: ["cj"] },
  "certificates.k8s.io": { certificatesigningrequests: ["csr"] },
  "networking.k8s.io": { ingresses: ["ing"], networkpolicies: ["netpol"] },
  "policy": { poddisruptionbudgets: ["pdb"] },
  "storage.k8s.io": { storageclasses: ["sc"] },
  "scheduling.k8s.io": { priorityclasses: ["pc"] },
};

const allCategory: Record<string, ReadonlySet<string>> = {
  "": new Set(["pods", "services", "replicationcontrollers"]),
  apps: new Set(["deployments", "daemonsets", "statefulsets", "replicasets"]),
  autoscaling: new Set(["horizontalpodautoscalers"]),
  batch: new Set(["jobs", "cronjobs"]),
};

export function builtinDiscoveryNames(group: string, plural: string): {
  shortNames?: string[];
  categories?: string[];
} {
  const aliases = shortNames[group]?.[plural];
  return {
    ...(aliases === undefined ? {} : { shortNames: [...aliases] }),
    ...(allCategory[group]?.has(plural) ? { categories: ["all"] } : {}),
  };
}
