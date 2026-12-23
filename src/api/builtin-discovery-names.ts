// Names exposed by the Kubernetes built-in resource storage implementations.
const shortNames: Record<string, Record<string, string[]>> = {
  apps: { deployments: ["deploy"], daemonsets: ["ds"], statefulsets: ["sts"], replicasets: ["rs"] },
  autoscaling: { horizontalpodautoscalers: ["hpa"] },
  batch: { cronjobs: ["cj"] },
  "apiextensions.k8s.io": { customresourcedefinitions: ["crd", "crds"] },
  "certificates.k8s.io": { certificatesigningrequests: ["csr"] },
  "events.k8s.io": { events: ["ev"] },
  "networking.k8s.io": { ingresses: ["ing"], ipaddresses: ["ip"], networkpolicies: ["netpol"] },
  "policy": { poddisruptionbudgets: ["pdb"] },
  "storage.k8s.io": { storageclasses: ["sc"], volumeattributesclasses: ["vac"] },
  "scheduling.k8s.io": { priorityclasses: ["pc"] },
};

const allCategory: Record<string, ReadonlySet<string>> = {
  "": new Set(["pods", "services", "replicationcontrollers"]),
  apps: new Set(["deployments", "daemonsets", "statefulsets", "replicasets"]),
  autoscaling: new Set(["horizontalpodautoscalers"]),
  batch: new Set(["jobs", "cronjobs"]),
};

const apiExtensionsCategory: Record<string, ReadonlySet<string>> = {
  "admissionregistration.k8s.io": new Set(["mutatingadmissionpolicies", "mutatingadmissionpolicybindings", "mutatingwebhookconfigurations",
    "validatingadmissionpolicies", "validatingadmissionpolicybindings", "validatingwebhookconfigurations"]),
  "apiextensions.k8s.io": new Set(["customresourcedefinitions"]),
  "apiregistration.k8s.io": new Set(["apiservices"]),
};

export function builtinDiscoveryNames(group: string, plural: string): {
  shortNames?: string[];
  categories?: string[];
} {
  const aliases = shortNames[group]?.[plural];
  return {
    ...(aliases === undefined ? {} : { shortNames: [...aliases] }),
    ...(allCategory[group]?.has(plural) ? { categories: ["all"] } : {}),
    ...(apiExtensionsCategory[group]?.has(plural) ? { categories: ["api-extensions"] } : {}),
  };
}
