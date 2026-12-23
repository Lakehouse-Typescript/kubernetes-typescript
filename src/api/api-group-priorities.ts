// Upstream's groupPriorityMinimum values. Clients take the first group in discovery that has the resource they ask for,
// so the built-in groups come before custom resources that use the same names.
const builtinPriorities: Readonly<Record<string, number>> = {
  "apiregistration.k8s.io": 18_000,
  apps: 17_800,
  "events.k8s.io": 17_750,
  "authentication.k8s.io": 17_700,
  "authorization.k8s.io": 17_600,
  autoscaling: 17_500,
  batch: 17_400,
  "certificates.k8s.io": 17_300,
  "networking.k8s.io": 17_200,
  policy: 17_100,
  "rbac.authorization.k8s.io": 17_000,
  "storage.k8s.io": 16_800,
  "admissionregistration.k8s.io": 16_700,
  "apiextensions.k8s.io": 16_700,
  "scheduling.k8s.io": 16_600,
  "coordination.k8s.io": 16_500,
  "node.k8s.io": 16_300,
  "discovery.k8s.io": 16_200,
  "resource.k8s.io": 16_200,
  "flowcontrol.apiserver.k8s.io": 16_100,
  "internal.apiserver.k8s.io": 16_000,
  "storagemigration.k8s.io": 15_800,
  "lifecycle.k8s.io": 15_700,
  "metrics.k8s.io": 100,
};
const customResourcePriority = 1_000;

export function apiGroupPriority(group: string): number {
  return Object.hasOwn(builtinPriorities, group) ? builtinPriorities[group]! : customResourcePriority;
}
