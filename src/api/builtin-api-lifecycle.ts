// Kubernetes v1.37.0 staging/src/k8s.io/api/*/*/zz_generated.prerelease-lifecycle.go.
// Values are the deprecation and removal releases for served kinds.
export const builtinApiLifecycle: Readonly<Record<string, readonly [string, string | null]>> = {
  "admissionregistration.k8s.io/v1alpha1/MutatingAdmissionPolicy": ["1.35", "1.38"],
  "admissionregistration.k8s.io/v1alpha1/MutatingAdmissionPolicyBinding": ["1.35", "1.38"],
  "admissionregistration.k8s.io/v1beta1/MutatingAdmissionPolicy": ["1.37", "1.40"],
  "admissionregistration.k8s.io/v1beta1/MutatingAdmissionPolicyBinding": ["1.37", "1.40"],
  "certificates.k8s.io/v1beta1/ClusterTrustBundle": ["1.37", "1.40"],
  "certificates.k8s.io/v1beta1/PodCertificateRequest": ["1.37", "1.40"],
  "coordination.k8s.io/v1alpha2/LeaseCandidate": ["1.35", "1.38"],
  "coordination.k8s.io/v1beta1/LeaseCandidate": ["1.36", "1.39"],
  "resource.k8s.io/v1alpha3/DeviceTaintRule": ["1.36", "1.39"],
  "resource.k8s.io/v1beta1/DeviceClass": ["1.35", "1.38"],
  "resource.k8s.io/v1beta1/ResourceClaim": ["1.35", "1.38"],
  "resource.k8s.io/v1beta1/ResourceClaimTemplate": ["1.35", "1.38"],
  "resource.k8s.io/v1beta1/ResourceSlice": ["1.35", "1.38"],
  "resource.k8s.io/v1beta2/DeviceClass": ["1.36", "1.39"],
  "resource.k8s.io/v1beta2/ResourceClaim": ["1.36", "1.39"],
  "resource.k8s.io/v1beta2/ResourceClaimTemplate": ["1.36", "1.39"],
  "resource.k8s.io/v1beta2/ResourceSlice": ["1.36", "1.39"],
  "storagemigration.k8s.io/v1beta1/StorageVersionMigration": ["1.37", "1.40"],
};

// Kinds introduced in 1.37 according to APILifecycleIntroduced.
export const introducedIn137 = new Set([
  "certificates.k8s.io/v1/ClusterTrustBundle",
  "certificates.k8s.io/v1/PodCertificateRequest",
  "lifecycle.k8s.io/v1alpha1/EvictionRequest",
  "lifecycle.k8s.io/v1alpha1/Eviction",
  "metrics.k8s.io/v1/NodeMetrics",
  "metrics.k8s.io/v1/PodMetrics",
  "resource.k8s.io/v1/DeviceTaintRule",
  "scheduling.k8s.io/v1beta1/PodGroup",
  "scheduling.k8s.io/v1beta1/Workload",
  "storagemigration.k8s.io/v1/StorageVersionMigration",
]);
