import { readFileSync, writeFileSync } from "node:fs";

// Mirrors the column definitions of k8s.io/kubernetes pkg/printers/internalversion AddHandlers (plus the
// kube-aggregator APIService convertor and the apiextensions CRD convertor). Descriptions come from the
// swagger field documentation that upstream reads through SwaggerDoc().
const definitions = JSON.parse(readFileSync("upstream/v1.37/swagger.json", "utf8")).definitions;
const meta = "io.k8s.apimachinery.pkg.apis.meta.v1.ObjectMeta";
const core = "io.k8s.api.core.v1.";
const apps = "io.k8s.api.apps.v1.";
const batch = "io.k8s.api.batch.v1.";
const storage = "io.k8s.api.storage.v1.";
const certificates = "io.k8s.api.certificates.v1.";
const flowcontrol = "io.k8s.api.flowcontrol.v1.";
const resource = "io.k8s.api.resource.v1.";
const lifecycle = "io.k8s.api.lifecycle.v1alpha1.";
// Upstream documents a few columns with rbac/v1beta1 and certificates/v1beta1 types, which are no longer served and
// so are missing from swagger.json; these are their SwaggerDoc() texts from k8s.io/api v0.37.
const removedDocs = {
  RoleBinding: "roleRef can reference a Role in the current namespace or a ClusterRole in the global namespace. If the RoleRef cannot be resolved, the Authorizer must return an error.",
  ClusterRoleBinding: "roleRef can only reference a ClusterRole in the global namespace. If the RoleRef cannot be resolved, the Authorizer must return an error.",
  signerName: "Requested signer for the request. It is a qualified name in the form: `scope-hostname.io/name`. If empty, it will be defaulted:\n 1. If it's a kubelet client certificate, it is assigned\n    \"kubernetes.io/kube-apiserver-client-kubelet\".\n 2. If it's a kubelet serving certificate, it is assigned\n    \"kubernetes.io/kubelet-serving\".\n 3. Otherwise, it is assigned \"kubernetes.io/legacy-unknown\".\nDistribution of trust for signers happens out of band. You can select on this field using `spec.signerName`.",
  request: "Base64-encoded PKCS#10 CSR data",
  expirationSeconds: "expirationSeconds is the requested duration of validity of the issued certificate. The certificate signer may issue a certificate with a different validity duration so a client must check the delta between the notBefore and and notAfter fields in the issued certificate to determine the actual duration.\n\nThe v1.22+ in-tree implementations of the well-known Kubernetes signers will honor this field as long as the requested duration is not greater than the maximum duration they will honor per the --cluster-signing-duration CLI flag to the Kubernetes controller manager.\n\nCertificate signers may not honor this field for various reasons:\n\n  1. Old signer that is unaware of the field (such as the in-tree\n     implementations prior to v1.22)\n  2. Signer whose configured maximum is shorter than the requested duration\n  3. Signer whose configured minimum is longer than the requested duration\n\nThe minimum valid value for expirationSeconds is 600, i.e. 10 minutes.",
  conditions: "Conditions applied to the request, such as approval or denial.",
};
const column = (name, type, description, priority = 0, format = "") => ({ name, type, description, priority, format });
// SwaggerDoc()[name] of a type; the empty name is the type's own documentation. Unknown keys are "".
const field = (type, name) => (name === "" ? definitions[type]?.description : definitions[type]?.properties?.[name]?.description) ?? "";
const name = column("Name", "string", field(meta, "name"), 0, "name");
const age = column("Age", "string", field(meta, "creationTimestamp"));
const containers = column("Containers", "string", "Names of each container in the template.", 1);
const images = column("Images", "string", "Images referenced by each container in the template.", 1);
const eventColumns = [column("Last Seen", "string", field(core + "Event", "lastTimestamp")),
  column("Type", "string", field(core + "Event", "type")), column("Reason", "string", field(core + "Event", "reason")),
  column("Object", "string", field(core + "Event", "involvedObject")),
  column("Subobject", "string", field(core + "ObjectReference", "fieldPath"), 1),
  column("Source", "string", field(core + "Event", "source"), 1), column("Message", "string", field(core + "Event", "message")),
  column("First Seen", "string", field(core + "Event", "firstTimestamp"), 1),
  column("Count", "string", field(core + "Event", "count"), 1), column("Name", "string", field(meta, "name"), 1, "name")];
const webhooks = [name, column("Webhooks", "integer", "Webhooks indicates the number of webhooks registered in this configuration"), age];
const paramKind = column("ParamKind", "string", "ParamKind specifies the kind of resources used to parameterize this policy");
const policyBinding = [name, column("PolicyName", "string", "PolicyName indicates the policy definition which the policy binding binded to"),
  column("ParamRef", "string", "ParamRef indicates the param resource which sets the configuration param"), age];
const nameAndAge = [name, age];
const columns = {
  "apiextensions.k8s.io/CustomResourceDefinition": [name, column("Scope", "string", "Cluster/Namespaced"),
    column("Versions", "string", "Served versions"), column("Created At", "date", field(meta, "creationTimestamp")),
    column("Group", "string", "API group", 1), column("Kind", "string", "CustomResource kind", 1),
    column("ShortNames", "string", "Short names", 1), column("Established", "boolean", "Established status", 1)],
  "apiregistration.k8s.io/APIService": [name, column("Service", "string", "The reference to the service that hosts this API endpoint."),
    column("Available", "string", "Whether this service is available."), age],
  "batch/Job": [name, column("Status", "string", "Status of the job."), column("Completions", "string", field(batch + "JobStatus", "succeeded")),
    column("Duration", "string", "Time required to complete the job."), age, containers, images, column("Selector", "string", field(batch + "JobSpec", "selector"), 1)],
  "batch/CronJob": [name, ...[["Schedule", "schedule"], ["Timezone", "timeZone"], ["Suspend", "suspend"]]
    .map(([title, key]) => column(title, title === "Suspend" ? "boolean" : "string", field(batch + "CronJobSpec", key))),
    column("Active", "integer", field(batch + "CronJobStatus", "active")), column("Last Schedule", "string", field(batch + "CronJobStatus", "lastScheduleTime")),
    age, containers, images, column("Selector", "string", field(batch + "JobSpec", "selector"), 1)],
  "/PersistentVolumeClaim": [name, column("Status", "string", field(core + "PersistentVolumeClaimStatus", "phase")),
    column("Volume", "string", field(core + "PersistentVolumeClaimSpec", "volumeName")),
    column("Capacity", "string", field(core + "PersistentVolumeClaimStatus", "capacity")),
    column("Access Modes", "string", field(core + "PersistentVolumeClaimStatus", "accessModes")),
    column("StorageClass", "string", "StorageClass of the pvc"), column("VolumeAttributesClass", "string", "VolumeAttributesClass of the pvc"), age,
    column("VolumeMode", "string", field(core + "PersistentVolumeClaimSpec", "volumeMode"), 1)],
  "/PersistentVolume": [name, column("Capacity", "string", field(core + "PersistentVolumeSpec", "capacity")),
    column("Access Modes", "string", field(core + "PersistentVolumeSpec", "accessModes")),
    column("Reclaim Policy", "string", field(core + "PersistentVolumeSpec", "persistentVolumeReclaimPolicy")),
    column("Status", "string", field(core + "PersistentVolumeStatus", "phase")), column("Claim", "string", field(core + "PersistentVolumeSpec", "claimRef")),
    column("StorageClass", "string", "StorageClass of the pv"), column("VolumeAttributesClass", "string", "VolumeAttributesClass of the pv"),
    column("Reason", "string", field(core + "PersistentVolumeStatus", "reason")), age,
    column("VolumeMode", "string", field(core + "PersistentVolumeSpec", "volumeMode"), 1)],
  "storage.k8s.io/StorageClass": [name, ...[["Provisioner", "provisioner"], ["ReclaimPolicy", "reclaimPolicy"],
    ["VolumeBindingMode", "volumeBindingMode"], ["AllowVolumeExpansion", "allowVolumeExpansion"]]
    .map(([title, key]) => column(title, "string", field(storage + "StorageClass", key))), age],
  "storage.k8s.io/VolumeAttributesClass": [name, column("DriverName", "string", field(storage + "VolumeAttributesClass", "driverName")), age],
  "storage.k8s.io/VolumeAttachment": [name, column("Attacher", "string", field(storage + "VolumeAttachmentSpec", "attacher"), 0, "name"),
    column("PV", "string", field(storage + "VolumeAttachmentSource", "persistentVolumeName")),
    column("Node", "string", field(storage + "VolumeAttachmentSpec", "nodeName")),
    column("Attached", "boolean", field(storage + "VolumeAttachmentStatus", "attached")), age],
  "storage.k8s.io/CSINode": [name, column("Drivers", "integer", "Drivers indicates the number of CSI drivers registered on the node"), age],
  "storage.k8s.io/CSIDriver": [name, ...[["AttachRequired", "attachRequired", "boolean"], ["PodInfoOnMount", "podInfoOnMount", "boolean"],
    ["StorageCapacity", "storageCapacity", "boolean"], ["TokenRequests", "tokenRequests", "string"],
    ["RequiresRepublish", "requiresRepublish", "boolean"], ["Modes", "volumeLifecycleModes", "string"]]
    .map(([title, key, type]) => column(title, type, field(storage + "CSIDriverSpec", key))), age],
  "networking.k8s.io/NetworkPolicy": [name, column("Pod-Selector", "string", field("io.k8s.api.networking.v1.NetworkPolicySpec", "podSelector")), age],
  "networking.k8s.io/Ingress": [name,
    column("Class", "string", "The name of the IngressClass resource that should be used for additional configuration"),
    column("Hosts", "string", "Hosts that incoming requests are matched against before the ingress rule"),
    column("Address", "string", "Address is a list containing ingress points for the load-balancer"),
    column("Ports", "string", "Ports of TLS configurations that open"), age],
  "networking.k8s.io/IngressClass": [name, column("Controller", "string", "Controller that is responsible for handling this class"),
    column("Parameters", "string", "A reference to a resource with additional parameters"), age],
  "networking.k8s.io/ServiceCIDR": [name, column("CIDRs", "string", field("io.k8s.api.networking.v1.ServiceCIDRSpec", "cidrs")), age],
  "networking.k8s.io/IPAddress": [name, column("ParentRef", "string", field("io.k8s.api.networking.v1.IPAddressSpec", "parentRef"))],
  ...Object.fromEntries(["RoleBinding", "ClusterRoleBinding"].map((kind) => ["rbac.authorization.k8s.io/" + kind,
    [name, column("Role", "string", removedDocs[kind]), age,
      ...["Users", "Groups", "ServiceAccounts"].map((title) => column(title, "string", title + " in the " + kind[0].toLowerCase() + kind.slice(1), 1))]])),
  "/Pod": [name, column("Ready", "string", "The aggregate readiness state of this pod for accepting traffic."),
    column("Status", "string", "The aggregate status of the containers in this pod."),
    column("Restarts", "string", "The number of times the containers in this pod have been restarted and when the last container in this pod has restarted."), age,
    column("IP", "string", field(core + "PodStatus", "podIP"), 1), column("Node", "string", field(core + "PodSpec", "nodeName"), 1),
    column("Nominated Node", "string", field(core + "PodStatus", "nominatedNodeName"), 1),
    column("Readiness Gates", "string", field(core + "PodSpec", "readinessGates"), 1)],
  "/PodTemplate": [name, column("Containers", "string", "Names of each container in the template."),
    column("Images", "string", "Images referenced by each container in the template."),
    column("Pod Labels", "string", "The labels for the pod template.")],
  "/ReplicationController": [name, column("Desired", "integer", field(core + "ReplicationControllerSpec", "replicas")),
    column("Current", "integer", field(core + "ReplicationControllerStatus", "replicas")),
    column("Ready", "integer", field(core + "ReplicationControllerStatus", "readyReplicas")), age, containers, images,
    column("Selector", "string", field(core + "ReplicationControllerSpec", "selector"), 1)],
  "/Endpoints": [name, column("Endpoints", "string", field(core + "Endpoints", "subsets")), age],
  "/Event": eventColumns,
  "events.k8s.io/Event": eventColumns,
  "/Node": [name, column("Status", "string", "The status of the node"), column("Roles", "string", "The roles of the node"), age,
    column("Version", "string", field(core + "NodeSystemInfo", "kubeletVersion")),
    ...[["Internal-IP", "addresses"], ["External-IP", "addresses"], ["OS-Image", "osImage"],
      ["Kernel-Version", "kernelVersion"], ["Container-Runtime", "containerRuntimeVersion"]]
      .map(([title, key]) => column(title, "string", field(core + (key === "addresses" ? "NodeStatus" : "NodeSystemInfo"), key), 1))],
  "/Namespace": [name, column("Status", "string", "The status of the namespace"), age],
  "/ConfigMap": [name, column("Data", "string", field(core + "ConfigMap", "data")), age],
  "/Secret": [name, column("Type", "string", field(core + "Secret", "type")), column("Data", "string", field(core + "Secret", "data")), age],
  "/ServiceAccount": [name, age],
  "/ComponentStatus": [name, column("Status", "string", "Status of the component conditions"),
    column("Message", "string", "Message of the component conditions"), column("Error", "string", "Error of the component conditions")],
  "/ResourceQuota": [name, column("Request", "string", "Request represents a minimum amount of cpu/memory that a container may consume."),
    column("Limit", "string", "Limits control the maximum amount of cpu/memory that a container may use independent of contention on the node."), age],
  "/Service": [name, ...[["Type", "type"], ["Cluster-IP", "clusterIP"], ["External-IP", "externalIPs"], ["Port(s)", "ports"]]
    .map(([title, key]) => column(title, "string", field(core + "ServiceSpec", key))), age,
    column("Selector", "string", field(core + "ServiceSpec", "selector"), 1)],
  "policy/PodDisruptionBudget": [name, column("Min Available", "string", "The minimum number of pods that must be available."),
    column("Max Unavailable", "string", "The maximum number of pods that may be unavailable."),
    column("Allowed Disruptions", "integer", "Calculated number of pods that may be disrupted at this time."), age],
  "apps/Deployment": [name, column("Ready", "string", "Number of the pod with ready state"),
    column("Up-to-date", "string", field(apps + "DeploymentStatus", "updatedReplicas")),
    column("Available", "string", field(apps + "DeploymentStatus", "availableReplicas")), age, containers, images,
    column("Selector", "string", field(apps + "DeploymentSpec", "selector"), 1)],
  "apps/ReplicaSet": [name, ...[["Desired", "ReplicaSetSpec", "replicas"], ["Current", "ReplicaSetStatus", "replicas"],
    ["Ready", "ReplicaSetStatus", "readyReplicas"]].map(([title, type, key]) => column(title, "integer", field(apps + type, key))), age,
    containers, images, column("Selector", "string", field(apps + "ReplicaSetSpec", "selector"), 1)],
  "apps/StatefulSet": [name, column("Ready", "string", "Number of the pod with ready state"), age, containers, images],
  "apps/DaemonSet": [name, ...[["Desired", "desiredNumberScheduled"], ["Current", "currentNumberScheduled"],
    ["Ready", "numberReady"], ["Up-to-date", "updatedNumberScheduled"], ["Available", "numberAvailable"]]
    .map(([title, key]) => column(title, "integer", field(apps + "DaemonSetStatus", key))),
    column("Node Selector", "string", field(core + "PodSpec", "nodeSelector")), age, containers, images,
    column("Selector", "string", field(apps + "DaemonSetSpec", "selector"), 1)],
  "apps/ControllerRevision": [name, column("Controller", "string", "Controller of the object"),
    column("Revision", "string", field(apps + "ControllerRevision", "revision")), age],
  "autoscaling/HorizontalPodAutoscaler": [name, ...[["Reference", "scaleTargetRef"], ["Targets", "metrics"], ["MinPods", "minReplicas"],
    ["MaxPods", "maxReplicas"]].map(([title, key]) => column(title, "string", field("io.k8s.api.autoscaling.v2.HorizontalPodAutoscalerSpec", key))),
    column("Replicas", "string", field("io.k8s.api.autoscaling.v2.HorizontalPodAutoscalerStatus", "currentReplicas")), age],
  "certificates.k8s.io/CertificateSigningRequest": [name, age,
    ...[["SignerName", "signerName"], ["Requestor", "request"], ["RequestedDuration", "expirationSeconds"]]
      .map(([title, key]) => column(title, "string", removedDocs[key])),
    column("Condition", "string", removedDocs.conditions)],
  "certificates.k8s.io/ClusterTrustBundle": [name, column("SignerName", "string", field(certificates + "ClusterTrustBundleSpec", "signerName"))],
  "certificates.k8s.io/PodCertificateRequest": [name, ...[["PodName", "podName"], ["ServiceAccountName", "serviceAccountName"],
    ["NodeName", "nodeName"], ["SignerName", "signerName"]].map(([title, key]) => column(title, "string", field(certificates + "PodCertificateRequestSpec", key))),
    column("State", "string", "Is the request Pending, Issued, Denied, or Failed?"),
    column("UnverifiedUserAnnotations", "string", field(certificates + "PodCertificateRequestSpec", "unverifiedUserAnnotations"))],
  "coordination.k8s.io/Lease": [name, column("Holder", "string", field("io.k8s.api.coordination.v1.LeaseSpec", "holderIdentity")), age],
  // BinaryVersion and EmulationVersion upstream look up ObjectMeta documentation, which has no such fields.
  "coordination.k8s.io/LeaseCandidate": [name, column("LeaseName", "string", field("io.k8s.api.coordination.v1alpha2.LeaseCandidateSpec", "leaseName")),
    column("BinaryVersion", "string", field(meta, "binaryVersion")), column("EmulationVersion", "string", field(meta, "emulationVersion")), age],
  "scheduling.k8s.io/PriorityClass": [name, column("Value", "integer", field("io.k8s.api.scheduling.v1.PriorityClass", "value")),
    column("Global-Default", "boolean", field("io.k8s.api.scheduling.v1.PriorityClass", "globalDefault")), age,
    column("PreemptionPolicy", "string", field("io.k8s.api.scheduling.v1.PriorityClass", "preemptionPolicy"))],
  "scheduling.k8s.io/Workload": nameAndAge,
  "scheduling.k8s.io/PodGroup": [name, column("Policy", "string", field("io.k8s.api.scheduling.v1beta1.PodGroupSpec", "schedulingPolicy")),
    column("Workload", "string", "Name of the referenced Workload object"), column("Status", "string", "Status of the PodGroup"), age],
  "scheduling.k8s.io/CompositePodGroup": [name,
    column("Policy", "string", field("io.k8s.api.scheduling.v1alpha3.CompositePodGroupSpec", "schedulingPolicy")),
    column("Workload", "string", "Name of the referenced Workload object"), age],
  "node.k8s.io/RuntimeClass": [name, column("Handler", "string", field(meta, "handler")), age],
  "discovery.k8s.io/EndpointSlice": [name, ...[["AddressType", "addressType"], ["Ports", "ports"], ["Endpoints", "endpoints"]]
    .map(([title, key]) => column(title, "string", field("io.k8s.api.discovery.v1.EndpointSlice", key))), age],
  "admissionregistration.k8s.io/MutatingWebhookConfiguration": webhooks,
  "admissionregistration.k8s.io/ValidatingWebhookConfiguration": webhooks,
  "admissionregistration.k8s.io/ValidatingAdmissionPolicy": [name,
    column("Validations", "integer", "Validations indicates the number of validation rules defined in this configuration"), paramKind, age],
  "admissionregistration.k8s.io/ValidatingAdmissionPolicyBinding": policyBinding,
  "admissionregistration.k8s.io/MutatingAdmissionPolicy": [name,
    column("Mutations", "integer", "Mutation indicates the number of mutations rules defined in this configuration"), paramKind, age],
  "admissionregistration.k8s.io/MutatingAdmissionPolicyBinding": policyBinding,
  "flowcontrol.apiserver.k8s.io/FlowSchema": [name,
    column("PriorityLevel", "string", field(flowcontrol + "PriorityLevelConfigurationReference", "name")),
    column("MatchingPrecedence", "string", field(flowcontrol + "FlowSchemaSpec", "matchingPrecedence")),
    column("DistinguisherMethod", "string", field(flowcontrol + "FlowSchemaSpec", "distinguisherMethod")), age,
    column("MissingPL", "string", "references a broken or non-existent PriorityLevelConfiguration")],
  "flowcontrol.apiserver.k8s.io/PriorityLevelConfiguration": [name, column("Type", "string", field(flowcontrol + "PriorityLevelConfigurationSpec", "type")),
    column("NominalConcurrencyShares", "string", field(flowcontrol + "LimitedPriorityLevelConfiguration", "nominalConcurrencyShares")),
    ...[["Queues", "queues"], ["HandSize", "handSize"], ["QueueLengthLimit", "queueLengthLimit"]]
      .map(([title, key]) => column(title, "string", field(flowcontrol + "QueuingConfiguration", key))), age],
  "internal.apiserver.k8s.io/StorageVersion": [name,
    ...[["CommonEncodingVersion", "commonEncodingVersion"], ["StorageVersions", "storageVersions"]]
      .map(([title, key]) => column(title, "string", field("io.k8s.api.apiserverinternal.v1alpha1.StorageVersionStatus", key))), age],
  "resource.k8s.io/DeviceClass": nameAndAge,
  "resource.k8s.io/ResourceClaim": [name, column("State", "string", "A summary of the current state (allocated, pending, reserved, etc.)."), age],
  "resource.k8s.io/ResourceClaimTemplate": nameAndAge,
  "resource.k8s.io/ResourceSlice": [name, column("Node", "string", field(resource + "ResourceSliceSpec", "nodeName")),
    column("Driver", "string", field(resource + "ResourceSliceSpec", "driver")), column("Pool", "string", field(resource + "ResourcePool", "name")), age],
  "resource.k8s.io/ResourcePoolStatusRequest": [name, column("Driver", "string", "The driver to query pools for."),
    column("Total", "string", "Total number of devices across all pools."), column("Available", "string", "Number of available devices across all pools."),
    column("Allocated", "string", "Number of allocated devices across all pools."),
    column("Unavailable", "string", "Number of unavailable devices across all pools."), column("Errors", "string", "Number of pools with validation errors."),
    column("Pools", "integer", "Total number of matching pools."), column("Status", "string", "Processing status."),
    column("Completed", "string", "Time since the observation completed.")],
  "resource.k8s.io/DeviceTaintRule": [name, ...["key", "value", "effect"].map((key) =>
    column(key[0].toUpperCase() + key.slice(1), "string", field(resource + "DeviceTaint", key))),
    column("TimeAdded", "string", field(resource + "DeviceTaint", "timeAdded")), age],
  "storagemigration.k8s.io/StorageVersionMigration": [column("Name", "string", field(meta, "name")),
    column("Resource", "string", "GroupResource to migrate"), column("Status", "string", "Status of the migration")],
  "lifecycle.k8s.io/EvictionRequest": [name, column("Target", "string", field(lifecycle + "EvictionRequestSpec", "target")),
    column("Target Type", "string", field(lifecycle + "EvictionRequestSpec", "target")),
    column("Status", "string", field(lifecycle + "EvictionRequestStatus", "conditions")),
    column("Requester", "string", field(lifecycle + "EvictionRequestSpec", "requester")),
    column("Intent", "string", field(lifecycle + "EvictionRequestSpec", "intent")), age],
  "lifecycle.k8s.io/Eviction": [name, column("Target", "string", field(lifecycle + "EvictionSpec", "target")),
    column("Target Type", "string", field(lifecycle + "EvictionSpec", "target")), column("Status", "string", field(lifecycle + "EvictionStatus", "conditions")),
    column("Active Responder", "string", field(lifecycle + "TargetResponder", "state")),
    column("Responder Status", "string", field(lifecycle + "ResponderStatus", "")),
    column("Responder Expected Finish", "string", field(lifecycle + "ResponderStatus", "expectedCompletionTime")),
    column("Requesters", "string", field(lifecycle + "EvictionStatus", "requesters")), age,
    column("Responder Heartbeat", "string", field(lifecycle + "ResponderStatus", "heartbeatTime"), 1),
    column("Responder Status Message", "string", field(lifecycle + "ResponderStatus", "message"), 1)],
};
// Served kinds whose upstream storage uses rest.NewDefaultTableConvertor (pkg/registry/.../storage/storage.go).
const defaultConvertor = ["/LimitRange", "rbac.authorization.k8s.io/ClusterRole", "rbac.authorization.k8s.io/Role", "storage.k8s.io/CSIStorageCapacity"];
const defaultColumns = [name, column("Created At", "date", field(meta, "creationTimestamp"))];
writeFileSync("upstream/v1.37/table-columns.json", JSON.stringify({
  name, ageDescription: field(meta, "creationTimestamp"), columns, defaultConvertor, defaultColumns,
}, null, 2) + "\n");
