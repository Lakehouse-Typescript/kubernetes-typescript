import { readFileSync, writeFileSync } from "node:fs";

const definitions = JSON.parse(readFileSync("upstream/v1.37/swagger.json", "utf8")).definitions;
const meta = "io.k8s.apimachinery.pkg.apis.meta.v1.ObjectMeta";
const core = "io.k8s.api.core.v1.";
const apps = "io.k8s.api.apps.v1.";
const batch = "io.k8s.api.batch.v1.";
const storage = "io.k8s.api.storage.v1.";
const rbac = "io.k8s.api.rbac.v1.";
const column = (name, type, description, priority = 0, format = "") => ({ name, type, description, priority, format });
const field = (type, name) => definitions[type]?.properties?.[name]?.description ?? "";
const name = column("Name", "string", field(meta, "name"), 0, "name");
const age = column("Age", "string", field(meta, "creationTimestamp"));
const containers = column("Containers", "string", "Names of each container in the template.", 1);
const images = column("Images", "string", "Images referenced by each container in the template.", 1);
const columns = {
  "apiextensions.k8s.io/CustomResourceDefinition": [name, column("Scope", "string", "Cluster/Namespaced"),
    column("Versions", "string", "Served versions"), column("Created At", "date", field(meta, "creationTimestamp")),
    column("Group", "string", "API group", 1), column("Kind", "string", "CustomResource kind", 1),
    column("ShortNames", "string", "Short names", 1), column("Established", "boolean", "Established status", 1)],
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
  "storage.k8s.io/StorageClass": [name, ...[["Provisioner", "provisioner"], ["ReclaimPolicy", "reclaimPolicy"],
    ["VolumeBindingMode", "volumeBindingMode"], ["AllowVolumeExpansion", "allowVolumeExpansion"]]
    .map(([title, key]) => column(title, "string", field(storage + "StorageClass", key))), age],
  "networking.k8s.io/NetworkPolicy": [name, column("Pod-Selector", "string", field("io.k8s.api.networking.v1.NetworkPolicySpec", "podSelector")), age],
  ...Object.fromEntries(["RoleBinding", "ClusterRoleBinding"].map((kind) => ["rbac.authorization.k8s.io/" + kind,
    [name, column("Role", "string", field(rbac + kind, "roleRef")), age,
      ...["Users", "Groups", "ServiceAccounts"].map((title) => column(title, "string", title + " in the " + kind[0].toLowerCase() + kind.slice(1), 1))]])),
  "/Pod": [name, column("Ready", "string", "The aggregate readiness state of this pod for accepting traffic."),
    column("Status", "string", "The aggregate status of the containers in this pod."),
    column("Restarts", "string", "The number of times the containers in this pod have been restarted and when the last container in this pod has restarted."), age,
    column("IP", "string", field(core + "PodStatus", "podIP"), 1), column("Node", "string", field(core + "PodSpec", "nodeName"), 1),
    column("Nominated Node", "string", field(core + "PodStatus", "nominatedNodeName"), 1),
    column("Readiness Gates", "string", field(core + "PodSpec", "readinessGates"), 1)],
  "/Node": [name, column("Status", "string", "The status of the node"), column("Roles", "string", "The roles of the node"), age,
    column("Version", "string", field(core + "NodeSystemInfo", "kubeletVersion")),
    ...[["Internal-IP", "addresses"], ["External-IP", "addresses"], ["OS-Image", "osImage"],
      ["Kernel-Version", "kernelVersion"], ["Container-Runtime", "containerRuntimeVersion"]]
      .map(([title, key]) => column(title, "string", field(core + (key === "addresses" ? "NodeStatus" : "NodeSystemInfo"), key), 1))],
  "/Namespace": [name, column("Status", "string", "The status of the namespace"), age],
  "/ConfigMap": [name, column("Data", "string", field(core + "ConfigMap", "data")), age],
  "/Secret": [name, column("Type", "string", field(core + "Secret", "type")), column("Data", "string", field(core + "Secret", "data")), age],
  "/ServiceAccount": [name, age],
  "/Service": [name, ...[["Type", "type"], ["Cluster-IP", "clusterIP"], ["External-IP", "externalIPs"], ["Port(s)", "ports"]]
    .map(([title, key]) => column(title, "string", field(core + "ServiceSpec", key))), age,
    column("Selector", "string", field(core + "ServiceSpec", "selector"), 1)],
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
};
writeFileSync("upstream/v1.37/table-columns.json", JSON.stringify({ name, ageDescription: field(meta, "creationTimestamp"), columns }, null, 2) + "\n");
