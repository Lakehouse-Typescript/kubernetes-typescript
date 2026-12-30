import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { humanDuration, supportsTableResponse, tableIncludeObject, tableResponse } from "../../../src/api/table-response.js";
import type { KubernetesObject } from "../../../src/api/types.js";

const registry = new ResourceRegistry();
const representation = { format: "json", version: "v1", kind: "Table" } as const;
const created = "2026-01-01T00:00:00Z";

function render(plural: string, group: string, object: KubernetesObject) {
  const resource = registry.getByPlural(plural, group) as NonNullable<ReturnType<typeof registry.getByPlural>>;
  assert.ok(resource);
  assert.equal(supportsTableResponse(resource), true);
  return tableResponse(object, resource, representation, "Object") as {
    columnDefinitions: Array<{ name: string }>; rows: Array<{ cells: unknown[]; conditions?: unknown[]; object: KubernetesObject }>;
  };
}

test("Pod table rows show init progress, readiness and completed conditions", () => {
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", creationTimestamp: created },
    spec: { nodeName: "node-1", containers: [{ name: "app" }], initContainers: [{ name: "sidecar", restartPolicy: "Always" }, { name: "setup" }],
      readinessGates: [{ conditionType: "example.com/ready" }] },
    status: { phase: "Pending", initContainerStatuses: [
      { name: "sidecar", started: true, ready: true, restartCount: 1 },
      { name: "setup", state: { waiting: { reason: "ImagePullBackOff" } } },
    ] } };
  let table = render("pods", "", pod);
  assert.deepEqual(table.rows[0]?.cells.slice(0, 4), ["web", "1/2", "Init:ImagePullBackOff", "1"]);
  pod.status = { phase: "Succeeded", conditions: [{ type: "example.com/ready", status: "True" }],
    initContainerStatuses: [{ name: "setup", state: { terminated: { exitCode: 0 } } }],
    containerStatuses: [{ name: "app", state: { terminated: { exitCode: 0, reason: "Completed" } }, restartCount: 0 }] };
  table = render("pods", "", pod);
  assert.equal(table.rows[0]?.cells[2], "Completed");
  assert.equal(table.rows[0]?.cells[8], "1/1");
  assert.deepEqual(table.rows[0]?.conditions, [{ type: "Completed", status: "True", reason: "Succeeded", message: "The pod has completed successfully." }]);
});

test("Service, workload and Node tables display their operational state", () => {
  const metadata = { name: "web", creationTimestamp: created };
  const service = render("services", "", { apiVersion: "v1", kind: "Service", metadata,
    spec: { type: "LoadBalancer", clusterIPs: ["10.0.0.1"], ports: [{ port: 80, nodePort: 30080, protocol: "TCP" }], selector: { app: "web" } },
    status: { loadBalancer: { ingress: [{ hostname: "lb.example.com" }] } } });
  assert.deepEqual(service.rows[0]?.cells.slice(0, 5), ["web", "LoadBalancer", "10.0.0.1", "lb.example.com", "80:30080/TCP"]);
  const deployment = render("deployments", "apps", { apiVersion: "apps/v1", kind: "Deployment", metadata,
    spec: { replicas: 3, selector: { matchLabels: { app: "web" }, matchExpressions: [{ key: "tier", operator: "In", values: ["b", "a"] }] },
      template: { spec: { containers: [{ name: "app", image: "web:v1" }] } } },
    status: { readyReplicas: 2, updatedReplicas: 3, availableReplicas: 2 } });
  assert.deepEqual(deployment.rows[0]?.cells.slice(0, 4), ["web", "2/3", 3, 2]);
  assert.equal(deployment.rows[0]?.cells[7], "app=web,tier in (a,b)");
  const node = render("nodes", "", { apiVersion: "v1", kind: "Node", metadata: { ...metadata, labels: { "node-role.kubernetes.io/worker": "" } },
    spec: { unschedulable: true }, status: { conditions: [{ type: "Ready", status: "True" }],
      addresses: [{ type: "InternalIP", address: "192.0.2.1" }], nodeInfo: { architecture: "amd64", kernelVersion: "6.8" } } });
  assert.deepEqual(node.rows[0]?.cells.slice(0, 3), ["web", "Ready,SchedulingDisabled", "worker"]);
  assert.equal(node.rows[0]?.cells[8], "6.8 (amd64)");
});

test("Job and storage tables summarize completion and binding", () => {
  const metadata = { name: "web", creationTimestamp: created };
  const job = render("jobs", "batch", { apiVersion: "batch/v1", kind: "Job", metadata,
    spec: { completions: 3, template: { spec: { containers: [{ name: "app", image: "web:v1" }] } } },
    status: { succeeded: 3, conditions: [{ type: "Complete", status: "True" }] } });
  assert.deepEqual(job.rows[0]?.cells.slice(0, 3), ["web", "Complete", "3/3"]);
  const pvc = render("persistentvolumeclaims", "", { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata,
    spec: { volumeName: "disk", storageClassName: "fast", volumeMode: "Filesystem" },
    status: { phase: "Bound", capacity: { storage: "10Gi" }, accessModes: ["ReadWriteOncePod", "ReadWriteOnce"] } });
  assert.deepEqual(pvc.rows[0]?.cells.slice(0, 6), ["web", "Bound", "disk", "10Gi", "RWO,RWOP", "fast"]);
  assert.equal(tableIncludeObject(new URL("http://localhost")), "Metadata");
  assert.throws(() => tableIncludeObject(new URL("http://localhost?includeObject=invalid")));
});

test("built-in table printers describe configuration and controller resources", () => {
  const metadata = { name: "example", creationTimestamp: created };
  const cases: Array<[string, string, KubernetesObject, number, unknown[]]> = [
    ["namespaces", "", { apiVersion: "v1", kind: "Namespace", metadata, status: { phase: "Active" } }, 0, ["example", "Active"]],
    ["configmaps", "", { apiVersion: "v1", kind: "ConfigMap", metadata, data: { a: "x" }, binaryData: { b: "eA==" } }, 0, ["example", 2]],
    ["secrets", "", { apiVersion: "v1", kind: "Secret", metadata, type: "Opaque", data: { a: "eA==" } }, 0, ["example", "Opaque", 1]],
    ["serviceaccounts", "", { apiVersion: "v1", kind: "ServiceAccount", metadata }, 0, ["example"]],
    ["networkpolicies", "networking.k8s.io", { apiVersion: "networking.k8s.io/v1", kind: "NetworkPolicy", metadata,
      spec: { podSelector: { matchLabels: { app: "web" }, matchExpressions: [
        { key: "tier", operator: "NotIn", values: ["b", "a"] }, { key: "ready", operator: "Exists" },
        { key: "disabled", operator: "DoesNotExist" },
      ] } } }, 0, ["example", "app=web,!disabled,ready,tier notin (a,b)"]],
    ["rolebindings", "rbac.authorization.k8s.io", { apiVersion: "rbac.authorization.k8s.io/v1", kind: "RoleBinding", metadata,
      roleRef: { kind: "Role", name: "reader" }, subjects: [{ kind: "User", name: "alice" }, { kind: "Group", name: "team" },
        { kind: "ServiceAccount", namespace: "ns", name: "app" }] }, 0, ["example", "Role/reader"]],
    ["storageclasses", "storage.k8s.io", { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata,
      provisioner: "example.csi", reclaimPolicy: "Retain", volumeBindingMode: "WaitForFirstConsumer", allowVolumeExpansion: true },
      0, ["example", "example.csi", "Retain", "WaitForFirstConsumer", true]],
    ["cronjobs", "batch", { apiVersion: "batch/v1", kind: "CronJob", metadata, spec: { schedule: "0 * * * *", timeZone: "UTC", suspend: false,
      jobTemplate: { spec: { template: { spec: { containers: [{ name: "run", image: "app:v1" }] } } } } }, status: { active: [{}] } },
      0, ["example", "0 * * * *", "UTC", "False", 1, "<none>"]],
    ["services", "", { apiVersion: "v1", kind: "Service", metadata, spec: { type: "ExternalName", externalName: "example.test" } },
      0, ["example", "ExternalName", "<none>", "example.test", "<none>"]],
    ["statefulsets", "apps", { apiVersion: "apps/v1", kind: "StatefulSet", metadata, spec: { replicas: 2,
      template: { spec: { containers: [{ name: "app", image: "app:v1" }] } } }, status: { readyReplicas: 1 } },
      0, ["example", "1/2"]],
    ["replicasets", "apps", { apiVersion: "apps/v1", kind: "ReplicaSet", metadata, spec: { replicas: 2 },
      status: { replicas: 2, readyReplicas: 1 } }, 0, ["example", 2, 2, 1]],
    ["daemonsets", "apps", { apiVersion: "apps/v1", kind: "DaemonSet", metadata,
      status: { desiredNumberScheduled: 3, currentNumberScheduled: 2, numberReady: 1, updatedNumberScheduled: 2, numberAvailable: 1 } },
      0, ["example", 3, 2, 1, 2, 1]],
    ["customresourcedefinitions", "apiextensions.k8s.io", { apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata,
      spec: { scope: "Namespaced", group: "example.test", names: { kind: "Widget", shortNames: ["wd"] },
        versions: [{ name: "v1", served: true, storage: true }, { name: "v2", served: true }] },
      status: { conditions: [{ type: "Established", status: "True" }] } }, 0,
      ["example", "Namespaced", "v1(storage),v2", "2026-01-01T00:00:00Z", "example.test", "Widget", "wd", true]],
  ];
  for (const [plural, group, object, offset, expected] of cases) {
    assert.deepEqual(render(plural, group, object).rows[0]?.cells.slice(offset, offset + expected.length), expected, plural);
  }
});

test("table ages and Pod status handle completed, terminating and scheduled states", () => {
  const now = Date.parse("2026-01-01T00:00:00Z");
  const age = (seconds: number) => humanDuration(new Date(now - seconds * 1000).toISOString(), now);
  assert.equal(humanDuration(undefined, now), "<unknown>");
  assert.equal(humanDuration("0001-01-01T00:00:00Z", now), "<unknown>");
  assert.equal(age(-5), "<invalid>");
  assert.equal(age(-1), "0s");
  assert.equal(age(119), "119s");
  assert.equal(age(125), "2m5s");
  assert.equal(age(700), "11m");
  assert.equal(age(3700), "61m");
  assert.equal(age(10_860), "3h1m");
  assert.equal(age(90_000), "25h");
  assert.equal(age(49 * 3600), "2d1h");
  assert.equal(age(10 * 86_400), "10d");
  assert.equal(age(400 * 86_400), "400d");
  assert.equal(age(800 * 86_400), "2y70d");
  assert.equal(age(3000 * 86_400), "8y");
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web" },
    spec: { containers: [{ name: "app" }] }, status: { phase: "Pending", conditions: [{ type: "PodScheduled", reason: "SchedulingGated" }] } };
  assert.equal(render("pods", "", pod).rows[0]?.cells[2], "SchedulingGated");
  pod.metadata.deletionTimestamp = created;
  assert.equal(render("pods", "", pod).rows[0]?.cells[2], "Terminating");
  pod.status = { phase: "Failed", reason: "NodeLost" };
  const failed = render("pods", "", pod).rows[0];
  assert.equal(failed?.cells[2], "Unknown");
  assert.deepEqual(failed?.conditions, [{ type: "Completed", status: "True", reason: "Failed", message: "The pod failed." }]);
});

test("Pod and Job tables show restart reasons and elapsed work", () => {
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web" },
    spec: { containers: [{ name: "app" }], initContainers: [{ name: "setup" }] } };
  const cases = [
    { init: { terminated: { signal: 9, exitCode: 137 } }, expected: "Init:Signal:9" },
    { init: { terminated: { exitCode: 2 } }, expected: "Init:ExitCode:2" },
    { init: { waiting: { reason: "PodInitializing" } }, expected: "Init:0/1" },
  ];
  for (const item of cases) {
    pod.status = { phase: "Pending", initContainerStatuses: [{ name: "setup", state: item.init, restartCount: 2 }] };
    assert.deepEqual(render("pods", "", pod).rows[0]?.cells.slice(1, 4), ["0/1", item.expected, "2"]);
  }
  pod.status = { phase: "Succeeded", reason: "Completed", conditions: [{ type: "Ready", status: "True" }],
    containerStatuses: [{ name: "app", ready: true, state: { running: {} }, restartCount: 2,
      lastState: { terminated: { finishedAt: new Date(Date.now() - 180_000).toISOString() } } }] };
  const cells = render("pods", "", pod).rows[0]!.cells;
  assert.equal(cells[2], "Running");
  assert.match(String(cells[3]), /^2 \(3m ago\)$/);
  const job: KubernetesObject = { apiVersion: "batch/v1", kind: "Job", metadata: { name: "job" },
    spec: { parallelism: 3 }, status: { succeeded: 1, startTime: "2026-01-01T00:00:00Z", completionTime: "2026-01-01T00:01:30Z",
      conditions: [{ type: "FailureTarget", status: "True" }] } };
  assert.deepEqual(render("jobs", "batch", job).rows[0]?.cells.slice(0, 4), ["job", "FailureTarget", "1/1 of 3", "90s"]);
  job.status = { startTime: "invalid", completionTime: "invalid", conditions: [{ type: "Suspended", status: "True" }] };
  assert.deepEqual(render("jobs", "batch", job).rows[0]?.cells.slice(0, 4), ["job", "Suspended", "0/1 of 3", "0s"]);
});

test("custom table columns resolve indexed, wildcard and escaped paths", () => {
  const resource = { ...registry.getByPlural("configmaps")!, customResourceDefinition: "widgets.example.com",
    additionalPrinterColumns: [
      { name: "Last", type: "integer", jsonPath: ".spec.values[-1]" },
      { name: "First", type: "string", jsonPath: ".spec.values[*]" },
      { name: "Label", type: "string", jsonPath: ".metadata.labels.example\\.com/team" },
      { name: "Ready", type: "boolean", jsonPath: ".spec.ready" },
      { name: "Missing", type: "number", jsonPath: ".spec.missing" },
      { name: "Invalid", type: "string", jsonPath: "spec.values" },
    ] };
  const value = { apiVersion: "example.com/v1", kind: "Widget", metadata: { name: "one", labels: { "example.com/team": "core" } },
    spec: { values: [1, 2.8], ready: true } };
  const table = tableResponse(value, resource, representation, "None", true) as { columnDefinitions: null; rows: Array<{ cells: unknown[]; object: null }> };
  assert.equal(table.columnDefinitions, null);
  assert.deepEqual(table.rows[0], { cells: ["one", 2, "1", "core", true, null, null], object: null });
});

test("table printers retain useful defaults when status and optional fields are absent", () => {
  const metadata = { name: "example" };
  const cases: Array<[string, string, KubernetesObject, unknown[]]> = [
    ["namespaces", "", { apiVersion: "v1", kind: "Namespace", metadata }, ["example", "", "<unknown>"]],
    ["configmaps", "", { apiVersion: "v1", kind: "ConfigMap", metadata }, ["example", 0, "<unknown>"]],
    ["secrets", "", { apiVersion: "v1", kind: "Secret", metadata, type: "Opaque", data: { value: "YQ==" } },
      ["example", "Opaque", 1, "<unknown>"]],
    ["serviceaccounts", "", { apiVersion: "v1", kind: "ServiceAccount", metadata }, ["example", "<unknown>"]],
    ["nodes", "", { apiVersion: "v1", kind: "Node", metadata },
      ["example", "Unknown", "<none>", "<unknown>", "", "<none>", "<none>", "<unknown>", "<unknown>", "<unknown>"]],
    ["services", "", { apiVersion: "v1", kind: "Service", metadata, spec: { type: "LoadBalancer" } },
      ["example", "LoadBalancer", "<none>", "<pending>", "<none>", "<unknown>", "<none>"]],
    ["persistentvolumeclaims", "", { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { ...metadata, deletionTimestamp: created,
      annotations: { "volume.beta.kubernetes.io/storage-class": "legacy" } }, spec: { volumeName: "disk" },
      status: { phase: "Bound", capacity: { storage: "1Gi" }, accessModes: ["ReadWriteOnce", "ReadOnlyMany", "ReadWriteMany", "ReadWriteOncePod"] } },
      ["example", "Terminating", "disk", "1Gi", "RWO,ROX,RWX,RWOP", "legacy", "<unset>", "<unknown>", "<unset>"]],
    ["persistentvolumeclaims", "", { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata, status: { phase: "Pending" } },
      ["example", "Pending", "", "", "", "", "<unset>", "<unknown>", "<unset>"]],
    ["cronjobs", "batch", { apiVersion: "batch/v1", kind: "CronJob", metadata },
      ["example", "", "<none>", "<unset>", 0, "<none>", "<unknown>"]],
    ["statefulsets", "apps", { apiVersion: "apps/v1", kind: "StatefulSet", metadata }, ["example", "0/1", "<unknown>", "", ""]],
    ["customresourcedefinitions", "apiextensions.k8s.io", { apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata },
      ["example", "", "", "0001-01-01T00:00:00Z", "", "", "", false]],
  ];
  for (const [plural, group, value, expected] of cases) {
    assert.deepEqual(render(plural, group, value).rows[0]?.cells.slice(0, expected.length), expected, plural);
  }
});

test("table printers show workload and Pod state transitions", () => {
  const metadata = { name: "work" };
  const job: KubernetesObject = { apiVersion: "batch/v1", kind: "Job", metadata, spec: { completions: 2 } };
  for (const [type, expected] of [["Complete", "Complete"], ["Failed", "Failed"], ["Suspended", "Suspended"],
    ["FailureTarget", "FailureTarget"], ["SuccessCriteriaMet", "SuccessCriteriaMet"]] as const) {
    job.status = { succeeded: 1, conditions: [{ type, status: "True" }] };
    assert.deepEqual(render("jobs", "batch", job).rows[0]?.cells.slice(0, 3), ["work", expected, "1/2"]);
  }
  job.metadata = { ...metadata, deletionTimestamp: created };
  job.status = {};
  assert.equal(render("jobs", "batch", job).rows[0]?.cells[1], "Terminating");
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata, spec: { containers: [{ name: "app" }] } };
  const running = { name: "app", ready: true, state: { running: {} } };
  const completed = { name: "other", state: { terminated: { exitCode: 0, reason: "Completed" } } };
  for (const [conditions, expected] of [[[{ type: "Ready", status: "True" }], "Running"], [[], "NotReady"]] as const) {
    pod.status = { phase: "Running", conditions, containerStatuses: [running, completed] };
    assert.equal(render("pods", "", pod).rows[0]?.cells[2], expected);
  }
  pod.metadata = { ...metadata, deletionTimestamp: created };
  pod.status = { phase: "Running", reason: "NodeLost" };
  assert.equal(render("pods", "", pod).rows[0]?.cells[2], "Unknown");
  const deployment: KubernetesObject = { apiVersion: "apps/v1", kind: "Deployment", metadata,
    spec: { selector: { matchExpressions: [{ key: "app", operator: "Invalid" }] } } };
  assert.equal(render("deployments", "apps", deployment).rows[0]?.cells[7], "<invalid>");
});

test("table printers cover remainder ages, fallback columns, and malformed workload states", () => {
  const now = Date.parse("2026-01-01T00:00:00Z");
  const ago = (seconds: number) => humanDuration(new Date(now - seconds * 1000).toISOString(), now);
  assert.equal(humanDuration("not-a-date", now), "<unknown>");
  assert.equal(ago(3 * 3600), "3h");
  assert.equal(ago(3 * 86_400), "3d");
  assert.equal(ago(3 * 365 * 86_400), "3y");

  const metadata = { name: "fallback" };
  const secret = render("secrets", "", { apiVersion: "v1", kind: "Secret", metadata, data: "invalid" as unknown as Record<string, unknown> });
  assert.deepEqual(secret.rows[0]?.cells.slice(0, 3), ["fallback", "", 0]);
  const node = render("nodes", "", { apiVersion: "v1", kind: "Node", metadata: {
    ...metadata, labels: { "node-role.kubernetes.io/worker": "", "kubernetes.io/role": "worker" },
  }, status: { conditions: [{ type: "Ready", status: "False" }] } });
  assert.equal(node.rows[0]?.cells[1], "NotReady");
  assert.equal(node.rows[0]?.cells[2], "worker");
  const legacyNode = render("nodes", "", { apiVersion: "v1", kind: "Node", metadata: {
    ...metadata, labels: { "kubernetes.io/role": "control-plane" },
  } });
  assert.equal(legacyNode.rows[0]?.cells[2], "control-plane");

  const emptyPolicy = render("networkpolicies", "networking.k8s.io", { apiVersion: "networking.k8s.io/v1", kind: "NetworkPolicy",
    metadata, spec: { podSelector: { matchExpressions: [{ operator: "Exists" }] } } });
  assert.equal(emptyPolicy.rows[0]?.cells[1], "<error>");
  const allPodsPolicy = render("networkpolicies", "networking.k8s.io", { apiVersion: "networking.k8s.io/v1", kind: "NetworkPolicy",
    metadata, spec: { podSelector: {} } });
  assert.equal(allPodsPolicy.rows[0]?.cells[1], "<none>");

  const service = render("services", "", { apiVersion: "v1", kind: "Service", metadata,
    spec: { clusterIPs: ["10.0.0.1"], externalIPs: [], ports: [{ nodePort: 0 }] } });
  assert.deepEqual(service.rows[0]?.cells.slice(1, 5), ["ClusterIP", "10.0.0.1", "<none>", "0/TCP"]);
  const storageClass = render("storageclasses", "storage.k8s.io", { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata });
  assert.deepEqual(storageClass.rows[0]?.cells.slice(0, 5), ["fallback", "", "Delete", "Immediate", false]);
  const externalService = render("services", "", { apiVersion: "v1", kind: "Service", metadata, spec: { type: "ExternalName" } });
  assert.equal(externalService.rows[0]?.cells[3], "");
  const binding = render("rolebindings", "rbac.authorization.k8s.io", { apiVersion: "rbac.authorization.k8s.io/v1", kind: "RoleBinding",
    metadata, roleRef: {}, subjects: [{ kind: "ServiceAccount" }, { kind: "Other" }] });
  assert.equal(binding.rows[0]?.cells[1], "/");
  assert.equal(binding.rows[0]?.cells[5], "/");
  const claim = render("persistentvolumeclaims", "", { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata,
    spec: { volumeName: "disk", accessModes: "invalid" }, status: { phase: "Bound" } });
  assert.deepEqual(claim.rows[0]?.cells.slice(1, 5), ["Bound", "disk", "0", ""]);
  const missingClaim = render("persistentvolumeclaims", "", { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata,
    spec: { volumeName: null } });
  assert.equal(missingClaim.rows[0]?.cells[2], "");
  const replicaset = render("replicasets", "apps", { apiVersion: "apps/v1", kind: "ReplicaSet", metadata });
  assert.equal(replicaset.rows[0]?.cells[1], 1);

  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata,
    spec: { initContainers: [{ name: "sidecar", restartPolicy: "Always" }, { name: "setup" }], containers: [{}] },
    status: { phase: "Running", conditions: [{ type: "Initialized", status: "True" }], initContainerStatuses: [
      { name: "sidecar", started: true, ready: false, restartCount: 1,
        lastState: { terminated: { finishedAt: new Date(now - 5_000).toISOString() } } },
      { name: "setup", state: { terminated: { reason: "SetupFailed", exitCode: 2 } }, restartCount: 1 },
    ], containerStatuses: [
      { name: "app", state: { waiting: { reason: "CrashLoopBackOff" } }, restartCount: 1,
        lastState: { terminated: { finishedAt: new Date(now - 10_000).toISOString() } } },
      { name: "other", state: { terminated: { exitCode: 1 } }, restartCount: 1,
        lastState: { terminated: { finishedAt: new Date(now - 2_000).toISOString() } } },
    ] } };
  const podCells = render("pods", "", pod).rows[0]?.cells;
  assert.equal(podCells?.[2], "CrashLoopBackOff");
  assert.match(String(podCells?.[3]), /^3 \(/);
  const sparsePod = render("pods", "", { apiVersion: "v1", kind: "Pod", metadata: {}, spec: { containers: [] },
    status: { podIPs: [{ ip: "192.0.2.8" }] } });
  assert.equal(sparsePod.rows[0]?.cells[0], undefined);
  assert.equal(sparsePod.rows[0]?.cells[2], "");
  assert.equal(sparsePod.rows[0]?.cells[5], "192.0.2.8");

  const job: KubernetesObject = { apiVersion: "batch/v1", kind: "Job", metadata,
    spec: { template: { spec: { containers: [{}] } } }, status: {
      startTime: "2026-01-01T00:00:00Z", conditions: [], containerStatuses: [],
    } };
  assert.equal(render("jobs", "batch", job).rows[0]?.cells[2], "0/1");
  const cron = render("cronjobs", "batch", { apiVersion: "batch/v1", kind: "CronJob", metadata,
    spec: { suspend: true, jobTemplate: { spec: { template: { spec: { containers: [{}] } } } } },
    status: { lastScheduleTime: new Date().toISOString() } });
  assert.equal(cron.rows[0]?.cells[3], "True");
  assert.equal(cron.rows[0]?.cells[5], "0s");

  const completedWithError: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata,
    spec: { containers: [{ name: "app" }], initContainers: [{ name: "prepare" }] },
    status: { phase: "Succeeded", reason: "Completed", initContainerStatuses: [
      { name: "prepare", state: { terminated: {} }, restartCount: 0 },
    ], containerStatuses: [
      { name: "app", state: { terminated: { reason: "Completed", exitCode: 3 } }, restartCount: 0 },
    ] } };
  assert.equal(render("pods", "", completedWithError).rows[0]?.cells[2], "Completed");
  completedWithError.status = { phase: "Running", containerStatuses: [{ name: "app", state: { terminated: { signal: 9, exitCode: 137 } } }] };
  assert.equal(render("pods", "", completedWithError).rows[0]?.cells[2], "Signal:9");
  completedWithError.status = { phase: "Running", containerStatuses: [{ name: "app", state: { terminated: { exitCode: null } } }] };
  assert.equal(render("pods", "", completedWithError).rows[0]?.cells[2], "ExitCode:0");
  completedWithError.status = { phase: "Pending", initContainerStatuses: [{ name: "prepare", state: { terminated: { exitCode: 1 } } }] };
  assert.equal(render("pods", "", completedWithError).rows[0]?.cells[2], "Init:ExitCode:1");
});

test("custom table columns handle JSONPath and type fallbacks", () => {
  const timestamp = new Date().toISOString();
  const resource = { ...registry.getByPlural("configmaps")!, customResourceDefinition: "widgets.example.com",
    additionalPrinterColumns: [
      { jsonPath: ".spec.object[*]", type: "string", description: "", format: "", priority: 0 },
      { name: "Date", jsonPath: ".spec.date", type: "date" },
      { name: "Date text", jsonPath: ".metadata.creationTimestamp", type: "date", description: "Date value" },
      { name: "Integer", jsonPath: ".spec.text", type: "integer" },
      { name: "Index", jsonPath: ".spec.array[0]", type: "integer" },
      { name: "String", jsonPath: ".spec.array", type: "string", format: "name", priority: 2 },
      { name: "Number", jsonPath: ".spec.number", type: "number" },
      { name: "Invalid number", jsonPath: ".spec.text", type: "number" },
      { name: "Boolean", jsonPath: ".spec.ready", type: "boolean" },
      { name: "Invalid boolean", jsonPath: ".spec.text", type: "boolean" },
      { jsonPath: ".spec.number" },
      { name: "Missing path" },
      { name: "Unknown", jsonPath: ".spec.text", type: "unknown" },
      { name: "Invalid path", jsonPath: ".spec[broken", type: "string" },
    ] };
  const table = tableResponse({ apiVersion: "example.com/v1", kind: "Widget", metadata: { name: "one", creationTimestamp: timestamp },
    spec: { object: { first: "value", second: "ignored" }, date: 42, text: "text", array: [1, 2], number: 7, ready: true } }, resource, representation, "Metadata") as {
      columnDefinitions: Array<{ name: string; type: string; format: string; priority: number; description: string }>;
      rows: Array<{ cells: unknown[] }>;
    };
  assert.deepEqual(table.rows[0]?.cells, ["one", "value", null, "0s", null, 1, "[1,2]", 7, null, true, null, null, null, null, null]);
  assert.deepEqual(table.columnDefinitions[1], { name: "", type: "string", format: "", priority: 0,
    description: "Custom resource definition column (in JSONPath format): .spec.object[*]" });
  assert.equal(table.columnDefinitions[6]?.format, "name");
  const unnamed = tableResponse({ apiVersion: "example.com/v1", kind: "Widget", metadata: {}, spec: {} }, resource, representation, "None") as {
    rows: Array<{ cells: unknown[] }>;
  };
  assert.equal(unnamed.rows[0]?.cells[0], "");

  const unknownResource = { ...registry.getByPlural("configmaps")!, kind: "Mystery", plural: "mysteries", group: "example.test" };
  const unknown = tableResponse({ apiVersion: "example.test/v1", kind: "Mystery", metadata: { name: "one" } },
    unknownResource, representation, "None") as { columnDefinitions: unknown[]; rows: Array<{ cells: unknown[]; object: null }> };
  assert.deepEqual(unknown.columnDefinitions.map((column) => (column as { name: string }).name), ["Name", "Created At"]);
  assert.deepEqual(unknown.rows[0], { cells: ["one", "0001-01-01T00:00:00Z"], object: null });
  const unknownName = tableResponse({ apiVersion: "example.test/v1", kind: "Mystery", metadata: {} },
    unknownResource, representation, "None") as { rows: Array<{ cells: unknown[] }> };
  assert.deepEqual(unknownName.rows[0]?.cells, ["", "0001-01-01T00:00:00Z"]);
  const unnamedVersion = render("customresourcedefinitions", "apiextensions.k8s.io", {
    apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata: { name: "widgets.example.test" },
    spec: { scope: "Namespaced", group: "example.test", names: { kind: "Widget" }, versions: [{ served: true, storage: false }] },
  });
  assert.equal(unnamedVersion.rows[0]?.cells[2], "");
  assert.deepEqual(tableResponse({ kind: "Status", apiVersion: "v1", metadata: {} }, unknownResource, representation, "None"),
    { kind: "Status", apiVersion: "v1", metadata: {} });
  assert.deepEqual(tableResponse({ kind: "Mystery", metadata: {} }, unknownResource, { format: "json", kind: "Table" } as never, "None"),
    { kind: "Mystery", metadata: {} });
});
