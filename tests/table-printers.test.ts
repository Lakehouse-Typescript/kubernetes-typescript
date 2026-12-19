import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../src/api/resources.js";
import { supportsTableResponse, tableIncludeObject, tableResponse } from "../src/api/table-response.js";
import type { KubernetesObject } from "../src/api/types.js";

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
