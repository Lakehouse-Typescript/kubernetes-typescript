import assert from "node:assert/strict";
import test from "node:test";
import { ApiError, namespaceTerminating } from "../../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DaemonSetController } from "../../../src/cluster/daemon-set-controller.js";
import { DeploymentController } from "../../../src/cluster/deployment-controller.js";
import { JobController } from "../../../src/cluster/job-controller.js";
import { StatefulSetController } from "../../../src/cluster/stateful-set-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

const workloads = [
  { plural: "deployments", group: "apps", kind: "Deployment", child: "replicasets", controller: DeploymentController },
  { plural: "daemonsets", group: "apps", kind: "DaemonSet", child: "pods", controller: DaemonSetController },
  { plural: "jobs", group: "batch", kind: "Job", child: "pods", controller: JobController },
  { plural: "statefulsets", group: "apps", kind: "StatefulSet", child: "pods", controller: StatefulSetController },
] as const;

for (const workload of workloads) {
  for (const terminating of [true, false]) {
    test(`${workload.kind} handles ${terminating ? "namespace termination" : "other forbidden requests"}`, { timeout: 10_000 }, async () => {
      const registry = new ResourceRegistry();
      let attempts = 0;
      class RejectingStore extends MemoryObjectStore {
        override async create(resource: ResourceDefinition, object: KubernetesObject): Promise<KubernetesObject> {
          if (resource.plural === workload.child) {
            attempts += 1;
            throw terminating ? namespaceTerminating("retiring") : new ApiError("Forbidden", "creation denied");
          }
          return super.create(resource, object);
        }
      }
      const store = new RejectingStore();
      if (workload.kind === "DaemonSet") {
        await store.create(registry.getByPlural("nodes")!, {
          apiVersion: "v1", kind: "Node", metadata: { name: "worker", uid: "node-uid" },
        });
      }
      await store.create(registry.getByPlural(workload.plural, workload.group, "v1")!, {
        apiVersion: `${workload.group}/v1`, kind: workload.kind,
        metadata: { name: "work", namespace: "retiring", uid: "work-uid" },
        spec: { replicas: 1, parallelism: 1, manualSelector: true, serviceName: "work", selector: { matchLabels: { app: "work" } },
          template: { metadata: { labels: { app: "work" } },
            spec: { restartPolicy: "Never", containers: [{ name: "work", image: "example" }] } } },
      });
      const errors: unknown[] = [];
      const stop = new AbortController();
      const running = new workload.controller(store, registry, { onError: (error) => errors.push(error) }).run(stop.signal);
      try {
        const deadline = Date.now() + 5_000;
        while (attempts === 0 || (!terminating && errors.length === 0)) {
          if (Date.now() > deadline) assert.fail(`Child creation was not observed for ${workload.kind}: ${errors.map(String).join(", ")}`);
          await new Promise<void>((resolve) => setTimeout(resolve, 10));
        }
        await new Promise<void>((resolve) => setTimeout(resolve, 30));
        assert.equal(errors.length > 0, !terminating);
      } finally {
        stop.abort();
        await running;
      }
    });
  }
}
