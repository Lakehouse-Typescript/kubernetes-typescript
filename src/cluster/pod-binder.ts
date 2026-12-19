import { randomUUID } from "node:crypto";
import { ApiError, notFound } from "../api/errors.js";
import type { ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";

export class PodBinder {
  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
  ) {}

  async bind(
    namespace: string,
    podName: string,
    nodeName: string,
    dryRun = false,
  ): Promise<KubernetesObject> {
    const pods = this.registry.getByPlural("pods");
    const nodes = this.registry.getByPlural("nodes");
    if (pods === undefined || nodes === undefined) throw new Error("Pod and Node APIs are required for binding");
    const pod = await this.store.get(pods, namespace, podName);
    if (pod === undefined) throw notFound("Pod", podName, namespace);
    const node = await this.store.get(nodes, undefined, nodeName);
    if (node === undefined) throw notFound("Node", nodeName);
    const spec = pod.spec;
    if (spec === undefined) throw new ApiError("Invalid", "Pod spec is required for binding");
    if (typeof spec.nodeName === "string" && spec.nodeName !== "") {
      throw new ApiError("Conflict", "Pod " + podName + " is already assigned to node " + spec.nodeName, {
        name: podName,
        kind: "Pod",
      });
    }
    if (pod.metadata.deletionTimestamp !== undefined) {
      throw new ApiError("Conflict", "Pod " + podName + " is terminating", {
        name: podName,
        kind: "Pod",
      });
    }

    const now = new Date().toISOString();
    const currentStatus = pod.status ?? {};
    const nextStatus = structuredClone(currentStatus);
    delete nextStatus.nominatedNodeName;
    const currentConditions = Array.isArray(currentStatus.conditions)
      ? currentStatus.conditions.filter((condition) =>
        typeof condition !== "object" ||
        condition === null ||
        (condition as Record<string, unknown>).type !== "PodScheduled",
      )
      : [];
    const updated: KubernetesObject = {
      ...structuredClone(pod),
      spec: { ...structuredClone(spec), nodeName },
      status: {
        ...nextStatus,
        conditions: [
          ...currentConditions,
          {
            type: "PodScheduled",
            status: "True",
            reason: "Scheduled",
            message: "Successfully assigned " + namespace + "/" + podName + " to " + nodeName,
            lastTransitionTime: now,
          },
        ],
      },
    };
    if (!dryRun) await this.store.update(pods, updated, pod.metadata.resourceVersion, { subresource: "binding" });

    return {
      apiVersion: "v1",
      kind: "Binding",
      metadata: {
        name: podName,
        namespace,
        uid: randomUUID(),
        creationTimestamp: now,
      },
      target: {
        apiVersion: "v1",
        kind: "Node",
        name: nodeName,
        ...(node.metadata.uid === undefined ? {} : { uid: node.metadata.uid }),
      },
    };
  }
}
