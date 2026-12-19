import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { ApiError } from "../api/errors.js";
import { addVolumeProtectionFinalizer } from "../api/finalizers.js";
import { record, records } from "../api/json.js";
import { normalizeObject, type ResourceDefinition, type ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import { ephemeralClaimIsForPod, ephemeralClaimName } from "../storage/ephemeral-volume.js";
import type { ObjectStore } from "../storage/object-store.js";
import { runWatchLoop } from "../storage/watch-loop.js";
import { NamespacedReconcileQueue } from "./namespaced-reconcile-queue.js";

export class EphemeralVolumeController {
  constructor(private readonly store: ObjectStore, private readonly registry: ResourceRegistry) {}

  async run(signal: AbortSignal): Promise<void> {
    const pods = this.registry.getByPlural("pods", "", "v1");
    const claims = this.registry.getByPlural("persistentvolumeclaims", "", "v1");
    if (pods === undefined || claims === undefined) return;
    const onError = (error: unknown): void => console.error("ephemeral volume reconciliation failed", error);
    const queue = new NamespacedReconcileQueue(signal, (namespace) => this.reconcile(pods, claims, namespace), onError);
    await Promise.all([pods, claims].map((resource) => runWatchLoop(this.store,
      { resource, includeInitialState: true }, signal, {
        onInitial: (changes) => {
          for (const change of changes) {
            if (resource === claims || records(change.object.spec?.volumes).some((volume) => record(volume.ephemeral) !== undefined)) {
              queue.requestChange(change);
            }
          }
        },
        onChange: (change) => {
          if (resource === claims) {
            if (change.type !== "MODIFIED" || !isDeepStrictEqual(change.previous?.metadata.ownerReferences, change.object.metadata.ownerReferences)) {
              queue.requestChange(change);
            }
          } else if (change.type !== "MODIFIED" ||
            change.previous?.metadata.deletionTimestamp !== change.object.metadata.deletionTimestamp ||
            !isDeepStrictEqual(change.previous?.spec?.volumes, change.object.spec?.volumes)) {
            queue.requestChange(change);
          }
        },
        onReconnect: () => { void queue.request(); }, onError,
      })));
    await queue.settled();
  }

  private async reconcile(pods: ResourceDefinition, claims: ResourceDefinition, namespace?: string): Promise<void> {
    const [podList, claimList] = await Promise.all([this.store.list(pods, namespace), this.store.list(claims, namespace)]);
    const byName = new Map(claimList.items.map((claim) => [claim.metadata.namespace + "/" + claim.metadata.name, claim]));
    for (const pod of podList.items) {
      const ns = pod.metadata.namespace, podName = pod.metadata.name, uid = pod.metadata.uid;
      if (ns === undefined || podName === undefined || uid === undefined || pod.metadata.deletionTimestamp !== undefined) continue;
      for (const volume of records(pod.spec?.volumes)) {
        const ephemeral = record(volume.ephemeral);
        if (ephemeral === undefined) continue;
        const name = ephemeralClaimName(pod, volume.name);
        const template = record(ephemeral.volumeClaimTemplate);
        if (name === undefined || template === undefined) continue;
        const key = ns + "/" + name;
        const existing = byName.get(key);
        if (existing !== undefined) {
          if (!ephemeralClaimIsForPod(existing, pod)) await this.warn(pod, String(volume.name), "PVC " + name + " is not controlled by this Pod");
          continue;
        }
        const metadata = record(template.metadata) ?? {};
        const claim = normalizeObject({
          apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
            name, namespace: ns,
            ...(record(metadata.labels) === undefined ? {} : { labels: metadata.labels }),
            ...(record(metadata.annotations) === undefined ? {} : { annotations: metadata.annotations }),
            ownerReferences: [{ apiVersion: "v1", kind: "Pod", name: podName, uid, controller: true, blockOwnerDeletion: true }],
          }, spec: template.spec,
        }, claims, ns);
        addVolumeProtectionFinalizer(claims.kind, claim.metadata);
        try {
          byName.set(key, await this.store.create(claims, claim));
        } catch (error) {
          if (error instanceof ApiError && error.reason === "AlreadyExists") continue;
          await this.warn(pod, String(volume.name), "Could not create PVC " + name + ": " + String(error));
          throw error;
        }
      }
    }
  }

  private async warn(pod: KubernetesObject, volumeName: string, message: string): Promise<void> {
    const events = this.registry.getByPlural("events", "", "v1");
    const { name, namespace, uid } = pod.metadata;
    if (events === undefined || name === undefined || namespace === undefined || uid === undefined) return;
    const suffix = createHash("sha256").update(uid + "/" + volumeName).digest("hex").slice(0, 12);
    const eventName = name.slice(0, 230) + "." + suffix;
    if (await this.store.get(events, namespace, eventName) !== undefined) return;
    const now = new Date().toISOString();
    try {
      await this.store.create(events, { apiVersion: "v1", kind: "Event", metadata: { name: eventName, namespace },
        involvedObject: { apiVersion: "v1", kind: "Pod", name, namespace, uid }, type: "Warning", reason: "FailedBinding",
        message: "ephemeral volume " + volumeName + ": " + message, firstTimestamp: now, lastTimestamp: now, count: 1,
        source: { component: "ephemeral-volume-controller" } });
    } catch (error) {
      if (!(error instanceof ApiError && error.reason === "AlreadyExists")) console.error("ephemeral volume event failed", error);
    }
  }
}
