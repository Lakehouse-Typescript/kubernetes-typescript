import {
  persistentVolumeClaimProtectionFinalizer,
  persistentVolumeProtectionFinalizer,
} from "../api/finalizers.js";
import { record } from "../api/json.js";
import { isDeepStrictEqual } from "node:util";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore, StoreChange } from "../storage/object-store.js";
import { runWatchLoop, waitForAbort } from "../storage/watch-loop.js";

function podClaimNames(pod: KubernetesObject): string[] {
  const volumes = pod.spec?.volumes;
  if (!Array.isArray(volumes)) return [];
  return volumes.flatMap((value) => {
    const volume = record(value);
    const claimName = record(volume?.persistentVolumeClaim)?.claimName;
    if (typeof claimName === "string" && claimName !== "") return [claimName];
    if (record(volume?.ephemeral) !== undefined && typeof volume?.name === "string" &&
      typeof pod.metadata.name === "string") return [pod.metadata.name + "-" + volume.name];
    return [];
  });
}

export function podUsesClaimForProtection(pod: KubernetesObject, claim: KubernetesObject): boolean {
  if (pod.metadata.namespace !== claim.metadata.namespace || typeof pod.spec?.nodeName !== "string" ||
    pod.spec.nodeName === "" || typeof claim.metadata.name !== "string") return false;
  const volumes = pod.spec.volumes;
  if (!Array.isArray(volumes)) return false;
  return volumes.some((value) => {
    const volume = record(value);
    if (record(volume?.persistentVolumeClaim)?.claimName === claim.metadata.name) return true;
    if (record(volume?.ephemeral) === undefined || typeof volume?.name !== "string" ||
      typeof pod.metadata.name !== "string" || pod.metadata.name + "-" + volume.name !== claim.metadata.name) return false;
    if (pod.metadata.deletionTimestamp !== undefined && pod.metadata.deletionGracePeriodSeconds === 0) return false;
    return claim.metadata.ownerReferences?.some((owner) =>
      owner.controller === true && typeof pod.metadata.uid === "string" && owner.uid === pod.metadata.uid) === true;
  });
}

export class VolumeProtectionController {
  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    private readonly update: (resource: ResourceDefinition, object: KubernetesObject) => Promise<void>,
  ) {}

  async run(signal: AbortSignal): Promise<void> {
    const volumes = this.registry.getByPlural("persistentvolumes", "", "v1");
    const claims = this.registry.getByPlural("persistentvolumeclaims", "", "v1");
    const pods = this.registry.getByPlural("pods", "", "v1");
    if (volumes === undefined || claims === undefined || pods === undefined) return;
    const pending = new Set<string>();
    let processing: Promise<void> | undefined;
    const onError = (error: unknown): void => console.error("volume protection reconciliation failed", error);
    const processPending = (): void => {
      if (processing !== undefined || signal.aborted) return;
      processing = (async () => {
        while (pending.size > 0 && !signal.aborted) {
          const key = pending.values().next().value as string;
          pending.delete(key);
          const [namespaced, ns, name] = JSON.parse(key) as [boolean, string, string];
          try {
            await this.reconcile(namespaced ? claims : volumes, ns || undefined, name, pods);
          } catch (error) {
            onError(error);
            pending.add(key);
            await waitForAbort(signal, 250);
          }
        }
      })().finally(() => {
        processing = undefined;
        if (pending.size > 0 && !signal.aborted) processPending();
      });
    };
    const enqueue = (resource: ResourceDefinition, object: KubernetesObject): void => {
      if (typeof object.metadata.name !== "string") return;
      const namespace = resource.namespaced ? object.metadata.namespace : "";
      if (namespace === undefined) return;
      pending.add(JSON.stringify([resource.namespaced, namespace, object.metadata.name]));
      processPending();
    };
    const podChange = (change: StoreChange): void => {
      const usage = (pod: KubernetesObject | undefined): unknown => pod === undefined ? undefined : [
        pod.metadata.uid, pod.metadata.namespace, pod.metadata.name, pod.metadata.deletionTimestamp,
        pod.metadata.deletionGracePeriodSeconds, pod.spec?.nodeName, pod.spec?.volumes,
      ];
      if (change.type === "MODIFIED" && isDeepStrictEqual(usage(change.previous), usage(change.object))) return;
      for (const pod of [change.previous, change.object]) {
        if (pod === undefined || typeof pod.metadata.namespace !== "string") continue;
        for (const name of podClaimNames(pod)) {
          enqueue(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim",
            metadata: { name, namespace: pod.metadata.namespace } });
        }
      }
    };
    const rescanClaims = async (): Promise<void> => {
      for (const claim of (await this.store.list(claims)).items) {
        if (claim.metadata.deletionTimestamp !== undefined) enqueue(claims, claim);
      }
    };
    await Promise.all([
      ...[volumes, claims].map((resource) => runWatchLoop(this.store, { resource, includeInitialState: true }, signal, {
        onInitial: (changes) => { for (const change of changes) enqueue(resource, change.object); },
        onChange: (change) => enqueue(resource, change.object),
        onReconnect: () => {}, onError,
      })),
      runWatchLoop(this.store, { resource: pods, includeInitialState: true }, signal, {
        onInitial: (changes) => { for (const change of changes) podChange(change); },
        onChange: podChange, onReconnect: rescanClaims, onError,
      }),
    ]);
    await processing;
  }

  private async reconcile(
    resource: ResourceDefinition, namespace: string | undefined, name: string, pods: ResourceDefinition,
  ): Promise<void> {
    const current = await this.store.get(resource, namespace, name);
    if (current === undefined) return;
    const finalizer = resource.namespaced ? persistentVolumeClaimProtectionFinalizer : persistentVolumeProtectionFinalizer;
    const finalizers = current.metadata.finalizers ?? [];
    const hasFinalizer = finalizers.includes(finalizer);
    if (current.metadata.deletionTimestamp === undefined) {
      if (hasFinalizer) return;
      const updated = structuredClone(current);
      updated.metadata.finalizers = [...finalizers, finalizer];
      await this.update(resource, updated);
      return;
    }
    if (!hasFinalizer) return;
    if (resource.namespaced) {
      const livePods = await this.store.list(pods, namespace);
      if (livePods.items.some((pod) => podUsesClaimForProtection(pod, current))) return;
    } else if (current.status?.phase === "Bound") return;
    const updated = structuredClone(current);
    const remaining = finalizers.filter((entry) => entry !== finalizer);
    if (remaining.length === 0) delete updated.metadata.finalizers;
    else updated.metadata.finalizers = remaining;
    await this.update(resource, updated);
  }
}
