import { randomUUID } from "node:crypto";
import { ApiError } from "../api/errors.js";
import type { ResourceRegistry } from "../api/resources.js";
import type { ObjectStore } from "../storage/object-store.js";
import { runWatchLoop, waitForAbort } from "../storage/watch-loop.js";

export const legacyTokenTrackingConfigMap = "kube-apiserver-legacy-service-account-token-tracking";

export function utcDate(value: Date): string {
  return value.toISOString().slice(0, 10);
}

export function parseUtcDate(value: unknown): number | undefined {
  if (typeof value !== "string" || !/^\d{4}-\d{2}-\d{2}$/.test(value)) return undefined;
  const time = Date.parse(value + "T00:00:00Z");
  return Number.isFinite(time) && utcDate(new Date(time)) === value ? time : undefined;
}

export class LegacyTokenTracking {
  private lastCreation = 0;

  constructor(private readonly store: ObjectStore, private readonly registry: ResourceRegistry) {}

  async ensure(): Promise<void> {
    const resource = this.registry.getByPlural("configmaps");
    if (resource === undefined) return;
    const current = await this.store.get(resource, "kube-system", legacyTokenTrackingConfigMap);
    if (current !== undefined) {
      if (parseUtcDate(current.data?.since) !== undefined) return;
      const updated = structuredClone(current);
      updated.data = { ...updated.data, since: utcDate(new Date()) };
      try {
        await this.store.update(resource, updated, current.metadata.resourceVersion);
      } catch (error) {
        if (!(error instanceof ApiError && error.reason === "Conflict")) throw error;
      }
      return;
    }
    try {
      await this.store.create(resource, { apiVersion: "v1", kind: "ConfigMap", metadata: {
        name: legacyTokenTrackingConfigMap, namespace: "kube-system", uid: randomUUID(), creationTimestamp: new Date().toISOString(),
      }, data: { since: utcDate(new Date()) } });
      this.lastCreation = Date.now();
    } catch (error) {
      if (!(error instanceof ApiError && error.reason === "AlreadyExists")) throw error;
    }
  }

  async run(signal: AbortSignal): Promise<void> {
    const resource = this.registry.getByPlural("configmaps");
    if (resource === undefined) return;
    await runWatchLoop(this.store, { resource, namespace: "kube-system", includeInitialState: true }, signal, {
      onInitial: async () => { await this.ensure(); },
      onChange: async (change) => {
        if (change.object.metadata.name !== legacyTokenTrackingConfigMap) return;
        if (change.type === "DELETED" && this.lastCreation > 0) {
          await waitForAbort(signal, Math.max(0, this.lastCreation + 30 * 60_000 - Date.now()));
        }
        if (!signal.aborted) await this.ensure();
      },
      onError: (error) => console.error("legacy token tracking failed", error),
    });
  }
}
