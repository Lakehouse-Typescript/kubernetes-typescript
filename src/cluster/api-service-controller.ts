import { isDeepStrictEqual } from "node:util";
import { ApiError } from "../api/errors.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import { isRecord, type KubernetesObject } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";
import { waitForAbort } from "../storage/watch-loop.js";

export interface ApiServiceProbeResult {
  available: boolean;
  reason: string;
  message: string;
}

export interface ApiServiceAvailabilityControllerOptions {
  resyncIntervalMs?: number;
  onError?: (error: unknown) => void;
}

export class ApiServiceAvailabilityController {
  private readonly resyncIntervalMs: number;
  private readonly onError: (error: unknown) => void;

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    private readonly probe: (apiService: KubernetesObject) => Promise<ApiServiceProbeResult>,
    options: ApiServiceAvailabilityControllerOptions = {},
  ) {
    this.resyncIntervalMs = options.resyncIntervalMs ?? 15_000;
    this.onError = options.onError ?? ((error) => console.error("APIService availability reconciliation failed", error));
  }

  async run(signal: AbortSignal): Promise<void> {
    const apiServices = this.registry.getByPlural("apiservices", "apiregistration.k8s.io", "v1");
    if (apiServices === undefined) return;

    while (!signal.aborted) {
      try {
        const snapshot = await this.store.list(apiServices);
        for (let offset = 0; offset < snapshot.items.length; offset += 8) {
          if (signal.aborted) return;
          const batch = snapshot.items.slice(offset, offset + 8);
          await Promise.all(batch.map(async (apiService) => {
            let result: ApiServiceProbeResult;
            try {
              result = await this.probe(apiService);
            } catch (error) {
              if (signal.aborted) return;
              this.onError(error);
              result = {
                available: false,
                reason: "FailedDiscoveryCheck",
                message: error instanceof Error ? error.message : "APIService discovery check failed",
              };
            }
            if (signal.aborted) return;
            try {
              await this.reconcileStatus(apiServices, apiService, result);
            } catch (error) {
              this.onError(error);
            }
          }));
        }
      } catch (error) {
        if (signal.aborted) return;
        this.onError(error);
      }
      await waitForAbort(signal, this.resyncIntervalMs);
    }
  }

  private async reconcileStatus(
    resource: ResourceDefinition,
    apiService: KubernetesObject,
    result: ApiServiceProbeResult,
  ): Promise<void> {
    const name = apiService.metadata.name;
    if (typeof name !== "string" || name === "") return;

    for (let attempt = 0; attempt < 3; attempt += 1) {
      const current = attempt === 0
        ? apiService
        : await this.store.get(resource, undefined, name);
      if (current === undefined || !isDeepStrictEqual(current.spec, apiService.spec)) return;

      const oldStatus = isRecord(current.status) ? current.status : {};
      const previousConditions = Array.isArray(oldStatus.conditions) ? oldStatus.conditions : [];
      const previous = previousConditions.map((condition) => isRecord(condition) ? condition : undefined)
        .find((condition) => condition?.type === "Available");
      const status = result.available ? "True" : "False";
      const condition = {
        type: "Available",
        status,
        lastTransitionTime: previous?.status === status && typeof previous.lastTransitionTime === "string"
          ? previous.lastTransitionTime
          : new Date().toISOString(),
        reason: result.reason,
        message: result.message,
      };
      const conditions = previousConditions.filter((entry) => !isRecord(entry) || entry.type !== "Available");
      conditions.push(condition);
      const nextStatus = { ...oldStatus, conditions };
      if (isDeepStrictEqual(oldStatus, nextStatus)) return;

      const updated = structuredClone(current);
      updated.status = nextStatus;
      try {
        await this.store.update(resource, updated, current.metadata.resourceVersion);
        return;
      } catch (error) {
        if (error instanceof ApiError && error.reason === "Conflict") {
          if (attempt < 2) continue;
          return;
        }
        throw error;
      }
    }
  }
}
