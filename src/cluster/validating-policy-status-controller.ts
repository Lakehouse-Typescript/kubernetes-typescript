import { ApiError } from "../api/errors.js";
import type { ResourceRegistry } from "../api/resources.js";
import { isRecord, type KubernetesObject } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";
import { runWatchLoop } from "../storage/watch-loop.js";
import { validatingPolicyTypeWarnings } from "./validating-policy-typechecking.js";

export class ValidatingPolicyStatusController {
  constructor(private readonly store: ObjectStore, private readonly registry: ResourceRegistry) {}

  async run(signal: AbortSignal): Promise<void> {
    const resource = this.registry.getByPlural("validatingadmissionpolicies", "admissionregistration.k8s.io", "v1");
    if (resource === undefined) return;
    await runWatchLoop(this.store, { resource, includeInitialState: true }, signal, {
      onChange: async (change) => {
        if (change.type === "DELETED") return;
        const policy = change.object;
        const generation = policy.metadata.generation ?? 1;
        const status = isRecord(policy.status) ? policy.status : {};
        if (typeof status.observedGeneration === "number" && status.observedGeneration >= generation) return;
        const warnings = validatingPolicyTypeWarnings(policy, this.registry);
        const updated: KubernetesObject = {
          ...policy,
          status: {
            ...status,
            observedGeneration: generation,
            typeChecking: warnings.length === 0 ? {} : { expressionWarnings: warnings },
          },
        };
        try {
          await this.store.update(resource, updated, policy.metadata.resourceVersion);
        } catch (error) {
          if (!(error instanceof ApiError && (error.reason === "Conflict" || error.reason === "NotFound"))) throw error;
        }
      },
      onError: (error) => console.error("Validating admission policy status reconciliation failed", error),
    });
  }
}
