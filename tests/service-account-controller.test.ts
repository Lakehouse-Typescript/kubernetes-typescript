import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { ServiceAccountController } from "../src/cluster/service-account-controller.js";
import type { ObjectStore } from "../src/storage/object-store.js";

function controllerForCreateError(error: unknown): ServiceAccountController {
  const registry = new ResourceRegistry();
  const namespace: KubernetesObject = {
    apiVersion: "v1", kind: "Namespace", metadata: { name: "team" }, status: { phase: "Active" },
  };
  const store = {
    async get(resource: ResourceDefinition): Promise<KubernetesObject | undefined> {
      return resource.plural === "namespaces" ? namespace : undefined;
    },
    async create(resource: ResourceDefinition): Promise<KubernetesObject> {
      assert.equal(resource.plural, "serviceaccounts");
      throw error;
    },
  } as unknown as ObjectStore;
  return new ServiceAccountController(store, registry);
}

test("default service account creation tolerates a concurrent create and reports other failures", async () => {
  await assert.doesNotReject(controllerForCreateError(new ApiError("AlreadyExists", "created concurrently"))
    .ensureDefaultServiceAccount("team"));
  await assert.rejects(controllerForCreateError(new Error("storage unavailable")).ensureDefaultServiceAccount("team"),
    /storage unavailable/);
});
