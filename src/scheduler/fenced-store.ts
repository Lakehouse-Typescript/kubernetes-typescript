import type { ResourceDefinition } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore, StoreTransactionOperation } from "../storage/object-store.js";

const writes = new Set<PropertyKey>(["create", "update", "delete", "transact"]);

// A scheduling pass can outlive the leader lease. Check before each write, so a
// stopped scheduler never competes with the new leader. The scheduler learns of its
// own writes from written(), without the delay of the watch.
export function fencedStore(
  store: ObjectStore, assertActive: () => void, written: (resource: ResourceDefinition, object: KubernetesObject) => void,
): ObjectStore {
  return new Proxy(store, {
    get(target, property) {
      const value: unknown = Reflect.get(target, property, target);
      if (typeof value !== "function") return value;
      const method = value as (...args: unknown[]) => unknown;
      if (!writes.has(property)) return method.bind(target);
      return async (...args: unknown[]) => {
        assertActive();
        const result = await method.apply(target, args);
        if (property === "create" || property === "update") written(args[0] as ResourceDefinition, result as KubernetesObject);
        else if (property === "transact") {
          (args[0] as StoreTransactionOperation[]).forEach((operation, index) => {
            const object = (result as KubernetesObject[])[index];
            if (operation.type !== "delete" && object !== undefined) written(operation.resource, object);
          });
        }
        return result;
      };
    },
  });
}
