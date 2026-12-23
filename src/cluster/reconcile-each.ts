import { forEachConcurrently } from "./slow-start-batch.js";
import { controllerReference } from "./controller-object-index.js";
import type { StoreChange } from "../storage/object-store.js";
import { ApiError, isNamespaceTerminating } from "../api/errors.js";
import type { KubernetesObject } from "../api/types.js";
import type { NamespacedReconcileQueue } from "./namespaced-reconcile-queue.js";
import { RetryBackoff } from "./retry-backoff.js";

const initialRetryMs = 250;
const maximumRetryMs = 30_000;

// Runs one pass over the objects of a controller. An object that fails is reported and retried with its
// own backoff, and a conflict is raised only after the pass, so neither holds up the other objects.
export class ObjectReconciler {
  private readonly backoff = new RetryBackoff(initialRetryMs, maximumRetryMs);
  queue: NamespacedReconcileQueue | undefined;

  constructor(private readonly onError: (error: unknown) => void) {}

  requestChange(change: StoreChange, child: boolean): void {
    const namespace = change.object.metadata.namespace;
    const uid = child ? controllerReference(change.object)?.uid : change.object.metadata.uid;
    // Releases and adoption can affect any matching selector in the namespace.
    if (child && change.type === "MODIFIED" && (!change.previous || controllerReference(change.previous)?.uid !== uid)) {
      void this.queue?.request(namespace);
      return;
    }
    void this.queue?.request(namespace, uid);
  }

  async each<T>(items: Iterable<T>, objectOf: (item: T) => KubernetesObject, reconcile: (item: T) => Promise<void>, concurrency = 1): Promise<void> {
    let conflict: ApiError | undefined;
    await forEachConcurrently(items, concurrency, async (item) => {
      if (this.queue?.stopped === true) return;
      const { namespace = "", name = "", uid = "" } = objectOf(item).metadata;
      const key = [namespace, name, uid].join("/");
      try {
        await reconcile(item);
        this.backoff.forget(key);
      } catch (error) {
        if (isNamespaceTerminating(error)) return;
        if (error instanceof ApiError && error.reason === "Conflict") {
          conflict ??= error;
          return;
        }
        this.onError(error);
        this.queue?.requestAfter(namespace, this.backoff.next(key));
      }
    });
    if (conflict !== undefined) throw conflict;
  }
}
