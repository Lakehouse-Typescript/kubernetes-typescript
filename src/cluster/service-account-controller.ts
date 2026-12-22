import { randomUUID } from "node:crypto";
import { ApiError } from "../api/errors.js";
import type { ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore, StoreChange } from "../storage/object-store.js";
import { runWatchLoop } from "../storage/watch-loop.js";
import { withAbortSignal } from "../storage/abortable.js";
import { KeyedReconcileQueue } from "./keyed-reconcile-queue.js";

const serviceAccountSyncConcurrency = 16;

export class ServiceAccountController {
  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
  ) {}

  async run(signal: AbortSignal): Promise<void> {
    const namespaces = this.registry.getByPlural("namespaces");
    const serviceAccounts = this.registry.getByPlural("serviceaccounts");
    if (namespaces === undefined || serviceAccounts === undefined) return;

    const queue = new KeyedReconcileQueue(signal, serviceAccountSyncConcurrency,
      (namespace) => withAbortSignal(this.ensureDefaultServiceAccount(namespace, signal), signal),
      (error) => console.error("service account reconciliation failed", error));
    await Promise.all([
      this.watchResource(namespaces, signal, (change) => {
        if (change.type === "DELETED") return;
        const name = change.object.metadata.name;
        if (typeof name === "string" && name !== "") queue.request(name);
      }),
      this.watchResource(serviceAccounts, signal, (change) => {
        if (change.type !== "DELETED" || change.object.metadata.name !== "default") return;
        const namespace = change.object.metadata.namespace;
        if (typeof namespace === "string" && namespace !== "") queue.request(namespace);
      }),
    ]);
    await queue.settled();
  }

  async ensureDefaultServiceAccount(namespaceName: string, signal?: AbortSignal): Promise<void> {
    const namespaces = this.registry.getByPlural("namespaces");
    const serviceAccounts = this.registry.getByPlural("serviceaccounts");
    if (namespaces === undefined || serviceAccounts === undefined) return;
    const namespace = await this.store.get(namespaces, undefined, namespaceName, { signal });
    if (namespace === undefined || namespace.metadata.deletionTimestamp !== undefined) return;
    const phase = namespace.status?.phase;
    if (typeof phase === "string" && phase !== "Active") return;
    if (await this.store.get(serviceAccounts, namespaceName, "default", { signal }) !== undefined) return;
    signal?.throwIfAborted();

    const now = new Date().toISOString();
    const serviceAccount: KubernetesObject = {
      apiVersion: "v1",
      kind: "ServiceAccount",
      metadata: {
        name: "default",
        namespace: namespaceName,
        uid: randomUUID(),
        creationTimestamp: now,
      },
      secrets: [],
      imagePullSecrets: [],
    };
    try {
      await this.store.create(serviceAccounts, serviceAccount);
    } catch (error) {
      if (!(error instanceof ApiError) || error.reason !== "AlreadyExists") throw error;
    }
  }

  private async watchResource(
    resource: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
    signal: AbortSignal,
    onChange: (change: StoreChange) => Promise<void> | void,
  ): Promise<void> {
    await runWatchLoop(this.store, { resource, includeInitialState: true }, signal, {
      onChange,
      onError: (error) => console.error("service account watch failed", error),
    });
  }
}
