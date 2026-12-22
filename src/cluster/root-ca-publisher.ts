import { randomUUID, X509Certificate } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { ApiError } from "../api/errors.js";
import type { ResourceRegistry } from "../api/resources.js";
import type { ObjectStore } from "../storage/object-store.js";
import { runWatchLoop } from "../storage/watch-loop.js";
import { NamespacedReconcileQueue } from "./namespaced-reconcile-queue.js";

const configMapName = "kube-root-ca.crt";
const descriptionKey = "kubernetes.io/description";
const description = "Contains a CA bundle that can be used to verify the kube-apiserver when using internal endpoints such as the internal service IP or kubernetes.default.svc. " +
  "No other usage is guaranteed across distributions of Kubernetes clusters.";

export function validateRootCaBundle(bundle: string): string {
  const certificates = bundle.match(/-----BEGIN CERTIFICATE-----[\s\S]*?-----END CERTIFICATE-----/g);
  if (certificates === null || certificates.length === 0) throw new Error("root CA bundle must contain a PEM certificate");
  for (const certificate of certificates) new X509Certificate(certificate);
  return bundle;
}

export class RootCaPublisher {
  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    private readonly bundle: string | undefined,
    private readonly onError: (error: unknown) => void = (error) => console.error("root CA publication failed", error),
  ) {
    if (bundle !== undefined) validateRootCaBundle(bundle);
  }

  async run(signal: AbortSignal): Promise<void> {
    if (this.bundle === undefined) return;
    const namespaces = this.registry.getByPlural("namespaces");
    const configMaps = this.registry.getByPlural("configmaps");
    if (namespaces === undefined || configMaps === undefined) return;
    const queue = new NamespacedReconcileQueue(signal, async (namespace) => {
      if (namespace !== undefined) await this.reconcile(namespace);
    }, this.onError);
    try {
      await Promise.all([
        runWatchLoop(this.store, { resource: namespaces, includeInitialState: true }, signal, {
          onChange: (change) => {
            if (change.type !== "DELETED" && change.object.metadata.name) void queue.request(change.object.metadata.name);
          },
          onError: this.onError,
        }),
        runWatchLoop(this.store, { resource: configMaps, includeInitialState: true }, signal, {
          onChange: (change) => {
            if (change.object.metadata.name === configMapName && change.object.metadata.namespace) {
              void queue.request(change.object.metadata.namespace);
            }
          },
          onError: this.onError,
        }),
      ]);
    } finally {
      await queue.settled();
    }
  }

  async reconcile(namespaceName: string): Promise<void> {
    const bundle = this.bundle;
    if (bundle === undefined) return;
    const namespaces = this.registry.getByPlural("namespaces");
    const configMaps = this.registry.getByPlural("configmaps");
    if (namespaces === undefined || configMaps === undefined) return;
    const namespace = await this.store.get(namespaces, undefined, namespaceName);
    if (namespace === undefined || namespace.metadata.deletionTimestamp !== undefined || namespace.status?.phase === "Terminating") return;
    const current = await this.store.get(configMaps, namespaceName, configMapName);
    const data = { "ca.crt": bundle };
    if (current === undefined) {
      try {
        await this.store.create(configMaps, {
          apiVersion: "v1", kind: "ConfigMap",
          metadata: {
            name: configMapName, namespace: namespaceName, uid: randomUUID(),
            creationTimestamp: new Date().toISOString(), annotations: { [descriptionKey]: description },
          },
          data,
        });
      } catch (error) {
        if (!(error instanceof ApiError) || error.reason !== "AlreadyExists") throw error;
      }
      return;
    }
    if (current.metadata.deletionTimestamp !== undefined) return;
    if (isDeepStrictEqual(current.data, data) && current.metadata.annotations?.[descriptionKey]) return;
    if (current.immutable === true && !isDeepStrictEqual(current.data, data)) {
      this.onError(new Error("cannot update immutable root CA ConfigMap in " + namespaceName));
      return;
    }
    const updated = structuredClone(current);
    updated.data = data;
    updated.metadata.annotations = { ...updated.metadata.annotations, [descriptionKey]: description };
    await this.store.update(configMaps, updated, current.metadata.resourceVersion);
  }
}
