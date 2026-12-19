import {
  serviceAccountNameAnnotation, serviceAccountTokenSecretType, serviceAccountUidAnnotation,
  type ServiceAccountTokenService,
} from "../auth/service-account-tokens.js";
import { ApiError } from "../api/errors.js";
import { records } from "../api/json.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";
import { runWatchLoop } from "../storage/watch-loop.js";
import { NamespacedReconcileQueue } from "./namespaced-reconcile-queue.js";

interface DeletedToken {
  name: string;
  account: string;
  accountUid?: string;
}

export class ServiceAccountTokenController {
  private readonly deleted = new Map<string, DeletedToken[]>();

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    private readonly tokens: Pick<ServiceAccountTokenService, "issueLegacyToken">,
    private readonly rootCa?: string,
    private readonly deleteSecret: (resource: ResourceDefinition, secret: KubernetesObject) => Promise<void> =
      async (resource, secret) => { await store.delete(resource, secret.metadata.namespace, secret.metadata.name!, secret.metadata.resourceVersion); },
    private readonly onError: (error: unknown) => void = (error) => console.error("service account token reconciliation failed", error),
  ) {}

  async run(signal: AbortSignal): Promise<void> {
    const accounts = this.registry.getByPlural("serviceaccounts");
    const secrets = this.registry.getByPlural("secrets");
    if (accounts === undefined || secrets === undefined) return;
    const queue = new NamespacedReconcileQueue(signal, async (namespace) => {
      if (namespace !== undefined) await this.reconcile(namespace);
    }, this.onError);
    const tasks = [accounts, secrets].map((resource) => runWatchLoop(this.store,
      { resource, includeInitialState: true }, signal, {
        onChange: (change) => {
          const object = change.object;
          const namespace = object.metadata.namespace;
          if (namespace === undefined || resource === secrets && object.type !== serviceAccountTokenSecretType) return;
          if (resource === secrets && change.type === "DELETED") {
            const name = object.metadata.name;
            const account = object.metadata.annotations?.[serviceAccountNameAnnotation];
            if (name && account) {
              const accountUid = object.metadata.annotations?.[serviceAccountUidAnnotation];
              const entries = this.deleted.get(namespace) ?? [];
              entries.push({ name, account, ...(accountUid ? { accountUid } : {}) });
              this.deleted.set(namespace, entries);
            }
          }
          void queue.request(namespace);
        },
        onReconnect: () => {
          for (const namespace of this.deleted.keys()) void queue.request(namespace);
        },
        onError: this.onError,
      }));
    try {
      await Promise.all(tasks);
    } finally {
      await queue.settled();
    }
  }

  async reconcile(namespace: string): Promise<void> {
    const accounts = this.registry.getByPlural("serviceaccounts");
    const secrets = this.registry.getByPlural("secrets");
    if (accounts === undefined || secrets === undefined) return;
    const [accountList, secretList] = await Promise.all([
      this.store.list(accounts, namespace), this.store.list(secrets, namespace),
    ]);
    const byName = new Map(accountList.items.map((account) => [account.metadata.name, account]));
    const deleted = this.deleted.get(namespace) ?? [];
    for (const entry of deleted) {
      const account = byName.get(entry.account);
      if (account === undefined || entry.accountUid && account.metadata.uid !== entry.accountUid) continue;
      const refs = records(account.secrets);
      if (!refs.some((ref) => ref.name === entry.name)) continue;
      const updated = structuredClone(account);
      updated.secrets = refs.filter((ref) => ref.name !== entry.name);
      const saved = await this.store.update(accounts, updated, account.metadata.resourceVersion);
      byName.set(entry.account, saved);
    }
    this.deleted.delete(namespace);
    for (const secret of secretList.items) {
      if (secret.type !== serviceAccountTokenSecretType || secret.metadata.deletionTimestamp !== undefined) continue;
      const name = secret.metadata.annotations?.[serviceAccountNameAnnotation];
      if (!name) continue;
      const uid = secret.metadata.annotations?.[serviceAccountUidAnnotation];
      const account = byName.get(name);
      if (account === undefined || uid && account.metadata.uid !== uid) {
        await this.deleteSecret(secrets, secret);
        continue;
      }
      if (account.metadata.deletionTimestamp !== undefined || !account.metadata.uid) continue;
      const data = secret.data ?? {};
      const ca = this.rootCa ? Buffer.from(this.rootCa).toString("base64") : undefined;
      const ns = Buffer.from(namespace).toString("base64");
      const needsCa = ca !== undefined && data["ca.crt"] !== ca;
      const needsNamespace = !data.namespace;
      const needsToken = !data.token;
      if (!needsCa && !needsNamespace && !needsToken) continue;
      if (secret.immutable === true) {
        this.onError(new Error("cannot populate immutable service account token secret " + namespace + "/" + secret.metadata.name));
        continue;
      }
      const updated = structuredClone(secret);
      updated.data = { ...data };
      if (needsCa) updated.data["ca.crt"] = ca;
      if (needsNamespace) updated.data.namespace = ns;
      if (needsToken) updated.data.token = Buffer.from(this.tokens.issueLegacyToken(account, secret)).toString("base64");
      updated.metadata.annotations = { ...updated.metadata.annotations,
        [serviceAccountNameAnnotation]: name, [serviceAccountUidAnnotation]: account.metadata.uid };
      try {
        await this.store.update(secrets, updated, secret.metadata.resourceVersion);
      } catch (error) {
        if (!(error instanceof ApiError && (error.reason === "Conflict" || error.reason === "NotFound"))) throw error;
      }
    }
  }
}
