import {
  legacyTokenInvalidSinceLabel, legacyTokenLastUsedLabel, serviceAccountNameAnnotation,
  serviceAccountTokenSecretType, serviceAccountUidAnnotation,
} from "../auth/service-account-tokens.js";
import { ApiError } from "../api/errors.js";
import { records } from "../api/json.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";
import { waitForAbort } from "../storage/watch-loop.js";
import { legacyTokenTrackingConfigMap, parseUtcDate, utcDate } from "./legacy-token-tracking.js";
import { podSecretNames } from "./service-account-admission.js";

export class LegacyTokenCleaner {
  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    private readonly deleteSecret: (resource: ResourceDefinition, secret: KubernetesObject) => Promise<void>,
    private readonly cleanupPeriodMs = 365 * 86_400_000,
    private readonly intervalMs = 86_400_000,
    private readonly now: () => number = Date.now,
  ) {
    if (!Number.isSafeInteger(cleanupPeriodMs) || cleanupPeriodMs <= 0 ||
        !Number.isSafeInteger(intervalMs) || intervalMs <= 0) throw new Error("invalid legacy token cleanup interval");
  }

  async run(signal: AbortSignal): Promise<void> {
    while (!signal.aborted) {
      try {
        await this.evaluate();
      } catch (error) {
        console.error("legacy token cleanup failed", error);
      }
      await waitForAbort(signal, this.intervalMs);
    }
  }

  async evaluate(): Promise<void> {
    const maps = this.registry.getByPlural("configmaps");
    const secrets = this.registry.getByPlural("secrets");
    const accounts = this.registry.getByPlural("serviceaccounts");
    const pods = this.registry.getByPlural("pods");
    if (maps === undefined || secrets === undefined || accounts === undefined || pods === undefined) return;
    const tracking = await this.store.get(maps, "kube-system", legacyTokenTrackingConfigMap);
    const since = parseUtcDate(tracking?.data?.since);
    const now = this.now();
    if (since === undefined || now < since + 86_400_000 + this.cleanupPeriodMs) return;
    const cutoff = now - this.cleanupPeriodMs;
    const cutoffDate = utcDate(new Date(cutoff));
    const today = utcDate(new Date(now));
    const list = await this.store.list(secrets);
    const mounted = new Map<string, Set<string>>();
    for (const secret of list.items) {
      const namespace = secret.metadata.namespace, name = secret.metadata.name;
      const created = Date.parse(secret.metadata.creationTimestamp ?? "");
      if (secret.type !== serviceAccountTokenSecretType || namespace === undefined || name === undefined ||
          secret.metadata.deletionTimestamp !== undefined || !Number.isFinite(created) || created >= cutoff) continue;
      const lastUsed = secret.metadata.labels?.[legacyTokenLastUsedLabel];
      if (lastUsed !== undefined && (parseUtcDate(lastUsed) === undefined || lastUsed >= cutoffDate)) continue;
      const accountName = secret.metadata.annotations?.[serviceAccountNameAnnotation];
      if (!accountName) continue;
      const account = await this.store.get(accounts, namespace, accountName);
      const uid = secret.metadata.annotations?.[serviceAccountUidAnnotation];
      if (account === undefined || uid && uid !== account.metadata.uid ||
          !records(account.secrets).some((ref) => ref.name === name)) continue;
      let used = mounted.get(namespace);
      if (used === undefined) {
        used = new Set((await this.store.list(pods, namespace)).items.flatMap(podSecretNames));
        mounted.set(namespace, used);
      }
      if (used.has(name)) continue;
      const invalidSince = secret.metadata.labels?.[legacyTokenInvalidSinceLabel];
      try {
        if (parseUtcDate(invalidSince) === undefined) {
          const updated = structuredClone(secret);
          updated.metadata.labels = { ...updated.metadata.labels, [legacyTokenInvalidSinceLabel]: today };
          await this.store.update(secrets, updated, secret.metadata.resourceVersion);
        } else if (invalidSince! < cutoffDate) {
          await this.deleteSecret(secrets, secret);
        }
      } catch (error) {
        if (!(error instanceof ApiError && (error.reason === "Conflict" || error.reason === "NotFound"))) throw error;
      }
    }
  }
}
