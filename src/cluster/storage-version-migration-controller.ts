import { ApiError } from "../api/errors.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import { isRecord, type KubernetesObject } from "../api/types.js";
import { parseStorageRevision, type ObjectStore, type StoreListPage, type StoreListPageOptions } from "../storage/object-store.js";
import { runWatchLoop } from "../storage/watch-loop.js";
import { NamespacedReconcileQueue } from "./namespaced-reconcile-queue.js";

type Rewrite = (resource: ResourceDefinition, object: KubernetesObject) => Promise<void>;
type ListPage = (resource: ResourceDefinition, options: StoreListPageOptions) => Promise<StoreListPage>;
type Migration = { resource: ResourceDefinition; object: KubernetesObject };

function conditions(object: KubernetesObject): Record<string, unknown>[] {
  return Array.isArray(object.status?.conditions) ? object.status.conditions.filter(isRecord) : [];
}

function conditionIsTrue(object: KubernetesObject, type: string): boolean {
  return conditions(object).some((condition) => condition.type === type && condition.status === "True");
}

function withCondition(
  object: KubernetesObject, type: string, status: string, reason: string, message: string, generation?: number,
): KubernetesObject {
  const updated = structuredClone(object);
  const next = conditions(updated);
  const index = next.findIndex((condition) => condition.type === type);
  const previous = next[index];
  const condition = {
    type, status, reason, message,
    lastTransitionTime: previous?.status === status ? previous.lastTransitionTime : new Date().toISOString(),
    ...(generation === undefined ? {} : { observedGeneration: generation }),
  };
  if (index < 0) next.push(condition);
  else next[index] = condition;
  updated.status = { ...updated.status, conditions: next };
  return updated;
}

function targetKey(object: KubernetesObject): string | undefined {
  const target = isRecord(object.spec?.resource) ? object.spec.resource : undefined;
  if (typeof target?.resource !== "string" || (target.group !== undefined && typeof target.group !== "string")) return undefined;
  return (target.group ?? "") + "/" + target.resource;
}

function compareMigrations(a: Migration, b: Migration): number {
  return (a.object.metadata.creationTimestamp ?? "").localeCompare(b.object.metadata.creationTimestamp ?? "") ||
    (a.object.metadata.name ?? "").localeCompare(b.object.metadata.name ?? "");
}

function migrationRevision(value: unknown): bigint | undefined {
  if (typeof value !== "string") return undefined;
  try {
    return parseStorageRevision(value);
  } catch {
    return undefined;
  }
}

export class StorageVersionMigrationController {
  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    private readonly rewrite: Rewrite,
    private readonly listPage: ListPage,
  ) {}

  async run(signal: AbortSignal): Promise<void> {
    const resources = ["v1", "v1beta1"].flatMap((version) => {
      const resource = this.registry.getByPlural("storageversionmigrations", "storagemigration.k8s.io", version);
      return resource === undefined ? [] : [resource];
    }).slice(0, 1);
    if (resources.length === 0) return;
    const queue = new NamespacedReconcileQueue(signal, () => this.reconcile(resources, signal),
      (error) => console.error("Storage version migration reconciliation failed", error));
    const resync = setInterval(() => { void queue.request(); }, 5_000);
    resync.unref();
    try {
      await Promise.all(resources.map((resource) => runWatchLoop(this.store, { resource, includeInitialState: true }, signal, {
        onInitial: () => { void queue.request(); },
        onChange: () => { void queue.request(); },
        onError: (error) => console.error("Storage version migration watch failed", error),
      })));
    } finally {
      clearInterval(resync);
      await queue.settled();
    }
  }

  private async reconcile(resources: ResourceDefinition[], signal: AbortSignal): Promise<void> {
    const migrations: Migration[] = [];
    for (const resource of resources) {
      for (const object of (await this.store.list(resource)).items) migrations.push({ resource, object });
    }
    const groups = new Map<string, Migration[]>();
    for (const migration of migrations.sort(compareMigrations)) {
      const key = targetKey(migration.object);
      if (key === undefined) continue;
      const group = groups.get(key) ?? [];
      group.push(migration);
      groups.set(key, group);
    }
    let failure: { error: unknown } | undefined;
    for (const group of groups.values()) {
      if (signal.aborted) return;
      try {
        await this.advance(group, signal);
      } catch (error) {
        // The migrations of other resources go on while this one waits for its retry.
        failure ??= { error };
      }
    }
    if (failure !== undefined) throw failure.error;
  }

  private async advance(group: Migration[], signal: AbortSignal): Promise<void> {
    const finishing = group.find(({ object }) => conditionIsTrue(object, "Running") &&
      (conditionIsTrue(object, "Succeeded") || conditionIsTrue(object, "Failed")));
    if (finishing !== undefined) return this.finish(finishing);
    const active = group.find(({ object }) => conditionIsTrue(object, "Running")) ??
      group.find(({ object }) => !conditionIsTrue(object, "Succeeded") && !conditionIsTrue(object, "Failed"));
    if (active === undefined) return;
    if (!conditionIsTrue(active.object, "Running")) return this.markRunning(active);
    await this.migrate(active, signal);
  }

  private async crdFor(object: KubernetesObject): Promise<KubernetesObject | undefined> {
    const target = isRecord(object.spec?.resource) ? object.spec.resource : {};
    if (typeof target.group !== "string" || target.group === "" || typeof target.resource !== "string") return undefined;
    const crds = this.registry.getByPlural("customresourcedefinitions", "apiextensions.k8s.io", "v1");
    return crds === undefined ? undefined : this.store.get(crds, undefined, target.resource + "." + target.group);
  }

  private async markRunning(migration: Migration): Promise<void> {
    const crd = await this.crdFor(migration.object);
    const crds = this.registry.getByPlural("customresourcedefinitions", "apiextensions.k8s.io", "v1");
    if (crd !== undefined && crds !== undefined) {
      await this.store.update(crds, withCondition(crd, "StorageMigrating", "True", "MigrationRunning",
        "Migration " + migration.object.metadata.name + " is running", crd.metadata.generation ?? 1), crd.metadata.resourceVersion);
    }
    await this.store.update(migration.resource, withCondition(migration.object, "Running", "True", "MigrationRunning",
      "The migration is running", migration.object.metadata.generation ?? 1), migration.object.metadata.resourceVersion);
  }

  private async finish(migration: Migration): Promise<void> {
    const crd = await this.crdFor(migration.object);
    const crds = this.registry.getByPlural("customresourcedefinitions", "apiextensions.k8s.io", "v1");
    const success = conditionIsTrue(migration.object, "Succeeded");
    if (crd !== undefined && crds !== undefined) {
      const condition = conditions(crd).find((entry) => entry.type === "StorageMigrating");
      const sameGeneration = condition?.observedGeneration === (crd.metadata.generation ?? 1);
      let updated = withCondition(crd, "StorageMigrating", "False", success ? "MigrationSucceeded" : "MigrationFailed",
        success ? (sameGeneration ? "The migration has succeeded and the stored versions have been updated" :
          "The migration has succeeded but the stored versions have not been updated due to a generation mismatch") :
          "The migration has failed", crd.metadata.generation ?? 1);
      if (success && sameGeneration) {
        const versions = Array.isArray(crd.spec?.versions) ? crd.spec.versions.filter(isRecord) : [];
        const storage = versions.find((version) => version.storage === true)?.name;
        if (typeof storage === "string") updated = { ...updated, status: { ...updated.status, storedVersions: [storage] } };
      }
      await this.store.update(crds, updated, crd.metadata.resourceVersion);
    }
    const updated = withCondition(migration.object, "Running", "False", "MigrationCompleted", "Migration completed",
      migration.object.metadata.generation ?? 1);
    await this.store.update(migration.resource, updated, migration.object.metadata.resourceVersion);
  }

  private targetResource(object: KubernetesObject): ResourceDefinition | undefined {
    const target = isRecord(object.spec?.resource) ? object.spec.resource : {};
    if (typeof target.resource !== "string" || (target.group !== undefined && typeof target.group !== "string")) return undefined;
    const group = target.group ?? "";
    const versions = group === "" ? ["v1"] : this.registry.versionsForGroup(group);
    for (const version of versions) {
      const resource = this.registry.getByPlural(target.resource, group, version);
      if (resource !== undefined && resource.plural === target.resource) return resource;
    }
    return undefined;
  }

  private async fail(migration: Migration, message: string): Promise<void> {
    const failed = withCondition(migration.object, "Failed", "True", "StorageVersionMigrationFailed", message);
    await this.store.update(migration.resource, failed, migration.object.metadata.resourceVersion);
  }

  private async migrate(migration: Migration, signal: AbortSignal): Promise<void> {
    const target = this.targetResource(migration.object);
    if (target === undefined) {
      const created = Date.parse(migration.object.metadata.creationTimestamp ?? "");
      if (Number.isFinite(created) && Date.now() - created >= 60_000) {
        await this.fail(migration, "migration encountered unhandled error: resource does not exist in discovery");
      }
      return;
    }
    if (!["list", "patch", "update"].every((verb) => target.verbs.includes(verb))) {
      await this.fail(migration, "migration encountered unhandled error: resource does not support list, patch, and update");
      return;
    }
    const checkpoint = migration.object.status?.resourceVersion;
    if (checkpoint === undefined || checkpoint === "") {
      const snapshot = await this.listPage(target, { limit: 1 });
      if (migrationRevision(snapshot.revision) === undefined) {
        await this.fail(migration, "migration encountered unhandled error: resource version is not an integer");
        return;
      }
      await this.store.update(migration.resource, {
        ...migration.object, status: { ...migration.object.status, resourceVersion: snapshot.revision },
      }, migration.object.metadata.resourceVersion);
      return;
    }
    const checkpointRevision = migrationRevision(checkpoint);
    if (checkpointRevision === undefined) {
      await this.fail(migration, "migration encountered unhandled error: checkpoint is not an integer");
      return;
    }
    let verified = 0;
    let revision: string | undefined;
    let after: StoreListPageOptions["after"];
    while (!signal.aborted) {
      const page = await this.listPage(target, { limit: 500, revision, after });
      revision ??= page.revision;
      for (const object of page.items) {
        if (signal.aborted) return;
        const objectRevision = object.metadata.resourceVersion;
        const objectVersion = migrationRevision(objectRevision);
        const name = object.metadata.name;
        if (typeof name !== "string" || target.namespaced && typeof object.metadata.namespace !== "string" ||
          objectVersion === undefined) {
          await this.fail(migration, "migration encountered unhandled error: object identity or resource version is invalid");
          return;
        }
        if (objectVersion > checkpointRevision) continue;
        try {
          await this.rewrite(target, object);
        } catch (error) {
          if (error instanceof ApiError && (error.reason === "NotFound" || error.reason === "Conflict")) {
            const current = await this.store.get(target, object.metadata.namespace, name);
            if (current === undefined || current.metadata.resourceVersion !== objectRevision) continue;
          }
          if (!(error instanceof ApiError) || error.code >= 500 || error.code === 429) throw error;
          await this.fail(migration, "migration encountered unhandled error: " + error.message);
          return;
        }
        verified += 1;
      }
      if (!page.more) break;
      const last = page.items.at(-1);
      if (last?.metadata.name === undefined) throw new Error("storage returned an empty migration page with more results");
      after = { namespace: last.metadata.namespace ?? "", name: last.metadata.name };
    }
    if (signal.aborted) return;
    let completed = withCondition(migration.object, "Running", "True", "MigrationRunning",
      "The migration is running" + (verified > 0 ? ", " + verified + " objects verified migrated" : ""));
    completed = withCondition(completed, "Succeeded", "True", "StorageVersionMigrationSucceeded", "Migration completed");
    await this.store.update(migration.resource, completed, migration.object.metadata.resourceVersion);
  }
}
