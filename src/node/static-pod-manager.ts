import { record, records } from "../api/json.js";
import { createHash } from "node:crypto";
import { readFile, readdir, stat } from "node:fs/promises";
import { resolve, sep } from "node:path";
import { parseAllDocuments } from "yaml";
import type { KubernetesObject } from "../api/types.js";
import { KubernetesApiClient, KubernetesApiError } from "./kubernetes-api-client.js";
import type { PodRuntimeReconciler } from "./pod-runtime-reconciler.js";

type JsonRecord = Record<string, unknown>;

const configSourceAnnotation = "kubernetes.io/config.source";
const configHashAnnotation = "kubernetes.io/config.hash";
const mirrorAnnotation = "kubernetes.io/config.mirror";


function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function stableJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(stableJson).join(",")}]`;
  const object = record(value);
  if (object !== undefined) {
    return `{${Object.keys(object).sort().map((key) => `${JSON.stringify(key)}:${stableJson(object[key])}`).join(",")}}`;
  }
  return JSON.stringify(value) ?? "null";
}

function hash(value: string): string {
  return createHash("sha256").update(value).digest("hex");
}

function podKey(pod: KubernetesObject): string {
  return `${pod.metadata.namespace ?? "default"}/${pod.metadata.name ?? ""}`;
}

function podPath(namespace: string, name: string): string {
  return `/api/v1/namespaces/${encodeURIComponent(namespace)}/pods/${encodeURIComponent(name)}`;
}

function collectionPath(namespace: string): string {
  return `/api/v1/namespaces/${encodeURIComponent(namespace)}/pods`;
}

function isNotFound(error: unknown): boolean {
  return error instanceof KubernetesApiError && error.statusCode === 404;
}

function isConflict(error: unknown): boolean {
  return error instanceof KubernetesApiError && error.statusCode === 409;
}

function waitForInterval(signal: AbortSignal, intervalMs: number): Promise<void> {
  if (signal.aborted) return Promise.resolve();
  return new Promise((resolvePromise) => {
    const finish = (): void => {
      clearTimeout(timer);
      signal.removeEventListener("abort", finish);
      resolvePromise();
    };
    const timer = setTimeout(finish, intervalMs);
    signal.addEventListener("abort", finish, { once: true });
  });
}

interface StaticPodSource {
  identity: string;
  source: "file" | "http";
  value: unknown;
}

interface PendingMirrorDelete {
  namespace: string;
  name: string;
  hash: string;
}

export interface StaticPodManagerOptions {
  nodeName: string;
  manifestPath?: string;
  manifestUrl?: string;
  manifestUrlHeaders?: Record<string, string>;
  syncIntervalMs?: number;
  requestTimeoutMs?: number;
}

export class StaticPodManager {
  private readonly nodeName: string;
  private readonly manifestPath?: string;
  private readonly manifestUrl?: string;
  private readonly manifestUrlHeaders: Record<string, string>;
  private readonly syncIntervalMs: number;
  private readonly requestTimeoutMs: number;
  private readonly activePods = new Map<string, KubernetesObject>();
  private readonly podSources = new Map<string, string>();
  private readonly pendingMirrorDeletes = new Map<string, PendingMirrorDelete>();

  constructor(
    private readonly api: KubernetesApiClient,
    private readonly runtime: PodRuntimeReconciler,
    options: StaticPodManagerOptions,
  ) {
    this.nodeName = options.nodeName;
    this.manifestPath = options.manifestPath === undefined || options.manifestPath.trim() === ""
      ? undefined
      : resolve(options.manifestPath);
    this.manifestUrl = options.manifestUrl === undefined || options.manifestUrl.trim() === ""
      ? undefined
      : options.manifestUrl;
    this.manifestUrlHeaders = options.manifestUrlHeaders ?? {};
    this.syncIntervalMs = this.positiveInteger(options.syncIntervalMs ?? 20_000, "static Pod sync interval");
    this.requestTimeoutMs = this.positiveInteger(options.requestTimeoutMs ?? 15_000, "static Pod source request timeout");
    if (this.manifestUrl !== undefined) {
      const url = new URL(this.manifestUrl);
      if (url.protocol !== "http:" && url.protocol !== "https:") {
        throw new Error("static Pod manifest URL must use HTTP or HTTPS");
      }
    }
  }

  getPods(): KubernetesObject[] {
    return [...this.activePods.values()];
  }

  async sync(signal: AbortSignal): Promise<void> {
    try {
      await this.syncOnce(signal);
    } catch (error) {
      if (!signal.aborted) console.error("static Pod synchronization will retry", error);
    }
  }

  async run(signal: AbortSignal): Promise<void> {
    await this.sync(signal);
    while (!signal.aborted) {
      await waitForInterval(signal, this.syncIntervalMs);
      if (!signal.aborted) await this.sync(signal);
    }
  }

  private async syncOnce(signal: AbortSignal): Promise<void> {
    const failures: unknown[] = [];
    const desiredPods = await this.readDesiredPods(signal, failures);
    for (const [key, current] of this.activePods) {
      const desired = desiredPods.get(key);
      if (desired !== undefined && desired.metadata.uid === current.metadata.uid) continue;
      try {
        await this.runtime.terminatePod(
          stringValue(current.metadata.uid) ?? "",
          record(current.spec)?.terminationGracePeriodSeconds,
          undefined,
          signal,
        );
      } catch (error) {
        failures.push(error);
        desiredPods.delete(key);
        continue;
      }
      this.activePods.delete(key);
      this.queueMirrorDelete(current);
    }

    for (const [key, desired] of desiredPods) {
      if (signal.aborted) return;
      const current = this.activePods.get(key);
      if (current !== undefined && current.metadata.uid === desired.metadata.uid) {
        desired.status = current.status;
        desired.metadata.resourceVersion = current.metadata.resourceVersion;
      }
      this.activePods.set(key, desired);
      try {
        await this.runtime.reconcile(desired, signal);
      } catch (error) {
        if (signal.aborted) return;
        console.error(`static Pod ${key} runtime reconciliation failed`, error);
      }

      try {
        const mirror = await this.ensureMirrorPod(desired, signal);
        if (mirror !== undefined) {
          const mirrorStatus = record(mirror.status);
          if (current === undefined && mirrorStatus !== undefined) desired.status = mirrorStatus;
          const resourceVersion = stringValue(mirror.metadata.resourceVersion);
          if (resourceVersion !== undefined) desired.metadata.resourceVersion = resourceVersion;
          await this.runtime.reconcile(desired, signal);
        }
      } catch (error) {
        if (signal.aborted) return;
        console.error(`static Pod ${key} mirror synchronization failed`, error);
      }
    }

    await this.retryMirrorDeletes(signal);
    if (failures.length > 1) throw new AggregateError(failures, "Several static Pod sources failed");
    if (failures.length === 1) throw failures[0];
  }

  /** One broken source must not stop the Pods of the others, which may include the control plane. */
  private async readDesiredPods(signal: AbortSignal, failures: unknown[]): Promise<Map<string, KubernetesObject>> {
    const failedSources: string[] = [];
    const attempt = async (identity: string, read: () => Promise<void>): Promise<void> => {
      try { await read(); }
      catch (error) {
        signal.throwIfAborted();
        failedSources.push(identity);
        failures.push(error);
      }
    };
    const desired = new Map<string, KubernetesObject>();
    const identities = new Map<string, string>();
    const accept = (source: StaticPodSource): void => {
      const pods = this.decodeSource(source).map((value, index) => this.preparePod(value, source, index));
      for (const pod of pods) {
        const key = podKey(pod);
        if (desired.has(key)) throw new Error(`static Pod sources define ${key} more than once`);
        desired.set(key, pod);
        identities.set(key, source.identity);
      }
    };
    const path = this.manifestPath;
    if (path !== undefined) {
      await attempt(`file:${path}`, async () => {
        for (const file of await this.manifestFiles(path)) {
          await attempt(`file:${file}`, async () => {
            const value = await this.readManifest(file);
            if (value !== undefined) accept({ identity: `file:${file}`, source: "file", value });
          });
        }
      });
    }
    const url = this.manifestUrl;
    if (url !== undefined) await attempt(`http:${url}`, async () => {
      accept({ identity: `http:${url}`, source: "http", value: await this.fetchManifest(url, signal) });
    });

    // Pods of a source that cannot be read right now keep running.
    for (const [key, pod] of this.activePods) {
      const identity = this.podSources.get(key);
      if (identity === undefined || desired.has(key) ||
        !failedSources.some((failed) => identity === failed || identity.startsWith(failed + sep))) continue;
      desired.set(key, pod);
      identities.set(key, identity);
    }
    this.podSources.clear();
    for (const [key, identity] of identities) this.podSources.set(key, identity);
    return desired;
  }

  private async manifestFiles(path: string): Promise<string[]> {
    let entry;
    try { entry = await stat(path); }
    catch (error) {
      if (record(error)?.code === "ENOENT") return [];
      throw error;
    }
    if (entry.isFile()) return [path];
    if (!entry.isDirectory()) throw new Error(`static Pod manifest path ${JSON.stringify(path)} is not a regular file or directory`);
    return (await readdir(path, { withFileTypes: true }))
      .filter((file) => !file.name.startsWith(".") && (file.isFile() || file.isSymbolicLink()))
      .map((file) => resolve(path, file.name)).sort((left, right) => left.localeCompare(right));
  }

  private async readManifest(path: string): Promise<string | undefined> {
    try { return (await stat(path)).isFile() ? await readFile(path, "utf8") : undefined; }
    catch (error) {
      if (record(error)?.code === "ENOENT") return undefined;
      throw error;
    }
  }

  private async fetchManifest(url: string, signal: AbortSignal): Promise<string> {
    const response = await fetch(url, {
      headers: this.manifestUrlHeaders,
      signal: AbortSignal.any([signal, AbortSignal.timeout(this.requestTimeoutMs)]),
      cache: "no-store",
    });
    if (!response.ok) throw new Error(`static Pod URL returned HTTP ${response.status}`);
    return response.text();
  }

  private decodeSource(source: StaticPodSource): unknown[] {
    const documents = parseAllDocuments(String(source.value), { uniqueKeys: true });
    const values: unknown[] = [];
    for (const document of documents) {
      if (document.errors.length > 0) throw new Error(`${source.identity}: ${document.errors[0]?.message ?? "invalid YAML"}`);
      const value = document.toJSON() as unknown;
      if (value === null || value === undefined) continue;
      const object = record(value);
      if (object?.kind === "Pod") {
        values.push(value);
        continue;
      }
      if (object?.kind === "PodList" && Array.isArray(object.items)) {
        values.push(...object.items.map((item) => {
          const pod = record(item);
          return pod === undefined ? item : { ...pod, apiVersion: pod.apiVersion ?? "v1", kind: pod.kind ?? "Pod" };
        }));
        continue;
      }
      throw new Error(`${source.identity}: static Pod manifests must contain Pod or PodList objects`);
    }
    return values;
  }

  private preparePod(value: unknown, source: StaticPodSource, index: number): KubernetesObject {
    const input = record(value);
    if (input?.apiVersion !== "v1" || input.kind !== "Pod") {
      throw new Error(`${source.identity}: static Pod ${index + 1} must use apiVersion v1 and kind Pod`);
    }
    const inputMetadata = record(input.metadata) ?? {};
    const originalName = stringValue(inputMetadata.name);
    if (originalName === undefined || originalName === "") {
      throw new Error(`${source.identity}: static Pod ${index + 1} requires metadata.name`);
    }
    const name = `${originalName}-${this.nodeName.toLowerCase()}`;
    const validDnsSubdomain = name.length <= 253 && name.split(".").every((label) =>
      label.length <= 63 && /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(label),
    );
    if (!validDnsSubdomain) {
      throw new Error(`${source.identity}: static Pod name ${JSON.stringify(name)} is not a valid DNS subdomain`);
    }
    const namespace = stringValue(inputMetadata.namespace) ?? "default";
    const spec = { ...(record(input.spec) ?? {}) };
    const unsupportedReference = this.apiObjectReferenceField(spec);
    if (unsupportedReference !== undefined) {
      throw new Error(`${source.identity}: static Pod ${namespace}/${name} references API object through ${unsupportedReference}`);
    }
    const annotations = { ...(record(inputMetadata.annotations) ?? {}) } as Record<string, string>;
    delete annotations[mirrorAnnotation];
    delete annotations[configHashAnnotation];
    annotations[configSourceAnnotation] = source.source;

    const metadata: KubernetesObject["metadata"] = {
      ...inputMetadata,
      namespace,
      name,
      annotations,
      ...(record(inputMetadata.labels) === undefined ? {} : { labels: { ...record(inputMetadata.labels) } as Record<string, string> }),
    };
    for (const field of ["uid", "resourceVersion", "generation", "creationTimestamp", "deletionTimestamp", "deletionGracePeriodSeconds", "managedFields"] as const) {
      delete metadata[field];
    }
    delete metadata.generateName;
    delete metadata.ownerReferences;

    spec.nodeName = this.nodeName;
    if (source.source === "file") {
      const tolerations = Array.isArray(spec.tolerations) ? [...spec.tolerations] : [];
      const hasDefault = tolerations.some((value) => {
        const toleration = record(value);
        return toleration?.operator === "Exists" && toleration.effect === "NoExecute" &&
          (toleration.key === undefined || toleration.key === "");
      });
      if (!hasDefault) tolerations.push({ operator: "Exists", effect: "NoExecute" });
      spec.tolerations = tolerations;
    }

    const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata, spec };
    const configHash = hash(stableJson(pod));
    annotations[configHashAnnotation] = configHash;
    metadata.uid = hash(`${source.identity}\n${configHash}`).slice(0, 32);
    return pod;
  }

  private apiObjectReferenceField(spec: JsonRecord): string | undefined {
    if (stringValue(spec.serviceAccountName) !== undefined && spec.serviceAccountName !== "") {
      return "spec.serviceAccountName";
    }
    if (stringValue(spec.serviceAccount) !== undefined && spec.serviceAccount !== "") {
      return "spec.serviceAccount";
    }
    if (records(spec.imagePullSecrets).length > 0) return "spec.imagePullSecrets";

    for (const [field, containers] of [
      ["containers", records(spec.containers)],
      ["initContainers", records(spec.initContainers)],
      ["ephemeralContainers", records(spec.ephemeralContainers)],
    ] as const) {
      for (const [index, container] of containers.entries()) {
        for (const [envIndex, env] of records(container.envFrom).entries()) {
          if (Object.hasOwn(env, "secretRef") || Object.hasOwn(env, "configMapRef")) {
            return `spec.${field}[${index}].envFrom[${envIndex}]`;
          }
        }
        for (const [envIndex, env] of records(container.env).entries()) {
          const valueFrom = record(env.valueFrom);
          if (valueFrom !== undefined && (Object.hasOwn(valueFrom, "secretKeyRef") || Object.hasOwn(valueFrom, "configMapKeyRef"))) {
            return `spec.${field}[${index}].env[${envIndex}].valueFrom`;
          }
        }
      }
    }

    for (const [index, volume] of records(spec.volumes).entries()) {
      for (const source of ["secret", "configMap", "persistentVolumeClaim", "ephemeral"] as const) {
        if (Object.hasOwn(volume, source)) return `spec.volumes[${index}].${source}`;
      }
      const projected = record(volume.projected);
      for (const [sourceIndex, source] of records(projected?.sources).entries()) {
        for (const reference of ["secret", "configMap", "serviceAccountToken", "clusterTrustBundle", "podCertificate"] as const) {
          if (Object.hasOwn(source, reference)) return `spec.volumes[${index}].projected.sources[${sourceIndex}].${reference}`;
        }
      }
    }
    return undefined;
  }

  private async ensureMirrorPod(pod: KubernetesObject, signal: AbortSignal): Promise<KubernetesObject | undefined> {
    const namespace = stringValue(pod.metadata.namespace) ?? "default";
    const name = stringValue(pod.metadata.name);
    const configHash = stringValue(record(pod.metadata.annotations)?.[configHashAnnotation]);
    if (name === undefined || configHash === undefined) return undefined;
    const path = podPath(namespace, name);
    const existing = await this.readNodePod(namespace, name, signal);

    if (existing !== undefined) {
      const annotations = record(existing.metadata.annotations) ?? {};
      if (!Object.hasOwn(annotations, mirrorAnnotation)) {
        throw new Error(`Pod ${namespace}/${name} already exists and is not a mirror Pod`);
      }
      if (annotations[mirrorAnnotation] === configHash && existing.metadata.deletionTimestamp === undefined) return existing;
      const uid = stringValue(existing.metadata.uid);
      try {
        await this.api.delete(path, {
          apiVersion: "v1",
          kind: "DeleteOptions",
          gracePeriodSeconds: 0,
          ...(uid === undefined ? {} : { preconditions: { uid } }),
        }, signal);
      } catch (error) {
        if (!isNotFound(error) && !isConflict(error)) throw error;
        return undefined;
      }
    }

    const node = await this.api.get<KubernetesObject>(`/api/v1/nodes/${encodeURIComponent(this.nodeName)}`, signal);
    const nodeUid = stringValue(node.metadata.uid);
    if (nodeUid === undefined) throw new Error(`Node ${this.nodeName} has no UID for the static Pod mirror`);
    const mirror = this.mirrorObject(pod, nodeUid, configHash);
    try {
      return await this.api.create<KubernetesObject>(collectionPath(namespace), mirror, signal);
    } catch (error) {
      if (!isConflict(error)) throw error;
      try {
        const current = await this.readNodePod(namespace, name, signal);
        const currentAnnotations = record(current?.metadata.annotations) ?? {};
        return current !== undefined && Object.hasOwn(currentAnnotations, mirrorAnnotation) && currentAnnotations[mirrorAnnotation] === configHash
          ? current
          : undefined;
      } catch (readError) {
        if (isNotFound(readError)) return undefined;
        throw readError;
      }
    }
  }

  private async readNodePod(namespace: string, name: string, signal: AbortSignal): Promise<KubernetesObject | undefined> {
    const selector = new URLSearchParams({ fieldSelector: `spec.nodeName=${this.nodeName},metadata.name=${name}` });
    const list = await this.api.list<KubernetesObject>(`${collectionPath(namespace)}?${selector}`, signal);
    return list.items[0];
  }

  private mirrorObject(pod: KubernetesObject, nodeUid: string, configHash: string): KubernetesObject {
    const annotations = { ...(record(pod.metadata.annotations) ?? {}), [mirrorAnnotation]: configHash };
    const metadata: KubernetesObject["metadata"] = {
      name: pod.metadata.name,
      namespace: pod.metadata.namespace,
      annotations,
      ownerReferences: [{
        apiVersion: "v1",
        kind: "Node",
        name: this.nodeName,
        uid: nodeUid,
        controller: true,
      }],
      ...(record(pod.metadata.labels) === undefined ? {} : { labels: { ...record(pod.metadata.labels) } as Record<string, string> }),
    };
    return {
      apiVersion: "v1",
      kind: "Pod",
      metadata,
      spec: structuredClone(pod.spec ?? {}),
    };
  }

  private queueMirrorDelete(pod: KubernetesObject): void {
    const namespace = stringValue(pod.metadata.namespace);
    const name = stringValue(pod.metadata.name);
    const configHash = stringValue(record(pod.metadata.annotations)?.[configHashAnnotation]);
    if (namespace === undefined || name === undefined || configHash === undefined) return;
    this.pendingMirrorDeletes.set(`${namespace}/${name}/${configHash}`, { namespace, name, hash: configHash });
  }

  private async retryMirrorDeletes(signal: AbortSignal): Promise<void> {
    for (const [key, pending] of this.pendingMirrorDeletes) {
      if (signal.aborted) return;
      try {
        const path = podPath(pending.namespace, pending.name);
        const mirror = await this.readNodePod(pending.namespace, pending.name, signal);
        if (mirror === undefined) {
          this.pendingMirrorDeletes.delete(key);
          continue;
        }
        const annotations = record(mirror.metadata.annotations) ?? {};
        if (annotations[mirrorAnnotation] !== pending.hash) {
          this.pendingMirrorDeletes.delete(key);
          continue;
        }
        const uid = stringValue(mirror.metadata.uid);
        await this.api.delete(path, {
          apiVersion: "v1",
          kind: "DeleteOptions",
          gracePeriodSeconds: 0,
          ...(uid === undefined ? {} : { preconditions: { uid } }),
        }, signal);
        this.pendingMirrorDeletes.delete(key);
      } catch (error) {
        if (isNotFound(error)) this.pendingMirrorDeletes.delete(key);
        else if (!isConflict(error)) console.error(`static Pod mirror ${pending.namespace}/${pending.name} deletion will retry`, error);
      }
    }
  }

  private positiveInteger(value: number, label: string): number {
    if (!Number.isSafeInteger(value) || value <= 0) throw new Error(`${label} must be a positive integer`);
    return value;
  }
}
