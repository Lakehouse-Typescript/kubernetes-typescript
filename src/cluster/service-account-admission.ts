import { AdmissionReadBatch } from "./admission-read-batch.js";
import { randomBytes } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { ApiError } from "../api/errors.js";
import { record, records } from "../api/json.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";

const tokenVolumePrefix = "kube-api-access-";
const tokenMountPath = "/var/run/secrets/kubernetes.io/serviceaccount";
const enforceMountableSecrets = "kubernetes.io/enforce-mountable-secrets";

function isPod(resource: ResourceDefinition): boolean {
  return resource.group === "" && resource.version === "v1" && resource.plural === "pods";
}

function isMirrorPod(pod: KubernetesObject): boolean {
  return Object.hasOwn(pod.metadata.annotations ?? {}, "kubernetes.io/config.mirror");
}

function tokenVolume(name: string): Record<string, unknown> {
  return {
    name,
    projected: {
      defaultMode: 0o644,
      sources: [
        { serviceAccountToken: { path: "token", expirationSeconds: 3607 } },
        { configMap: { name: "kube-root-ca.crt", items: [{ key: "ca.crt", path: "ca.crt" }] } },
        { downwardAPI: { items: [{ path: "namespace", fieldRef: { apiVersion: "v1", fieldPath: "metadata.namespace" } }] } },
      ],
    },
  };
}

function containerSecretNames(container: Record<string, unknown>): string[] {
  const names: string[] = [];
  for (const env of records(container.env)) {
    const name = record(record(env.valueFrom)?.secretKeyRef)?.name;
    if (typeof name === "string") names.push(name);
  }
  for (const env of records(container.envFrom)) {
    const name = record(env.secretRef)?.name;
    if (typeof name === "string") names.push(name);
  }
  return names;
}

function volumeSecretNames(volume: Record<string, unknown>): string[] {
  const names: string[] = [];
  for (const value of [
    record(volume.secret)?.secretName,
    record(volume.azureFile)?.secretName,
    record(record(volume.csi)?.nodePublishSecretRef)?.name,
    ...["cephfs", "cinder", "flexVolume", "iscsi", "rbd", "scaleIO", "storageos"]
      .map((key) => record(record(volume[key])?.secretRef)?.name),
    ...records(record(volume.projected)?.sources).map((source) => record(source.secret)?.name),
  ]) {
    if (typeof value === "string" && value !== "") names.push(value);
  }
  return names;
}

export function podSecretNames(pod: KubernetesObject): string[] {
  const spec = pod.spec ?? {};
  return [
    ...records(spec.volumes).flatMap(volumeSecretNames),
    ...[...records(spec.initContainers), ...records(spec.containers), ...records(spec.ephemeralContainers)].flatMap(containerSecretNames),
    ...records(spec.imagePullSecrets).flatMap((secret) => typeof secret.name === "string" ? [secret.name] : []),
  ];
}

function mountToken(pod: KubernetesObject): void {
  const spec = pod.spec!;
  const volumes = records(spec.volumes);
  const existing = volumes.find((volume) => typeof volume.name === "string" && volume.name.startsWith(tokenVolumePrefix));
  let name = typeof existing?.name === "string" ? existing.name : "";
  if (name === "") {
    do {
      name = tokenVolumePrefix + randomBytes(3).toString("hex").slice(0, 5);
    } while (volumes.some((volume) => volume.name === name));
  }
  let needed = false;
  for (const container of [...records(spec.initContainers), ...records(spec.containers)]) {
    const mounts = records(container.volumeMounts);
    if (mounts.some((mount) => mount.mountPath === tokenMountPath)) continue;
    container.volumeMounts = [...mounts, { name, readOnly: true, mountPath: tokenMountPath }];
    needed = true;
  }
  if (needed && existing === undefined) spec.volumes = [...volumes, tokenVolume(name)];
}

export class ServiceAccountAdmission {
  private readonly reads = new AdmissionReadBatch<KubernetesObject | undefined>();

  constructor(private readonly store: ObjectStore, private readonly registry: ResourceRegistry) {}

  async mutateForCreate(resource: ResourceDefinition, pod: KubernetesObject): Promise<void> {
    if (!isPod(resource) || isMirrorPod(pod)) return;
    const spec = pod.spec ??= {};
    const name = typeof spec.serviceAccountName === "string" && spec.serviceAccountName !== ""
      ? spec.serviceAccountName
      : typeof spec.serviceAccount === "string" && spec.serviceAccount !== "" ? spec.serviceAccount : "default";
    spec.serviceAccountName = name;
    spec.serviceAccount = name;
    const account = await this.getAccount(pod, name);
    const automount = typeof spec.automountServiceAccountToken === "boolean"
      ? spec.automountServiceAccountToken
      : typeof account.automountServiceAccountToken === "boolean" ? account.automountServiceAccountToken : true;
    if (automount) mountToken(pod);
    if (records(spec.imagePullSecrets).length === 0 && records(account.imagePullSecrets).length > 0) {
      spec.imagePullSecrets = structuredClone(account.imagePullSecrets);
    }
  }

  async validateCreate(resource: ResourceDefinition, pod: KubernetesObject): Promise<void> {
    if (!isPod(resource)) return;
    const spec = pod.spec ?? {};
    const volumes = records(spec.volumes);
    const containers = [...records(spec.initContainers), ...records(spec.containers), ...records(spec.ephemeralContainers)];
    if (isMirrorPod(pod)) {
      if (typeof spec.serviceAccountName === "string" && spec.serviceAccountName !== "" ||
          typeof spec.serviceAccount === "string" && spec.serviceAccount !== "") {
        throw new ApiError("Forbidden", "a mirror pod may not reference service accounts");
      }
      if (records(spec.imagePullSecrets).length > 0 ||
          volumes.some((volume) => volumeSecretNames(volume).length > 0) ||
          containers.some((container) => containerSecretNames(container).length > 0)) {
        throw new ApiError("Forbidden", "a mirror pod may not reference secrets");
      }
      if (volumes.some((volume) => records(record(volume.projected)?.sources).some((source) => source.serviceAccountToken != null))) {
        throw new ApiError("Forbidden", "a mirror pod may not use ServiceAccountToken volume projections");
      }
      return;
    }
    const name = spec.serviceAccountName;
    if (typeof name !== "string" || name === "") throw new ApiError("Forbidden", "no service account specified for pod");
    const account = await this.getAccount(pod, name);
    if (!/^(true|1|t|T|TRUE|True)$/.test(account.metadata.annotations?.[enforceMountableSecrets] ?? "")) return;
    const allowed = new Set(records(account.secrets).map((secret) => secret.name));
    for (const volume of volumes) {
      const secret = record(volume.secret)?.secretName;
      if (typeof secret === "string" && !allowed.has(secret)) {
        throw new ApiError("Forbidden", "volume references a secret not listed by service account " + name);
      }
    }
    for (const container of containers) {
      if (containerSecretNames(container).some((secret) => !allowed.has(secret))) {
        throw new ApiError("Forbidden", "container references a secret not listed by service account " + name);
      }
    }
    const pullSecrets = new Set(records(account.imagePullSecrets).map((secret) => secret.name));
    if (records(spec.imagePullSecrets).some((secret) => !pullSecrets.has(secret.name))) {
      throw new ApiError("Forbidden", "image pull secret is not listed by service account " + name);
    }
  }

  async validateEphemeral(resource: ResourceDefinition, pod: KubernetesObject): Promise<void> {
    if (!isPod(resource)) return;
    const spec = pod.spec ?? {};
    const name = spec.serviceAccountName;
    if (typeof name !== "string" || name === "") throw new ApiError("Forbidden", "no service account specified for pod");
    const account = await this.getAccount(pod, name);
    if (!/^(true|1|t|T|TRUE|True)$/.test(account.metadata.annotations?.[enforceMountableSecrets] ?? "")) return;
    const allowed = new Set(records(account.secrets).map((secret) => secret.name));
    if (records(spec.ephemeralContainers).some((container) => containerSecretNames(container).some((secret) => !allowed.has(secret)))) {
      throw new ApiError("Forbidden", "ephemeral container references a secret not listed by service account " + name);
    }
  }

  private async getAccount(pod: KubernetesObject, name: string): Promise<KubernetesObject> {
    const resource = this.registry.getByPlural("serviceaccounts");
    const namespace = pod.metadata.namespace;
    if (resource !== undefined && namespace !== undefined) {
      // The default account is created by the namespace controller.
      for (let attempt = 0; attempt < (name === "default" ? 10 : 1); attempt++) {
        const account = await this.reads.read(namespace + "/" + name, () => this.store.get(resource, namespace, name));
        if (account !== undefined) return account;
        if (name === "default" && attempt < 9) await delay(100);
      }
    }
    throw new ApiError("Forbidden", "serviceaccount " + namespace + "/" + name + " not found");
  }
}
