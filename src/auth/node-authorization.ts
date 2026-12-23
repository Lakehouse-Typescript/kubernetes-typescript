import { record, records } from "../api/json.js";
import { parseFieldSelector } from "../api/selectors.js";
import type { ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import { podVolumeClaimName } from "../storage/ephemeral-volume.js";
import type { ObjectStore } from "../storage/object-store.js";
import type { UserInfo } from "./authentication.js";
import type { AuthorizationAttributes } from "./rbac-authorizer.js";

export function nodeIdentity(user: UserInfo): string | undefined {
  if (!user.groups.includes("system:nodes") || !user.username.startsWith("system:node:")) return undefined;
  return user.username.slice("system:node:".length);
}

function name(value: unknown): string | undefined {
  return typeof value === "string" && value !== "" ? value : undefined;
}

function podReferences(pod: KubernetesObject, resource: string, target: string): boolean {
  if (pod.metadata.annotations?.["kubernetes.io/config.mirror"] !== undefined) return false;
  const spec = pod.spec ?? {};
  if (resource === "serviceaccounts") return spec.serviceAccountName === target;
  const containers = [...records(spec.containers), ...records(spec.initContainers), ...records(spec.ephemeralContainers)];
  const volumes = records(spec.volumes);
  if (resource === "persistentvolumeclaims") return volumes.some((volume) => podVolumeClaimName(pod, volume) === target);
  if (resource === "resourceclaims") {
    const statuses = records(pod.status?.resourceClaimStatuses);
    return records(spec.resourceClaims).some((claim) => (name(claim.resourceClaimName) ??
      name(statuses.find((status) => status.name === claim.name)?.resourceClaimName)) === target) ||
      record(pod.status?.extendedResourceClaimStatus)?.resourceClaimName === target;
  }
  const secret = resource === "secrets";
  const config = resource === "configmaps";
  if (!secret && !config) return false;
  if (secret && records(spec.imagePullSecrets).some((ref) => ref.name === target)) return true;
  if (containers.some((container) => records(container.envFrom).some((env) =>
    record(env[secret ? "secretRef" : "configMapRef"])?.name === target) || records(container.env).some((env) =>
    record(record(env.valueFrom)?.[secret ? "secretKeyRef" : "configMapKeyRef"])?.name === target))) return true;
  return volumes.some((volume) => {
    if (secret && (record(volume.secret)?.secretName === target || record(record(volume.csi)?.nodePublishSecretRef)?.name === target)) return true;
    if (config && record(volume.configMap)?.name === target) return true;
    if (secret) for (const key of ["cephfs", "cinder", "flexVolume", "rbd", "scaleIO", "iscsi", "storageos"]) {
      if (record(record(volume[key])?.secretRef)?.name === target) return true;
    }
    if (secret && record(volume.azureFile)?.secretName === target) return true;
    return records(record(volume.projected)?.sources).some((source) => record(source[secret ? "secret" : "configMap"])?.name === target);
  });
}

// Kubelets may read the Secrets needed to mount a volume, but not the ones used only by controllers.
function volumeSecretVisible(volume: KubernetesObject, namespace: string | undefined, target: string): boolean {
  const spec = volume.spec ?? {};
  const matches = (reference: unknown, defaultNamespace?: string): boolean => {
    const secret = record(reference);
    return name(secret?.name) === target && (name(secret?.namespace) ?? defaultNamespace) === namespace;
  };
  const claimNamespace = name(record(spec.claimRef)?.namespace);
  const azureFile = record(spec.azureFile);
  if (azureFile !== undefined) {
    return matches({ name: azureFile.secretName, namespace: azureFile.secretNamespace }, claimNamespace);
  }
  for (const key of ["cephfs", "flexVolume", "rbd", "scaleIO", "iscsi"]) {
    const source = record(spec[key]);
    if (source !== undefined) return matches(source.secretRef, claimNamespace);
  }
  for (const key of ["cinder", "storageos"]) {
    const source = record(spec[key]);
    if (source !== undefined) return matches(source.secretRef);
  }
  const csi = record(spec.csi);
  return [csi?.nodePublishSecretRef, csi?.nodeStageSecretRef, csi?.nodeExpandSecretRef].some((reference) => matches(reference));
}

export class NodeAuthorization {
  constructor(private readonly store: ObjectStore, private readonly registry: ResourceRegistry) {}

  private async get(plural: string, group: string, namespace: string | undefined, objectName: string): Promise<KubernetesObject | undefined> {
    const resource = this.registry.getByPlural(plural, group);
    return resource === undefined ? undefined : this.store.get(resource, namespace, objectName);
  }

  async podsOnNode(node: string, namespace?: string): Promise<KubernetesObject[]> {
    const resource = this.registry.getByPlural("pods");
    return resource === undefined ? [] : (await this.store.list(resource, namespace)).items.filter((pod) => pod.spec?.nodeName === node);
  }

  private async related(node: string, resource: string, namespace: string | undefined, objectName: string): Promise<boolean> {
    if (resource === "resourceslices") return (await this.get(resource, "resource.k8s.io", undefined, objectName))?.spec?.nodeName === node;
    if (resource === "volumeattachments") return (await this.get(resource, "storage.k8s.io", undefined, objectName))?.spec?.nodeName === node;
    const pods = await this.podsOnNode(node, resource === "secrets" || resource === "persistentvolumes" ? undefined : namespace);
    if (resource === "pods") return pods.some((pod) => pod.metadata.name === objectName);
    if (resource === "podcertificaterequests") return (await this.get(resource, "certificates.k8s.io", namespace, objectName))?.spec?.nodeName === node;
    if (resource === "persistentvolumes" || resource === "secrets") {
      if (resource === "secrets" && pods.some((pod) => pod.metadata.namespace === namespace && podReferences(pod, resource, objectName))) return true;
      const claims = new Set(pods.filter((pod) => pod.metadata.annotations?.["kubernetes.io/config.mirror"] === undefined).flatMap((pod) =>
        records(pod.spec?.volumes).flatMap((volume) => {
          const claim = podVolumeClaimName(pod, volume);
          return claim === undefined || pod.metadata.namespace === undefined ? [] : [pod.metadata.namespace + "/" + claim];
        })));
      const volumes = this.registry.getByPlural("persistentvolumes");
      if (volumes === undefined) return false;
      const candidates = resource === "persistentvolumes"
        ? [await this.store.get(volumes, undefined, objectName)].filter((pv): pv is KubernetesObject => pv !== undefined)
        : (await this.store.list(volumes)).items;
      for (const pv of candidates) {
        const ref = record(pv.spec?.claimRef);
        if (typeof ref?.namespace !== "string" || typeof ref.name !== "string" || !claims.has(ref.namespace + "/" + ref.name)) continue;
        if (resource === "persistentvolumes" || volumeSecretVisible(pv, namespace, objectName)) return true;
      }
      return false;
    }
    return pods.some((pod) => podReferences(pod, resource, objectName));
  }

  async allows(node: string, a: AuthorizationAttributes): Promise<boolean> {
    if (node === "" || a.nonResourceURL !== undefined) return false;
    const group = a.group ?? "";
    const resource = a.resource ?? "";
    const sub = a.subresource;
    const verb = a.verb;
    const read = ["get", "list", "watch"].includes(verb);
    const scoped = (key: string) => parseFieldSelector(a.fieldSelector ?? null).some((entry) =>
      entry.key === key && entry.operator === "equals" && entry.values[0] === node);
    const related = () => a.name !== undefined && this.related(node, resource, a.namespace, a.name);
    if (group === "") {
      if (resource === "nodes") return sub === "status" ? ["update", "patch"].includes(verb) : sub === undefined &&
        (["create", "update", "patch"].includes(verb) || (read && a.name === node));
      if (resource === "pods") {
        if (sub === "status") return ["update", "patch"].includes(verb);
        if (sub === "eviction") return verb === "create";
        if (sub !== undefined) return false;
        if (["create", "delete"].includes(verb)) return true;
        if (verb === "get") return related();
        return ["list", "watch"].includes(verb) && (scoped("spec.nodeName") || a.namespace !== undefined && await related());
      }
      if (["secrets", "configmaps"].includes(resource)) return sub === undefined && read && a.namespace !== undefined && await related();
      if (resource === "persistentvolumeclaims" && sub === "status") return ["update", "patch"].includes(verb) && await related();
      if (["persistentvolumeclaims", "persistentvolumes"].includes(resource)) return sub === undefined && verb === "get" && await related();
      if (resource === "serviceaccounts") return (sub === "token" && verb === "create" || sub === undefined && verb === "get") && await related();
      if (sub === undefined && resource === "services") return read;
      if (sub === undefined && resource === "endpoints") return verb === "get";
      if (sub === undefined && resource === "events") return ["create", "update", "patch"].includes(verb);
    }
    if (group === "coordination.k8s.io" && resource === "leases") return sub === undefined && a.namespace === "kube-node-lease" &&
      ["get", "create", "update", "patch", "delete"].includes(verb) && (verb === "create" || a.name === node);
    if (group === "storage.k8s.io") {
      if (resource === "csinodes") return (sub === undefined && ["get", "create", "update", "patch", "delete"].includes(verb) ||
        sub === "status" && ["get", "update", "patch"].includes(verb)) && (verb === "create" || a.name === node);
      if (resource === "volumeattachments") return sub === undefined && verb === "get" && await related();
      if (resource === "csidrivers") return sub === undefined && read;
    }
    if (group === "resource.k8s.io") {
      if (resource === "resourceclaims") return sub === undefined && verb === "get" && await related();
      if (resource === "resourceslices" && sub === undefined) {
        if (verb === "create") return true;
        if (["get", "update", "patch", "delete"].includes(verb)) return related();
        return ["list", "watch", "deletecollection"].includes(verb) && scoped("spec.nodeName");
      }
    }
    if (group === "certificates.k8s.io" && sub === undefined) {
      if (resource === "podcertificaterequests") return verb === "create" || verb === "get" && await related() ||
        ["list", "watch"].includes(verb) && scoped("spec.nodeName");
      if (resource === "certificatesigningrequests") return read || verb === "create";
      if (resource === "clustertrustbundles") return read;
    }
    if (group === "node.k8s.io" && resource === "runtimeclasses" && sub === undefined) return read;
    if (group === "events.k8s.io" && resource === "events" && sub === undefined) return ["create", "update", "patch"].includes(verb);
    if (group === "authentication.k8s.io" && resource === "tokenreviews" && verb === "create") return true;
    return group === "authorization.k8s.io" && ["subjectaccessreviews", "localsubjectaccessreviews"].includes(resource) && verb === "create";
  }
}
