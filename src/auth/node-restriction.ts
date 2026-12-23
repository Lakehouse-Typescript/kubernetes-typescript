import { ApiError } from "../api/errors.js";
import { record, records } from "../api/json.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import { semanticallyEqual } from "../api/semantic-equality.js";
import type { KubernetesObject } from "../api/types.js";
import { certificateRequestInfo, kubeletClientSigner, kubeletServingSigner } from "../cluster/certificate-signing.js";
import { translatedPersistentVolume, translateInTreeVolume } from "../storage/csi-migration.js";
import { podVolumeClaimName } from "../storage/ephemeral-volume.js";
import type { ObjectStore } from "../storage/object-store.js";
import type { UserInfo } from "./authentication.js";
import { nodeIdentity } from "./node-authorization.js";
import type { AuthorizationAttributes } from "./rbac-authorizer.js";

const kubeletLabels = new Set([
  "kubernetes.io/hostname", "topology.kubernetes.io/zone", "topology.kubernetes.io/region",
  "failure-domain.beta.kubernetes.io/zone", "failure-domain.beta.kubernetes.io/region",
  "beta.kubernetes.io/instance-type", "node.kubernetes.io/instance-type", "kubernetes.io/os", "kubernetes.io/arch",
  "beta.kubernetes.io/os", "beta.kubernetes.io/arch",
]);

// These volumes only refer to the API when they name a Secret.
const mirrorVolumeSources = new Set([
  "awsElasticBlockStore", "azureDisk", "cephfs", "cinder", "downwardAPI", "emptyDir", "fc", "flexVolume", "flocker",
  "gcePersistentDisk", "gitRepo", "hostPath", "image", "iscsi", "nfs", "photonPersistentDisk", "portworxVolume", "quobyte",
  "rbd", "scaleIO", "storageos", "vsphereVolume",
]);

function forbidden(message: string): never { throw new ApiError("Forbidden", "NodeRestriction: " + message); }

function checkLabels(next: Record<string, string> = {}, previous: Record<string, string> = {}): void {
  for (const key of new Set([...Object.keys(next), ...Object.keys(previous)])) {
    if (next[key] === previous[key]) continue;
    const namespace = key.includes("/") ? key.split("/")[0]! : "";
    const inNamespace = (suffix: string) => namespace === suffix || namespace.endsWith("." + suffix);
    if (inNamespace("node-restriction.kubernetes.io") ||
      ((inNamespace("kubernetes.io") || inNamespace("k8s.io")) && !kubeletLabels.has(key) &&
       !inNamespace("kubelet.kubernetes.io") && !inNamespace("node.kubernetes.io"))) {
      forbidden("cannot modify label " + key);
    }
  }
}

function mirrorReferencesAPI(pod: KubernetesObject): boolean {
  const spec = pod.spec!;
  if (spec.serviceAccountName || spec.serviceAccount || records(spec.imagePullSecrets).length || records(spec.resourceClaims).length) return true;
  for (const container of [...records(spec.containers), ...records(spec.initContainers), ...records(spec.ephemeralContainers)]) {
    if (records(container.envFrom).some((env) => env.secretRef != null || env.configMapRef != null) ||
        records(container.env).some((env) => record(env.valueFrom)?.secretKeyRef != null || record(env.valueFrom)?.configMapKeyRef != null)) return true;
  }
  for (const volume of records(spec.volumes)) {
    const sources = Object.keys(volume).filter((key) => key !== "name");
    if (sources.length !== 1) return true;
    if (mirrorVolumeSources.has(sources[0]!)) {
      if (record(record(volume[sources[0]!])?.secretRef)?.name) return true;
      continue;
    }
    if (sources[0] === "projected" && records(record(volume.projected)?.sources).every((source) =>
      Object.keys(source).length === 1 && source.downwardAPI != null)) continue;
    return true;
  }
  return false;
}

function pvcStatusComparable(object: KubernetesObject): KubernetesObject {
  const copy = structuredClone(object);
  delete copy.metadata.resourceVersion;
  delete copy.metadata.managedFields;
  const status = copy.status ?? {};
  for (const field of ["capacity", "conditions", "allocatedResourceStatuses", "allocatedResources"]) delete status[field];
  copy.status = status;
  copy.metadata.labels ??= {};
  copy.metadata.annotations ??= {};
  return copy;
}

export class NodeRestriction {
  constructor(private readonly store: ObjectStore, private readonly registry: ResourceRegistry,
    private readonly restrictTokenAudiences = true) {}

  async write(user: UserInfo, resource: ResourceDefinition, object: KubernetesObject, previous: KubernetesObject | undefined,
    subresource?: string, operation: "create" | "update" | "delete" = previous === undefined ? "create" : "update"): Promise<void> {
    const node = nodeIdentity(user);
    if (node === undefined) return;
    if (node === "") forbidden("could not determine node identity");
    const sameName = () => { if (object.metadata.name !== node) forbidden("can only modify the requesting node's object"); };
    const group = resource.group;
    const kind = resource.kind;
    if (group === "" && kind === "Node") {
      sameName();
      if (operation === "delete") return;
      const spec = object.spec ?? {};
      const old = previous?.spec ?? {};
      if (spec.configSource != null && !semanticallyEqual(spec.configSource, old.configSource)) forbidden("cannot set configSource");
      if (previous !== undefined && (!semanticallyEqual(spec.taints, old.taints) ||
          !semanticallyEqual(object.metadata.ownerReferences, previous.metadata.ownerReferences))) forbidden("cannot modify taints or owner references");
      checkLabels(object.metadata.labels, previous?.metadata.labels);
      return;
    }
    if (group === "" && kind === "Pod") {
      if (subresource === "status" && operation === "update" && previous !== undefined) {
        if (previous.spec?.nodeName !== node) forbidden("can only update status of Pods on this node");
        if (!semanticallyEqual(object.metadata.labels ?? {}, previous.metadata.labels ?? {}) ||
          ["resourceClaimStatuses", "extendedResourceClaimStatus", "nodeAllocatableResourceClaimStatuses"].some((key) =>
            !semanticallyEqual(object.status?.[key], previous.status?.[key]))) forbidden("cannot modify Pod labels or resource claim status");
        return;
      }
      if (subresource === "eviction" && operation === "create") {
        const pods = this.registry.getByPlural("pods");
        const pod = pods === undefined || object.metadata.name === undefined ? undefined :
          await this.store.get(pods, object.metadata.namespace, object.metadata.name);
        if (pod?.spec?.nodeName !== node) forbidden("can only evict Pods on this node");
        return;
      }
      if (subresource !== undefined) forbidden("unexpected Pod subresource");
      if (operation === "delete") {
        if (object.spec?.nodeName !== node) forbidden("can only delete Pods on this node");
        return;
      }
      if (operation !== "create") forbidden("can only create or delete mirror Pods");
      const owners = object.metadata.ownerReferences ?? [];
      const owner = owners[0];
      if (object.metadata.annotations?.["kubernetes.io/config.mirror"] === undefined || object.spec?.nodeName !== node ||
          owners.length !== 1 || owner?.apiVersion !== "v1" || owner.kind !== "Node" || owner.name !== node ||
          owner.controller !== true || owner.blockOwnerDeletion === true || mirrorReferencesAPI(object)) forbidden("invalid mirror Pod");
      const nodes = this.registry.getByPlural("nodes");
      const nodeObject = nodes === undefined ? undefined : await this.store.get(nodes, undefined, node);
      if (nodeObject?.metadata.uid === undefined || owner.uid !== nodeObject.metadata.uid) forbidden("mirror Pod Node UID does not match");
      return;
    }
    if (group === "" && kind === "PersistentVolumeClaim") {
      if (subresource !== "status" || operation !== "update" || previous === undefined ||
          !semanticallyEqual(pvcStatusComparable(object), pvcStatusComparable(previous))) forbidden("can only update PVC capacity and conditions");
      return;
    }
    if (group === "coordination.k8s.io" && kind === "Lease") {
      if (object.metadata.namespace !== "kube-node-lease") forbidden("can only modify node leases");
      sameName();
      return;
    }
    if (group === "storage.k8s.io" && kind === "CSINode") {
      sameName();
      if (subresource === "status" && previous !== undefined && !semanticallyEqual(object.spec, previous.spec)) forbidden("cannot modify CSINode spec through status");
      return;
    }
    if (group === "resource.k8s.io" && kind === "ResourceSlice") {
      if (object.spec?.nodeName !== node || previous !== undefined && previous.spec?.nodeName !== node) forbidden("can only modify ResourceSlices for this node");
      return;
    }
    if (group === "certificates.k8s.io" && kind === "CertificateSigningRequest" && operation === "create" &&
      [kubeletClientSigner, kubeletServingSigner].includes(String(object.spec?.signerName))) {
      let commonName: string;
      try { commonName = certificateRequestInfo(object).commonName; } catch { return forbidden("invalid certificate signing request"); }
      if (commonName !== "system:node:" + node) forbidden("certificate common name must match the node");
    }
  }

  private async lookup(plural: string, group: string, namespace: string | undefined, name: string): Promise<KubernetesObject> {
    const resource = this.registry.getByPlural(plural, group);
    const object = resource === undefined ? undefined : await this.store.get(resource, namespace, name);
    if (object === undefined) throw new Error(plural + " " + name + " not found");
    return object;
  }

  private async volumeDriver(pod: KubernetesObject, volume: Record<string, unknown>, namespace: string): Promise<unknown> {
    const claimName = podVolumeClaimName(pod, volume);
    if (claimName !== undefined) {
      const claim = await this.lookup("persistentvolumeclaims", "", namespace, claimName);
      const volumeName = claim.spec?.volumeName;
      const persistentVolume = await this.lookup("persistentvolumes", "", undefined, typeof volumeName === "string" ? volumeName : "");
      return record(translatedPersistentVolume(persistentVolume)?.spec?.csi)?.driver;
    }
    if (record(volume.csi) !== undefined) return record(volume.csi)?.driver;
    return translateInTreeVolume(volume, undefined, { name: String(volume.name), namespace })?.csi.driver;
  }

  async token(user: UserInfo, namespace: string, account: string, request: unknown,
    allowed: (attributes: AuthorizationAttributes) => Promise<boolean>): Promise<void> {
    const node = nodeIdentity(user);
    if (node === undefined) return;
    if (node === "") forbidden("could not determine node identity");
    const spec = record(record(request)?.spec) ?? {};
    const ref = record(spec.boundObjectRef);
    if (ref?.apiVersion !== "v1" || ref.kind !== "Pod" || typeof ref.name !== "string" || typeof ref.uid !== "string" || ref.uid === "") {
      return forbidden("token must be bound to a Pod with a UID");
    }
    const pods = this.registry.getByPlural("pods");
    const pod = pods === undefined ? undefined : await this.store.get(pods, namespace, ref.name);
    if (pod === undefined || pod.metadata.uid !== ref.uid || pod.spec?.nodeName !== node ||
      (pod.spec?.serviceAccountName ?? "default") !== account) return forbidden("token must be bound to a Pod on this node using the requested service account");
    if (!this.restrictTokenAudiences) return;
    const audiences = Array.isArray(spec.audiences) ? spec.audiences : [];
    if (audiences.length > 1 || audiences.some((entry) => typeof entry !== "string")) return forbidden("may request at most one token audience");
    const audience = String(audiences[0] ?? "");
    let lookupError: string | undefined;
    for (const volume of records(pod.spec?.volumes)) {
      if (records(record(volume.projected)?.sources).some((source) => {
        const token = record(source.serviceAccountToken);
        return token !== undefined && (token.audience ?? "") === audience;
      })) return;
      try {
        const driver = await this.volumeDriver(pod, volume, namespace);
        if (typeof driver !== "string" || driver === "") continue;
        const object = await this.lookup("csidrivers", "storage.k8s.io", undefined, driver);
        if (records(object.spec?.tokenRequests).some((entry) => (entry.audience ?? "") === audience)) return;
      } catch (error) {
        lookupError ??= error instanceof Error ? error.message : String(error);
      }
    }
    // Kubernetes does not fall back to the authorizer when a volume's audiences are unknown.
    if (lookupError !== undefined) forbidden("cannot validate the token audience: " + lookupError);
    if (!await allowed({ verb: "request-serviceaccounts-token-audience", group: "", resource: audience, namespace, name: account })) {
      forbidden("token audience is not referenced by the Pod");
    }
  }
}
