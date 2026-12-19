import { createPrivateKey, randomInt } from "node:crypto";
import { certificateChainBlocks } from "../api/pod-certificate.js";
import { isRecord, type KubernetesObject } from "../api/types.js";
import { createPodCertificateCSR, podCertificateKeyTypes, type PodCertificateKeyType } from "../util/pkcs10.js";
import { KubernetesApiClient, KubernetesApiError } from "./kubernetes-api-client.js";

interface Credential {
  key: string;
  chain: string;
  refreshAt: number;
  expiresAt: number;
}

interface Pending {
  name: string;
  key: string;
}

interface Projection {
  credential?: Credential;
  pending?: Pending;
  failure?: string;
  operation?: Promise<Credential>;
}

export class PodCertificateManager {
  private readonly projections = new Map<string, Projection>();

  constructor(private readonly api: KubernetesApiClient, private readonly nodeName: string) {}

  async credential(pod: KubernetesObject, volume: string, index: number, source: Record<string, unknown>, signal?: AbortSignal): Promise<Credential> {
    const uid = pod.metadata.uid, namespace = pod.metadata.namespace, name = pod.metadata.name;
    if (uid === undefined || namespace === undefined || name === undefined) throw new Error("Pod identity is required for certificate projection");
    if (pod.metadata.annotations?.["kubernetes.io/config.source"] !== undefined &&
        pod.metadata.annotations["kubernetes.io/config.source"] !== "api") throw new Error("static Pods cannot request Pod certificates");
    const key = JSON.stringify([uid, volume, index, source]);
    let state = this.projections.get(key);
    if (state === undefined) { state = {}; this.projections.set(key, state); }
    if (state.operation !== undefined) return state.operation;
    const operation = this.reconcile(state, pod, source, namespace, name, uid, signal);
    state.operation = operation;
    try { return await operation; }
    catch (error) {
      if (signal?.aborted !== true && state.failure === undefined && state.credential !== undefined && state.credential.expiresAt > Date.now()) {
        return state.credential;
      }
      throw error;
    } finally { delete state.operation; }
  }

  private async reconcile(
    state: Projection, pod: KubernetesObject, source: Record<string, unknown>, namespace: string, name: string, uid: string, signal?: AbortSignal,
  ): Promise<Credential> {
    if (state.failure !== undefined) throw new Error(state.failure);
    const collection = "/apis/certificates.k8s.io/v1/namespaces/" + encodeURIComponent(namespace) + "/podcertificaterequests";
    if (state.pending !== undefined) {
      const pending = state.pending;
      let request: KubernetesObject;
      try { request = await this.api.get(collection + "/" + encodeURIComponent(pending.name), signal); }
      catch (error) {
        if (!(error instanceof KubernetesApiError) || error.statusCode !== 404) throw error;
        delete state.pending;
        request = { apiVersion: "certificates.k8s.io/v1", kind: "PodCertificateRequest", metadata: {} };
      }
      const status = isRecord(request.status) ? request.status : {};
      const conditions = Array.isArray(status.conditions) ? status.conditions : [];
      const terminal = conditions.find((entry: unknown) => isRecord(entry) && ["Issued", "Denied", "Failed"].includes(String(entry.type)));
      if (isRecord(terminal)) {
        if (terminal.type !== "Issued") {
          state.failure = "Pod certificate request " + String(terminal.type).toLowerCase() + ": " + String(terminal.reason ?? "");
          throw new Error(state.failure);
        }
        if (typeof status.certificateChain !== "string") throw new Error("issued Pod certificate has no chain");
        const certs = certificateChainBlocks(status.certificateChain);
        const leaf = certs[0]!;
        if (!leaf.checkPrivateKey(createPrivateKey(pending.key))) throw new Error("issued Pod certificate does not match its key");
        const refreshAt = Date.parse(String(status.beginRefreshAt)), expiresAt = Date.parse(String(status.notAfter));
        if (!Number.isFinite(refreshAt) || !Number.isFinite(expiresAt) || expiresAt <= Date.now()) throw new Error("issued Pod certificate has invalid times");
        state.credential = { key: pending.key, chain: certs.map((cert) => cert.toString()).join(""), refreshAt: refreshAt + randomInt(300_000), expiresAt };
        delete state.pending;
      }
    }
    const now = Date.now();
    if (state.pending === undefined && (state.credential === undefined || now >= state.credential.refreshAt)) {
      const type = source.keyType;
      if (typeof type !== "string" || !podCertificateKeyTypes.includes(type as PodCertificateKeyType)) throw new Error("unsupported Pod certificate key type");
      const accountName = typeof pod.spec?.serviceAccountName === "string" && pod.spec.serviceAccountName !== "" ? pod.spec.serviceAccountName : "default";
      const [node, account] = await Promise.all([
        this.api.get("/api/v1/nodes/" + encodeURIComponent(this.nodeName), signal),
        this.api.get("/api/v1/namespaces/" + encodeURIComponent(namespace) + "/serviceaccounts/" + encodeURIComponent(accountName), signal),
      ]);
      if (node.metadata.uid === undefined || account.metadata.uid === undefined) throw new Error("Node and ServiceAccount UIDs are required for certificate projection");
      const generated = await createPodCertificateCSR(type as PodCertificateKeyType);
      const request = await this.api.create(collection, {
        apiVersion: "certificates.k8s.io/v1", kind: "PodCertificateRequest",
        metadata: { namespace, generateName: "req-", ownerReferences: [{ apiVersion: "v1", kind: "Pod", name, uid }] },
        spec: {
          signerName: source.signerName, podName: name, podUID: uid, serviceAccountName: accountName,
          serviceAccountUID: account.metadata.uid, nodeName: this.nodeName, nodeUID: node.metadata.uid,
          stubPKCS10Request: generated.request.toString("base64"),
          ...(source.maxExpirationSeconds === undefined ? {} : { maxExpirationSeconds: source.maxExpirationSeconds }),
          ...(source.userAnnotations === undefined ? {} : { unverifiedUserAnnotations: source.userAnnotations }),
        },
      }, signal);
      if (request.metadata.name === undefined) throw new Error("Pod certificate request has no name");
      state.pending = { name: request.metadata.name, key: generated.privateKey };
    }
    if (state.credential === undefined || state.credential.expiresAt <= now) throw new Error("Pod certificate is awaiting issuance");
    return state.credential;
  }

  cleanupPod(uid: string): void {
    for (const key of this.projections.keys()) {
      const identity: unknown = JSON.parse(key);
      if (Array.isArray(identity) && identity[0] === uid) this.projections.delete(key);
    }
  }
}
