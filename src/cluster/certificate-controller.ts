import { ApiError } from "../api/errors.js";
import {
  prepareCertificateSigningRequestUpdate, validateCertificateSigningRequest,
} from "../api/certificate-signing-request.js";
import type { ResourceRegistry } from "../api/resources.js";
import { isRecord, type KubernetesObject } from "../api/types.js";
import type { UserInfo } from "../auth/authentication.js";
import { RbacAuthorizer } from "../auth/rbac-authorizer.js";
import type { ObjectStore } from "../storage/object-store.js";
import { runWatchLoop, waitForAbort } from "../storage/watch-loop.js";
import { cleanCertificateRequests } from "./certificate-request-cleaner.js";
import {
  apiServerClientSigner, certificateRequestInfo, type CertificateAuthorityConfig, kubeletClientSigner,
  kubeletRequestValid, kubeletServingSigner, signCertificateRequest, signingRequestError,
} from "./certificate-signing.js";

export interface CertificateControllerOptions {
  signers?: Record<string, CertificateAuthorityConfig>;
  resyncMs?: number;
  cleanupIntervalMs?: number;
}

function hasCondition(object: KubernetesObject, type: string): boolean {
  return Array.isArray(object.status?.conditions) &&
    object.status.conditions.some((entry) => isRecord(entry) && entry.type === type && entry.status === "True");
}

function requester(object: KubernetesObject): UserInfo | undefined {
  const spec = object.spec;
  if (typeof spec?.username !== "string" || spec.username === "") return undefined;
  const groups = Array.isArray(spec.groups) ? spec.groups.filter((group): group is string => typeof group === "string") : [];
  const extra = isRecord(spec.extra) ? Object.fromEntries(Object.entries(spec.extra).filter(
    (entry): entry is [string, string[]] => Array.isArray(entry[1]) && entry[1].every((value) => typeof value === "string"),
  )) : undefined;
  return { username: spec.username, groups, ...(typeof spec.uid === "string" ? { uid: spec.uid } : {}),
    ...(extra === undefined ? {} : { extra }) };
}

export class CertificateController {
  private readonly authorizer: RbacAuthorizer;

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    private readonly options: CertificateControllerOptions = {},
  ) {
    this.authorizer = new RbacAuthorizer(store, registry);
  }

  async run(signal: AbortSignal): Promise<void> {
    const resource = this.registry.getByPlural("certificatesigningrequests", "certificates.k8s.io", "v1");
    if (resource === undefined) return;
    const process = async (object: KubernetesObject): Promise<void> => {
      try { await this.reconcile(object); }
      catch (error) {
        if (!(error instanceof ApiError && ["Conflict", "NotFound"].includes(error.reason))) {
          console.error("Certificate request reconciliation failed", error);
        }
      }
    };
    await Promise.all([
      runWatchLoop(this.store, { resource, includeInitialState: true }, signal, {
        onChange: async (change) => { if (change.type !== "DELETED") await process(change.object); },
        onError: (error) => console.error("Certificate request watch failed", error),
      }),
      (async () => {
        while (!signal.aborted) {
          await waitForAbort(signal, this.options.resyncMs ?? 30_000);
          if (signal.aborted) break;
          try {
            for (const object of (await this.store.list(resource)).items) {
              if (signal.aborted) break;
              await process(object);
            }
          } catch (error) { console.error("Certificate request resync failed", error); }
        }
      })(),
      (async () => {
        const onError = (error: unknown): void => console.error("Certificate request cleanup failed", error);
        while (!signal.aborted) {
          try { await cleanCertificateRequests(this.store, resource, onError); } catch (error) { onError(error); }
          await waitForAbort(signal, this.options.cleanupIntervalMs ?? 60 * 60_000);
        }
      })(),
    ]);
  }

  async reconcile(object: KubernetesObject): Promise<void> {
    const resource = this.registry.getByPlural("certificatesigningrequests", "certificates.k8s.io", "v1");
    if (resource === undefined || object.metadata.name === undefined || object.status?.certificate ||
        hasCondition(object, "Denied") || hasCondition(object, "Failed")) return;
    const signer = object.spec?.signerName;
    if (![kubeletClientSigner, kubeletServingSigner, apiServerClientSigner].includes(String(signer))) return;
    const info = certificateRequestInfo(object);
    if (!hasCondition(object, "Approved")) {
      if (signer !== kubeletClientSigner || !kubeletRequestValid(info, object, false)) return;
      const user = requester(object);
      if (user === undefined) return;
      const self = user.username === info.commonName;
      if (!await this.authorizer.isAllowed(user, {
        verb: "create", group: "certificates.k8s.io", resource: "certificatesigningrequests",
        subresource: self ? "selfnodeclient" : "nodeclient",
      })) return;
      const updated = structuredClone(object);
      const conditions = Array.isArray(updated.status?.conditions) ? updated.status.conditions : [];
      updated.status = { ...updated.status, conditions: [...conditions, {
        type: "Approved", status: "True", reason: "AutoApproved",
        message: self ? "Auto approving self kubelet client certificate after SubjectAccessReview." :
          "Auto approving kubelet client certificate after SubjectAccessReview.",
      }] };
      prepareCertificateSigningRequestUpdate(updated, object, "approval");
      validateCertificateSigningRequest(updated, object, "approval");
      await this.store.update(resource, updated, object.metadata.resourceVersion);
      return;
    }
    const config = this.options.signers?.[String(signer)];
    if (config === undefined) return;
    const updated = structuredClone(object);
    const error = signingRequestError(info, object);
    if (error !== undefined) {
      const conditions = updated.status!.conditions as unknown[];
      updated.status = { ...updated.status, conditions: [...conditions, {
        type: "Failed", status: "True", reason: "SignerValidationFailure", message: error,
      }] };
    } else {
      updated.status = { ...updated.status, certificate: await signCertificateRequest(info, object, config) };
    }
    prepareCertificateSigningRequestUpdate(updated, object, "status");
    validateCertificateSigningRequest(updated, object, "status");
    await this.store.update(resource, updated, object.metadata.resourceVersion);
  }
}
