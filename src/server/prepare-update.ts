import { ApiError, invalid, objectModified } from "../api/errors.js";
import { normalizeObject, type FieldValidationMode, type ResourceDefinition } from "../api/resources.js";
import { isRecord, type KubernetesObject, type ObjectMeta, type StatusCause } from "../api/types.js";
import { updateResourceGeneration } from "../api/resource-generation.js";
import { canDecodeManagedFields, isManagedFieldsReset } from "../api/metadata-validation.js";
import { statusUpdateMetadata } from "../api/status-strategy.js";
import { preparePersistentVolumeStatus } from "../api/persistent-volume-status.js";
import { mergePodResizeFields, replacePodEphemeralContainers } from "./pod-update-validation.js";
import type { ParsedRoute } from "./request-route.js";
import { copyPlainObject } from "../util/clone.js";

interface PrepareUpdateOptions {
  value: unknown;
  resource: ResourceDefinition;
  route: ParsedRoute;
  current: KubernetesObject;
  currentForRequest: KubernetesObject;
  name: string;
  statusOnly: boolean;
  requireResourceVersion: boolean;
  fieldValidation: FieldValidationMode;
  warnings: string[];
  duplicateFields: string[];
  namespaceFinalizeOnly: boolean;
  resizeOnly: boolean;
  apply: boolean;
  patch: boolean;
}

function validateSystemMetadata(metadata: Record<string, unknown>, current: KubernetesObject, name: string, patch: boolean): void {
  const { uid, deletionTimestamp, deletionGracePeriodSeconds } = metadata;
  const causes: StatusCause[] = [];
  const immutable = (field: string, value: unknown): void => {
    causes.push({ reason: "FieldValueInvalid", field: "metadata." + field, message: `Invalid value: ${JSON.stringify(value)}: field is immutable` });
  };
  if (typeof uid === "string" && uid !== "" && uid !== current.metadata.uid) {
    // A replacement names the object it means to replace, while a patch names a value to change.
    if (!patch) {
      throw new ApiError("Conflict", `Precondition failed: UID in precondition: ${uid}, UID in object meta: ${current.metadata.uid}`,
        { name, kind: current.kind });
    }
    immutable("uid", uid);
  }
  if (deletionTimestamp !== undefined && deletionTimestamp !== null && current.metadata.deletionTimestamp === undefined) {
    immutable("deletionTimestamp", deletionTimestamp);
  }
  if (deletionGracePeriodSeconds !== undefined && deletionGracePeriodSeconds !== null &&
      deletionGracePeriodSeconds !== current.metadata.deletionGracePeriodSeconds) {
    immutable("deletionGracePeriodSeconds", deletionGracePeriodSeconds);
  }
  if (causes.length > 0) throw invalid(current.kind, name, causes);
}

export function prepareUpdate(options: PrepareUpdateOptions): {
  prepared: KubernetesObject;
  ephemeralContainersOnly: boolean;
  namespaceFinalizersToStore: string[] | undefined;
} {
  const { value, resource, route, current, currentForRequest, name, statusOnly, requireResourceVersion,
    fieldValidation, warnings, duplicateFields, namespaceFinalizeOnly, resizeOnly, apply, patch } = options;
    const ephemeralContainersOnly = resource.kind === "Pod" && route.subresource === "ephemeralcontainers";
    const inputRecord = isRecord(value) ? value : undefined;
    if (inputRecord === undefined) throw new ApiError("BadRequest", "request body must be a JSON object");
    const inputMetadata = isRecord(inputRecord.metadata) ? inputRecord.metadata : {};
    let namespaceFinalizersToStore: string[] | undefined;
    if (namespaceFinalizeOnly) {
      if (resource.kind !== "Namespace") throw new ApiError("NotFound", "namespace finalize subresource not found");
      const inputSpec = isRecord(inputRecord.spec) ? inputRecord.spec : {};
      const requestedFinalizers = inputSpec.finalizers ?? [];
      if (!Array.isArray(requestedFinalizers) || requestedFinalizers.some((finalizer) => typeof finalizer !== "string" || finalizer === "")) {
        throw invalid("Namespace", name, [{
          reason: "FieldValueInvalid",
          message: "must be an array of non-empty strings",
          field: "spec.finalizers",
        }]);
      }
      namespaceFinalizersToStore = [...new Set(requestedFinalizers as string[])];
    }
    const submittedVersion = inputMetadata.resourceVersion;
    if (requireResourceVersion && (typeof submittedVersion !== "string" || submittedVersion === "" || submittedVersion === "0")) {
      throw invalid(resource.kind, name, [{
        reason: "FieldValueInvalid", message: "Invalid value: 0: must be specified for an update", field: "metadata.resourceVersion",
      }]);
    }
    if (
      typeof submittedVersion === "string" && submittedVersion !== "" && submittedVersion !== "0" &&
      submittedVersion !== current.metadata.resourceVersion
    ) {
      throw objectModified(resource.kind, name);
    }
    validateSystemMetadata(inputMetadata, current, name, patch);

    let prepared: KubernetesObject;
    if (statusOnly) {
      const metadata = statusUpdateMetadata(resource, inputMetadata as ObjectMeta, currentForRequest.metadata);
      for (const key of ["uid", "creationTimestamp", "generation", "deletionTimestamp", "deletionGracePeriodSeconds"] as const) {
        if (Object.hasOwn(current.metadata, key)) metadata[key] = current.metadata[key] as never;
        else delete metadata[key];
      }
      if (metadata.name !== undefined && metadata.name !== name) {
        throw new ApiError("BadRequest", "metadata.name must match the request path");
      }
      prepared = normalizeObject({
        ...currentForRequest,
        metadata,
        // Normalization copies the input before applying defaults and validation.
        status: isRecord(inputRecord.status) ? inputRecord.status : {},
      }, resource, route.namespace, {
        fieldValidation, warnings, duplicateFields, previous: currentForRequest, statusOnly: true, deferNetworkingValidation: true, deferRbacValidation: true, deferServiceValidation: true, deferSecretValidation: true, deferMetadataValidation: true,
      });
      // Non-apply subresource updates restore live ownership below.
      if ((apply || route.subresource === undefined) && Array.isArray(inputMetadata.managedFields)) {
        prepared.metadata.managedFields = copyPlainObject(inputMetadata.managedFields) as KubernetesObject["metadata"]["managedFields"];
      }
      prepared.metadata.resourceVersion = current.metadata.resourceVersion;
    } else {
      let valueToNormalize = value;
      if (resource.group === "certificates.k8s.io" && resource.kind === "CertificateSigningRequest") {
        valueToNormalize = { ...structuredClone(inputRecord), spec: structuredClone(currentForRequest.spec ?? {}) };
      }
      if (resource.kind === "Pod" && !ephemeralContainersOnly) {
        const podValue = structuredClone(inputRecord);
        const podSpec = isRecord(podValue.spec) ? structuredClone(podValue.spec) : {};
        const currentSpec = isRecord(currentForRequest.spec) ? currentForRequest.spec : {};
        if (Object.hasOwn(currentSpec, "ephemeralContainers")) {
          podSpec.ephemeralContainers = structuredClone(currentSpec.ephemeralContainers);
        } else {
          delete podSpec.ephemeralContainers;
        }
        podValue.spec = podSpec;
        valueToNormalize = podValue;
      }
      prepared = normalizeObject(valueToNormalize, resource, route.namespace, {
        fieldValidation, warnings, duplicateFields, previous: currentForRequest, deferNetworkingValidation: true, deferRbacValidation: true, deferServiceValidation: true, deferSecretValidation: true, deferMetadataValidation: true,
      });
      if (prepared.metadata.name !== undefined && prepared.metadata.name !== name) {
        throw new ApiError("BadRequest", "metadata.name must match the request path");
      }
      if (resource.kind === "Pod") {
        prepared = replacePodEphemeralContainers(currentForRequest, prepared, ephemeralContainersOnly);
        if (resizeOnly) prepared = mergePodResizeFields(prepared, currentForRequest);
      }
      prepared.metadata.name = name;
      prepared.metadata.uid = current.metadata.uid;
      prepared.metadata.creationTimestamp = current.metadata.creationTimestamp;
      for (const key of ["deletionTimestamp", "deletionGracePeriodSeconds"] as const) {
        if (Object.hasOwn(current.metadata, key)) prepared.metadata[key] = current.metadata[key] as never;
        else delete prepared.metadata[key];
      }
      if (prepared.metadata.managedFields === undefined && current.metadata.managedFields !== undefined) {
        prepared.metadata.managedFields = current.metadata.managedFields;
      }
      if (resource.kind === "Namespace") {
        const currentSpec = isRecord(currentForRequest.spec) ? currentForRequest.spec : {};
        const namespaceSpec = namespaceFinalizeOnly
          ? structuredClone(currentSpec)
          : isRecord(prepared.spec) ? prepared.spec : {};
        const finalizersToKeep = namespaceFinalizeOnly ? namespaceFinalizersToStore ?? [] : currentSpec.finalizers;
        if (finalizersToKeep === undefined) delete namespaceSpec.finalizers;
        else namespaceSpec.finalizers = structuredClone(finalizersToKeep);
        prepared.spec = namespaceSpec;
        if (currentForRequest.status === undefined) delete prepared.status;
        else prepared.status = currentForRequest.status;
      } else if (resource.subresources?.includes("status")) {
        if (currentForRequest.status === undefined) delete prepared.status;
        else prepared.status = currentForRequest.status;
      }
      if (resource.kind === "CustomResourceDefinition") {
        const versions = Array.isArray(prepared.spec?.versions) ? prepared.spec.versions.filter(isRecord) : [];
        const storage = versions.find((version) => version.storage === true)?.name;
        const status = isRecord(currentForRequest.status) ? structuredClone(currentForRequest.status) : {};
        const stored = Array.isArray(status.storedVersions) ? status.storedVersions : [];
        if (typeof storage === "string" && !stored.includes(storage)) stored.push(storage);
        status.storedVersions = stored;
        prepared.status = status;
      }
      prepared.metadata.resourceVersion = current.metadata.resourceVersion;
    }
  if (!apply) {
    const requested = prepared.metadata.managedFields;
    const live = currentForRequest.metadata.managedFields;
    if (route.subresource !== undefined || (!isManagedFieldsReset(requested) && !canDecodeManagedFields(requested))) {
      if (live === undefined) delete prepared.metadata.managedFields;
      else prepared.metadata.managedFields = copyPlainObject(live);
    }
  }
  if (statusOnly && resource.group === "" && resource.kind === "PersistentVolume") {
    preparePersistentVolumeStatus(prepared, currentForRequest);
  }
  updateResourceGeneration(resource, prepared, currentForRequest, statusOnly);
  return { prepared, ephemeralContainersOnly, namespaceFinalizersToStore };
}
