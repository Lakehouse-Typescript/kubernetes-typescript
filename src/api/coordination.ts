import { KubernetesSemver } from "./kubernetes-semver.js";
import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";
import { validQualifiedName } from "./validation-names.js";

export const oldestEmulationVersion = "OldestEmulationVersion";

export function validLeaseCandidateName(name: string): boolean {
  return name.length > 0 && name.length <= 253 && name !== "." && !name.startsWith("..") &&
    /^[-._a-zA-Z0-9]+$/.test(name);
}

export function coordinationCauses(object: KubernetesObject, previous?: KubernetesObject): StatusCause[] {
  const causes: StatusCause[] = [];
  const add = (reason: string, message: string, field: string): void => { causes.push({ reason, message, field }); };
  const spec = isRecord(object.spec) ? object.spec : {};
  const strategy = spec.strategy;
  const validateStrategy = (): void => {
    if (typeof strategy !== "string" ||
      (strategy !== oldestEmulationVersion && (!strategy.includes("/") || !validQualifiedName(strategy)))) {
      add("FieldValueNotSupported", "must be OldestEmulationVersion or a qualified name", "spec.strategy");
    }
  };
  if (object.kind === "Lease") {
    if (typeof spec.leaseDurationSeconds === "number" && spec.leaseDurationSeconds <= 0) {
      add("FieldValueInvalid", "must be greater than 0", "spec.leaseDurationSeconds");
    }
    if (typeof spec.leaseTransitions === "number" && spec.leaseTransitions < 0) {
      add("FieldValueInvalid", "must be greater than or equal to 0", "spec.leaseTransitions");
    }
    if (strategy != null) validateStrategy();
    if (typeof spec.preferredHolder === "string" && spec.preferredHolder !== "" && !strategy) {
      add("FieldValueForbidden", "may only be specified if strategy is defined", "spec.preferredHolder");
    }
    return causes;
  }
  const name = object.metadata.name;
  if (typeof name !== "string" || name === "") {
    if (!object.metadata.generateName) add("FieldValueRequired", "name or generateName is required", "metadata.name");
  } else if (!validLeaseCandidateName(name)) {
    add("FieldValueInvalid", "must be a valid ConfigMap key", "metadata.name");
  }
  if (typeof spec.leaseName !== "string" || spec.leaseName === "") {
    add("FieldValueRequired", "leaseName is required", "spec.leaseName");
  }
  if (previous !== undefined && (spec.leaseName ?? "") !== (previous.spec?.leaseName ?? "")) {
    add("FieldValueForbidden", "field is immutable", "spec.leaseName");
  }
  const binary = typeof spec.binaryVersion === "string" ? KubernetesSemver.parse(spec.binaryVersion) : undefined;
  const emulation = typeof spec.emulationVersion === "string" ? KubernetesSemver.parse(spec.emulationVersion) : undefined;
  if (!spec.binaryVersion) add("FieldValueRequired", "binaryVersion is required", "spec.binaryVersion");
  else if (binary === undefined) add("FieldValueInvalid", "must be a valid semantic version", "spec.binaryVersion");
  if (spec.emulationVersion && emulation === undefined) {
    add("FieldValueInvalid", "must be a valid semantic version", "spec.emulationVersion");
  }
  if (binary !== undefined && emulation !== undefined && binary.compare(emulation) < 0n) {
    add("FieldValueInvalid", "must be greater than or equal to emulationVersion", "spec.binaryVersion");
  }
  if (!strategy) add("FieldValueRequired", "strategy is required", "spec.strategy");
  else validateStrategy();
  if (strategy === oldestEmulationVersion &&
    (emulation === undefined || (emulation.majorVersion === 0n && emulation.minorVersion === 0n &&
      emulation.patchVersion === 0n && emulation.prerelease.length === 0))) {
    add("FieldValueRequired", "must be specified for OldestEmulationVersion", "spec.emulationVersion");
  }
  return causes;
}
