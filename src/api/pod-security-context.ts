import { isRecord, type StatusCause } from "./types.js";
import { validateDnsSubdomain } from "./validation-names.js";

export function podSecurityContextCauses(
  spec: Record<string, unknown>, path: string, previous?: Record<string, unknown>,
): StatusCause[] {
  const causes: StatusCause[] = [];
  const invalid = (field: string, message: string) => causes.push({ reason: "FieldValueInvalid", field, message });
  const unsupported = (field: string, values: string[]) => causes.push({
    reason: "FieldValueNotSupported", field, message: `must be one of ${values.join(", ")}`,
  });
  const forbidden = (field: string, os: string) => causes.push({
    reason: "FieldValueForbidden", field, message: `cannot be set for a ${os} pod`,
  });
  const hasSysAdmin = (context: Record<string, unknown>): boolean => isRecord(context.capabilities) &&
    Array.isArray(context.capabilities.add) && context.capabilities.add.includes("CAP_SYS_ADMIN");
  const allowExistingSysAdmin = ["containers", "initContainers", "ephemeralContainers"].some((group) =>
    Array.isArray(previous?.[group]) && previous[group].some((container: unknown) =>
      isRecord(container) && isRecord(container.securityContext) &&
      container.securityContext.allowPrivilegeEscalation !== true && hasSysAdmin(container.securityContext)));
  const validateId = (value: unknown, field: string) => {
    if (value != null && (typeof value !== "number" || !Number.isInteger(value) || value < 0 || value > 2147483647)) {
      invalid(field, "must be between 0 and 2147483647, inclusive");
    }
  };
  const validateProfile = (value: unknown, field: string, appArmor: boolean) => {
    if (value == null || !isRecord(value)) return;
    if (value.type == null || value.type === "") {
      causes.push({ reason: "FieldValueRequired", field: `${field}.type`, message: "type is required" });
    } else if (!["Localhost", "RuntimeDefault", "Unconfined"].includes(String(value.type))) {
      causes.push({ reason: "FieldValueNotSupported", field: `${field}.type`, message: "must be Localhost, RuntimeDefault or Unconfined" });
    }
    if (value.type === "Localhost") {
      if (value.localhostProfile == null) {
        causes.push({ reason: "FieldValueRequired", field: `${field}.localhostProfile`, message: "must be set when type is Localhost" });
      } else if (typeof value.localhostProfile === "string") {
        const profile = value.localhostProfile;
        if (appArmor) {
          if (profile !== profile.trim()) invalid(`${field}.localhostProfile`, "must not be padded with whitespace");
          else if (profile === "") causes.push({ reason: "FieldValueRequired", field: `${field}.localhostProfile`, message: "must be set when type is Localhost" });
          if (Buffer.byteLength(profile) > 4095) invalid(`${field}.localhostProfile`, "must be at most 4095 bytes");
        } else {
          if (profile.startsWith("/")) invalid(`${field}.localhostProfile`, "must be a relative path");
          if (profile.split("/").includes("..")) invalid(`${field}.localhostProfile`, "must not contain '..'");
        }
      }
    } else if ((value.type === "RuntimeDefault" || value.type === "Unconfined") && value.localhostProfile != null) {
      invalid(`${field}.localhostProfile`, "can only be set when type is Localhost");
    }
  };
  const validateWindowsOptions = (value: unknown, field: string) => {
    if (!isRecord(value)) return;
    if (value.gmsaCredentialSpecName != null &&
        (typeof value.gmsaCredentialSpecName !== "string" || !validateDnsSubdomain(value.gmsaCredentialSpecName))) {
      invalid(`${field}.gmsaCredentialSpecName`, "must be a DNS subdomain");
    }
    if (typeof value.gmsaCredentialSpec === "string" && (value.gmsaCredentialSpec.length === 0 || Buffer.byteLength(value.gmsaCredentialSpec) > 65536)) {
      invalid(`${field}.gmsaCredentialSpec`, "must contain between 1 and 65536 bytes");
    }
    if (typeof value.runAsUserName !== "string") return;
    const name = value.runAsUserName;
    const parts = name.split("\\");
    const hasControl = [...name].some((character) => {
      const code = character.charCodeAt(0);
      return code < 32 || code === 127;
    });
    if (name.length === 0 || hasControl || parts.length > 2) {
      invalid(`${field}.runAsUserName`, "must be a valid Windows user name");
      return;
    }
    const domain = parts.length === 2 ? parts[0] ?? "" : undefined;
    const user = parts.at(-1) ?? "";
    const netBios = domain !== undefined && Buffer.byteLength(domain) < 256 && domain.length > 0 && domain.length <= 15 &&
      !/[\\/:*?"<>|]/.test(domain) && !domain.startsWith(".");
    const dns = domain !== undefined && Buffer.byteLength(domain) < 256 && domain.split(".").every((part) =>
      part.length > 0 && part.length <= 63 && /^[A-Za-z0-9](?:[-A-Za-z0-9]*[A-Za-z0-9])?$/.test(part));
    if ((domain !== undefined && !netBios && !dns) || user.length === 0 || Buffer.byteLength(user) > 104 ||
        /^[. ]+$/.test(user) || [...'"/\\:;|=,+*?<>@[]'].some((character) => user.includes(character))) {
      invalid(`${field}.runAsUserName`, "must be a valid Windows user name");
    }
  };
  const validateContext = (context: Record<string, unknown>, field: string, pod: boolean) => {
    for (const key of ["runAsUser", "runAsGroup", ...(pod ? ["fsGroup"] : [])]) validateId(context[key], `${field}.${key}`);
    if (pod && Array.isArray(context.supplementalGroups)) {
      context.supplementalGroups.forEach((group, index) => validateId(group, `${field}.supplementalGroups[${index}]`));
    }
    validateProfile(context.seccompProfile, `${field}.seccompProfile`, false);
    validateProfile(context.appArmorProfile, `${field}.appArmorProfile`, true);
    validateWindowsOptions(context.windowsOptions, `${field}.windowsOptions`);
    if (pod) {
      for (const [key, values] of [
        ["fsGroupChangePolicy", ["Always", "OnRootMismatch"]],
        ["supplementalGroupsPolicy", ["Merge", "Strict"]],
        ["seLinuxChangePolicy", ["Recursive", "MountOption"]],
      ] as const) {
        if (context[key] != null && !values.some((value) => value === context[key])) unsupported(`${field}.${key}`, [...values]);
      }
    }
    const os = isRecord(spec.os) ? spec.os.name : undefined;
    if (os === "linux" && context.windowsOptions != null) forbidden(`${field}.windowsOptions`, "linux");
    if (os === "windows") {
      const keys = pod
        ? ["appArmorProfile", "seLinuxOptions", "seccompProfile", "fsGroup", "fsGroupChangePolicy", "runAsUser", "runAsGroup", "supplementalGroups", "supplementalGroupsPolicy", "seLinuxChangePolicy"]
        : ["appArmorProfile", "seLinuxOptions", "seccompProfile", "capabilities", "readOnlyRootFilesystem", "privileged", "allowPrivilegeEscalation", "procMount", "runAsUser", "runAsGroup"];
      for (const key of keys) if (context[key] != null) forbidden(`${field}.${key}`, "windows");
      if (pod && Array.isArray(context.sysctls) && context.sysctls.length > 0) forbidden(`${field}.sysctls`, "windows");
    }
    if (!pod && context.allowPrivilegeEscalation === false && context.privileged === true) {
      invalid(field, "cannot set allowPrivilegeEscalation to false and privileged to true");
    }
    if (!pod && context.allowPrivilegeEscalation === false && !allowExistingSysAdmin && hasSysAdmin(context)) {
      invalid(field, "cannot set allowPrivilegeEscalation to false and capabilities.Add CAP_SYS_ADMIN");
    }
  };
  if (isRecord(spec.securityContext)) validateContext(spec.securityContext, `${path}.securityContext`, true);
  for (const group of ["containers", "initContainers", "ephemeralContainers"]) {
    if (!Array.isArray(spec[group])) continue;
    spec[group].forEach((container: unknown, index: number) => {
      if (isRecord(container) && isRecord(container.securityContext)) {
        validateContext(container.securityContext, `${path}.${group}[${index}].securityContext`, false);
      }
    });
  }
  return causes;
}
