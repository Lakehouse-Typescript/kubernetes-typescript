import { isRecord, type StatusCause } from "./types.js";

const sysctlSegment = "[a-z0-9](?:[-_a-z0-9]*[a-z0-9])?";
const sysctlNamePattern = new RegExp(`^(?:${sysctlSegment}[./])*${sysctlSegment}$`);
const ipcSysctls = new Set([
  "kernel.sem", "kernel.shmall", "kernel.shmmax", "kernel.shmmni", "kernel.shm_rmid_forced",
  "kernel.shm", "kernel.msgmax", "kernel.msgmnb", "kernel.msgmni", "kernel.msg",
]);

export function normalizeSysctlName(name: string): string {
  const separator = name.search(/[./]/);
  if (separator < 0 || name[separator] === ".") return name;
  return name.replace(/[./]/g, (character) => character === "." ? "/" : ".");
}

export function sysctlNamespace(name: string): "IPC" | "Net" | "UTS" | "User" | undefined {
  const normalized = normalizeSysctlName(name).split("*", 1)[0] ?? "";
  if (ipcSysctls.has(normalized) || normalized.startsWith("fs.mqueue.")) return "IPC";
  if (normalized.startsWith("net.")) return "Net";
  if (normalized.startsWith("user.")) return "User";
  if (normalized === "kernel.domainname") return "UTS";
  return undefined;
}

function hostConflict(name: string, spec: Record<string, unknown>): string | undefined {
  const namespace = sysctlNamespace(name);
  if (spec.hostNetwork === true && namespace === "Net") return "hostNetwork";
  if (spec.hostIPC === true && namespace === "IPC") return "hostIPC";
  return undefined;
}

export function podSysctlCauses(
  spec: Record<string, unknown>,
  path: string,
  previous?: Record<string, unknown>,
): StatusCause[] {
  const security = isRecord(spec.securityContext) ? spec.securityContext : {};
  if (!Array.isArray(security.sysctls)) return [];
  const previousSecurity = isRecord(previous?.securityContext) ? previous.securityContext : {};
  const allowHostConflict = Array.isArray(previousSecurity.sysctls) && previousSecurity.sysctls.some((entry) =>
    isRecord(entry) && typeof entry.name === "string" && hostConflict(entry.name, previous ?? {}) !== undefined);
  const causes: StatusCause[] = [];
  const names = new Set<string>();
  security.sysctls.forEach((entry, index) => {
    const name = isRecord(entry) && typeof entry.name === "string" ? entry.name : "";
    const field = `${path}.securityContext.sysctls[${index}].name`;
    if (name === "") causes.push({ reason: "FieldValueRequired", field, message: "is required" });
    else if (name.length > 253 || !sysctlNamePattern.test(name)) {
      causes.push({ reason: "FieldValueInvalid", field, message: `Invalid value: ${JSON.stringify(name)}: must be at most 253 characters and a valid sysctl name` });
    } else if (names.has(name)) {
      causes.push({ reason: "FieldValueDuplicate", field, message: `Duplicate value: ${JSON.stringify(name)}` });
    }
    if (!allowHostConflict) {
      const host = hostConflict(name, spec);
      if (host !== undefined) causes.push({ reason: "FieldValueInvalid", field,
        message: `Invalid value: ${JSON.stringify(name)}: may not be specified when '${host}' is true` });
    }
    names.add(name);
  });
  return causes;
}
