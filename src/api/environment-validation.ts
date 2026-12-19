import { validateDownwardSelector } from "./downward-volume.js";
import { isRecord, type StatusCause } from "./types.js";
import { validateDnsSubdomain } from "./validation-names.js";

const sources = ["fieldRef", "resourceFieldRef", "configMapKeyRef", "secretKeyRef", "fileKeyRef"];

function validEnvironmentName(value: unknown): value is string {
  return typeof value === "string" && value.length > 0 && !/[^\x20-\x3c\x3e-\x7e]/.test(value);
}

function validObjectName(value: unknown, prefix = false): boolean {
  if (typeof value !== "string") return false;
  return validateDnsSubdomain(prefix && value.endsWith("-") ? value.slice(0, -1) + "a" : value);
}

function validKey(value: unknown): boolean {
  return typeof value === "string" && value.length > 0 && value.length <= 253 &&
    /^[-._a-zA-Z0-9]+$/.test(value) && value !== "." && !value.startsWith("..");
}

export function validateEnvironment(spec: Record<string, unknown>, path: string, causes: StatusCause[]): void {
  const add = (field: string, message: string, reason = "FieldValueInvalid"): void => {
    causes.push({ reason, field, message });
  };
  for (const group of ["containers", "initContainers", "ephemeralContainers"]) {
    if (!Array.isArray(spec[group])) continue;
    spec[group].forEach((container, index) => {
      if (!isRecord(container)) return;
      const base = `${path}.${group}[${index}]`;
      if (Array.isArray(container.env)) container.env.forEach((entry, envIndex) => {
        if (!isRecord(entry)) return;
        const field = `${base}.env[${envIndex}]`;
        if (entry.name == null || entry.name === "") add(field + ".name", "Required value", "FieldValueRequired");
        else if (!validEnvironmentName(entry.name)) add(field + ".name", "must contain printable ASCII characters other than '='");
        if (entry.valueFrom == null) return;
        if (!isRecord(entry.valueFrom)) { add(field + ".valueFrom", "must be an environment source"); return; }
        const source = entry.valueFrom, selected = sources.filter((key) => source[key] != null);
        if (selected.length !== 1) add(field + ".valueFrom", "must specify exactly one environment value source");
        else if (typeof entry.value === "string" && entry.value !== "") add(field + ".valueFrom", "may not be specified when value is not empty");
        for (const key of selected) {
          const ref = source[key], refField = field + ".valueFrom." + key;
          if (!isRecord(ref)) { add(refField, "must be an object"); continue; }
          if (key === "fieldRef" || key === "resourceFieldRef") {
            validateDownwardSelector({ [key]: ref }, field + ".valueFrom", causes, false);
          } else if (key === "configMapKeyRef" || key === "secretKeyRef") {
            if (!validObjectName(ref.name)) add(refField + ".name", "must be a valid DNS subdomain");
            if (ref.key == null || ref.key === "") add(refField + ".key", "Required value", "FieldValueRequired");
            else if (!validKey(ref.key)) add(refField + ".key", "must be a valid configuration key");
          }
        }
      });
      if (Array.isArray(container.envFrom)) container.envFrom.forEach((entry, envIndex) => {
        if (!isRecord(entry)) return;
        const field = `${base}.envFrom[${envIndex}]`;
        if (entry.prefix != null && entry.prefix !== "" && !validEnvironmentName(entry.prefix)) {
          add(field + ".prefix", "must contain printable ASCII characters other than '='");
        }
        const selected = ["configMapRef", "secretRef"].filter((key) => entry[key] != null);
        if (selected.length !== 1) add(field, "must specify exactly one environment source");
        for (const key of selected) {
          const ref = entry[key];
          if (!isRecord(ref)) { add(field + "." + key, "must be an object"); continue; }
          if (ref.name == null || ref.name === "") add(field + "." + key + ".name", "Required value", "FieldValueRequired");
          else if (!validObjectName(ref.name, true)) add(field + "." + key + ".name", "must be a valid DNS subdomain");
        }
      });
    });
  }
}
