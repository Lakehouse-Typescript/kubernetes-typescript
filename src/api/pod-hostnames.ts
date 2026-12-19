import { isIP } from "node:net";
import { isRecord, type StatusCause } from "./types.js";

function dnsLabel(value: string): boolean {
  return value.length <= 63 && /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(value);
}

function dnsSubdomain(value: string): boolean {
  return value.length > 0 && value.length <= 253 && value.split(".").every((label) =>
    /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(label));
}

export function podHostnameCauses(spec: Record<string, unknown>, path = "spec", allowOverride = true): StatusCause[] {
  const causes: StatusCause[] = [];
  const add = (field: string, message: string): void => { causes.push({ reason: "FieldValueInvalid", field: `${path}.${field}`, message }); };
  for (const field of ["hostname", "subdomain"]) {
    const value = spec[field];
    if (value != null && value !== "" && (typeof value !== "string" || !dnsLabel(value))) add(field, "must be a valid DNS label");
  }
  const override = allowOverride ? spec.hostnameOverride : undefined;
  if (override != null) {
    if (typeof override !== "string" || override.length > 64 || !dnsSubdomain(override)) {
      add("hostnameOverride", "must be a valid DNS subdomain of at most 64 characters");
    }
    if (spec.hostNetwork === true) add("hostnameOverride", "may not be specified when hostNetwork is true");
    if (spec.setHostnameAsFQDN === true) add("hostnameOverride", "may not be specified when setHostnameAsFQDN is true");
  }
  if (Array.isArray(spec.hostAliases)) spec.hostAliases.forEach((alias, index) => {
    if (!isRecord(alias)) { add(`hostAliases[${index}]`, "must be an object"); return; }
    if (typeof alias.ip !== "string" || isIP(alias.ip) === 0) add(`hostAliases[${index}].ip`, "must be a valid IP address");
    if (Array.isArray(alias.hostnames)) alias.hostnames.forEach((name, nameIndex) => {
      if (typeof name !== "string" || !dnsSubdomain(name)) add(`hostAliases[${index}].hostnames[${nameIndex}]`, "must be a valid DNS subdomain");
    });
  });
  return causes;
}
