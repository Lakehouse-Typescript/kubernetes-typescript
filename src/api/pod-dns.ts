import { isIP } from "node:net";
import { isRecord, type StatusCause } from "./types.js";

function validNameserver(value: unknown): boolean {
  if (typeof value !== "string") return false;
  if (isIP(value) !== 0) return true;
  const parts = value.split(".");
  return parts.length === 4 && parts.every((part) => /^\d{1,3}$/.test(part) && Number(part) <= 255);
}

export function podDnsCauses(spec: Record<string, unknown>, path = "spec"): StatusCause[] {
  const causes: StatusCause[] = [];
  const add = (field: string, message: string, reason = "FieldValueInvalid"): void => {
    causes.push({ reason, field: path + "." + field, message });
  };
  const policy = spec.dnsPolicy;
  if (policy !== undefined && !["ClusterFirst", "ClusterFirstWithHostNet", "Default", "None"].includes(String(policy))) {
    add("dnsPolicy", "must be ClusterFirst, ClusterFirstWithHostNet, Default, or None", "FieldValueNotSupported");
  }
  const config = isRecord(spec.dnsConfig) ? spec.dnsConfig : undefined;
  if (policy === "None" && config === undefined) add("dnsConfig", "is required when dnsPolicy is None", "FieldValueRequired");
  if (config === undefined) return causes;
  const nameservers = Array.isArray(config.nameservers) ? config.nameservers : [];
  if (policy === "None" && nameservers.length === 0) {
    add("dnsConfig.nameservers", "at least one nameserver is required when dnsPolicy is None", "FieldValueRequired");
  }
  if (nameservers.length > 3) add("dnsConfig.nameservers", "must contain at most 3 nameservers");
  nameservers.forEach((value, index) => {
    if (!validNameserver(value)) add("dnsConfig.nameservers[" + index + "]", "must be a valid IP address");
  });
  const searches = Array.isArray(config.searches) ? config.searches : [];
  if (searches.length > 32) add("dnsConfig.searches", "must contain at most 32 search paths");
  if (Buffer.byteLength(searches.filter((value): value is string => typeof value === "string").join(" ")) > 2048) {
    add("dnsConfig.searches", "must contain at most 2048 characters including spaces");
  }
  searches.forEach((value, index) => {
    if (value === ".") return;
    const name = typeof value === "string" ? value.replace(/\.$/, "") : "";
    if (!name || name.length > 253 || !name.split(".").every((label) =>
      /^[a-z0-9_](?:[-a-z0-9_]*[a-z0-9_])?$/.test(label))) {
      add("dnsConfig.searches[" + index + "]", "must be a valid DNS subdomain");
    }
  });
  if (Array.isArray(config.options)) config.options.forEach((option, index) => {
    if (!isRecord(option) || typeof option.name !== "string" || option.name === "") {
      add("dnsConfig.options[" + index + "].name", "is required", "FieldValueRequired");
    }
  });
  return causes;
}
