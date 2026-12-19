import type { Environment } from "@marcbachmann/cel-js";
import { kubernetesRequestURLError } from "./kubernetes-url-cel.js";

const names = ["dns1123Label", "dns1123Subdomain", "dns1035Label", "qualifiedName", "dns1123LabelPrefix",
  "dns1123SubdomainPrefix", "dns1035LabelPrefix", "labelValue", "uri", "uuid", "byte", "date", "datetime"] as const;
type FormatName = typeof names[number];
const dnsLabel = "[a-z0-9]([-a-z0-9]*[a-z0-9])?";
const dnsSubdomain = dnsLabel + "(\\." + dnsLabel + ")*";
const dns1035 = "[a-z]([-a-z0-9]*[a-z0-9])?";
const labelKey = "([A-Za-z0-9][-A-Za-z0-9_.]*)?[A-Za-z0-9]";

function regexMessage(message: string, pattern: string, ...examples: string[]): string {
  return message + " (e.g. " + examples.map((example) => `'${example}', `).join(" or ") + `regex used for validation is '${pattern}')`;
}

function dns(value: string, kind: "label" | "subdomain" | "1035"): string[] {
  const errors: string[] = [];
  const max = kind === "subdomain" ? 253 : 63;
  if (Buffer.byteLength(value) > max) errors.push(`must be no more than ${max} characters`);
  const subdomainValid = /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?(?:\.[a-z0-9](?:[-a-z0-9]*[a-z0-9])?)*$/.test(value);
  const labelValid = /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(value);
  const dns1035Valid = /^[a-z](?:[-a-z0-9]*[a-z0-9])?$/.test(value);
  if (kind === "label" && !labelValid) {
    errors.push(subdomainValid ? "must not contain dots" : regexMessage("a lowercase RFC 1123 label must consist of lower case alphanumeric characters or '-', and must start and end with an alphanumeric character", dnsLabel, "my-name", "123-abc"));
  } else if (kind === "subdomain" && !subdomainValid) {
    errors.push(regexMessage("a lowercase RFC 1123 subdomain must consist of lower case alphanumeric characters, '-' or '.', and must start and end with an alphanumeric character", dnsSubdomain, "example.com"));
  } else if (kind === "1035" && !dns1035Valid) {
    errors.push(regexMessage("a DNS-1035 label must consist of lower case alphanumeric characters or '-', start with an alphabetic character, and end with an alphanumeric character", dns1035, "my-name", "abc-123"));
  }
  return errors;
}

function qualified(value: string): string[] {
  const parts = value.split("/");
  if (parts.length > 2) return ["a valid label key " + regexMessage("must consist of alphanumeric characters, '-', '_' or '.', and must start and end with an alphanumeric character", labelKey, "MyName", "my.name", "123-abc") + " with an optional DNS subdomain prefix and '/' (e.g. 'example.com/MyName')"];
  const errors: string[] = [];
  if (parts.length === 2) {
    const prefix = parts[0] ?? "";
    if (prefix === "") errors.push("prefix part must be non-empty");
    else errors.push(...dns(prefix, "subdomain").map((error) => "prefix part " + error));
  }
  const name = parts.at(-1) ?? "";
  if (name === "") errors.push("name part must be non-empty");
  else if (Buffer.byteLength(name) > 63) errors.push("name part must be no more than 63 bytes");
  if (!/^[A-Za-z0-9](?:[-A-Za-z0-9_.]*[A-Za-z0-9])?$/.test(name)) {
    errors.push("name part " + regexMessage("must consist of alphanumeric characters, '-', '_' or '.', and must start and end with an alphanumeric character", labelKey, "MyName", "my.name", "123-abc"));
  }
  return errors;
}

function date(value: string): boolean {
  const match = /^(\d{4})-(\d{2})-(\d{2})$/.exec(value);
  if (match === null) return false;
  const year = Number(match[1]), month = Number(match[2]), day = Number(match[3]);
  const leap = year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0);
  const days = [31, leap ? 29 : 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
  return month >= 1 && month <= 12 && day >= 1 && day <= (days[month - 1] ?? 0);
}

function validate(name: FormatName, value: string): string[] {
  if (name.startsWith("dns")) {
    const prefix = name.endsWith("Prefix");
    const masked = prefix && value.length > 1 && value.endsWith("-") ? value.slice(0, -2) + "a" : value;
    return dns(masked, name.includes("Subdomain") ? "subdomain" : name.includes("1035") ? "1035" : "label");
  }
  if (name === "qualifiedName") return qualified(value);
  if (name === "labelValue") {
    const errors: string[] = [];
    if (Buffer.byteLength(value) > 63) errors.push("must be no more than 63 bytes");
    if (!/^(?:[A-Za-z0-9](?:[-A-Za-z0-9_.]*[A-Za-z0-9])?)?$/.test(value)) {
      errors.push(regexMessage("a valid label must be an empty string or consist of alphanumeric characters, '-', '_' or '.', and must start and end with an alphanumeric character", `(${labelKey})?`, "MyValue", "my_value", "12345"));
    }
    return errors;
  }
  if (name === "uuid") return /^[0-9a-f]{8}-?[0-9a-f]{4}-?[0-9a-f]{4}-?[0-9a-f]{4}-?[0-9a-f]{12}$/i.test(value) ? [] : ["does not match the UUID format"];
  if (name === "byte") return value.length > 0 && /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(value) ? [] : ["invalid base64"];
  if (name === "date") return date(value) ? [] : ["invalid date"];
  if (name === "datetime") {
    const parts = value.toLowerCase().split("t");
    const time = /^(\d{2}):(\d{2}):(\d{2})(?:.[0-9]+)?(?:z|[+-][0-9]{2}:[0-9]{2})$/.exec(parts[1] ?? "");
    return parts.length >= 2 && date(parts[0] ?? "") && time !== null && Number(time[1]) <= 23 && Number(time[2]) <= 59 && Number(time[3]) <= 59 ? [] : ["invalid datetime"];
  }
  const error = kubernetesRequestURLError(value);
  return error === undefined ? [] : [error];
}

class FormatNamespace {}
class KubernetesFormat { constructor(readonly name: FormatName) {} }

export function registerKubernetesFormatCel(environment: Environment): void {
  environment.registerType("KubernetesFormatNamespace", { ctor: FormatNamespace, fields: {} })
    .registerType("KubernetesFormat", { ctor: KubernetesFormat, fields: {} })
    .registerConstant("format", "KubernetesFormatNamespace", new FormatNamespace());
  const formats = new Map(names.map((name) => [name, new KubernetesFormat(name)]));
  const none = environment.parse("optional.none()");
  const some = environment.parse("optional.of(value)");
  for (const name of names) environment.registerFunction(`KubernetesFormatNamespace.${name}(): KubernetesFormat`, () => formats.get(name));
  environment.registerFunction("KubernetesFormatNamespace.named(string): optional<KubernetesFormat>", (_namespace: unknown, name: FormatName) => {
    const format = formats.get(name);
    return format === undefined ? none({}) : some({ value: format });
  }).registerFunction("KubernetesFormat.validate(string): optional<list<string>>", (format: KubernetesFormat, value: string) => {
    const errors = validate(format.name, value);
    return errors.length === 0 ? none({}) : some({ value: errors });
  }).registerOperator("KubernetesFormat == KubernetesFormat: bool", (a: KubernetesFormat, b: KubernetesFormat) => a.name === b.name);
}
