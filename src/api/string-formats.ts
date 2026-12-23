import { isIP } from "node:net";
import { isKubernetesRequestURL } from "../server/kubernetes-url-cel.js";
import { parseGoDuration } from "./cron-schedule.js";
import { parseLegacyIpNetwork } from "./ip-network.js";
import { validateDnsLabel, validateDnsSubdomain } from "./validation-names.js";

const durationUnits: Array<[names: string[], nanoseconds: bigint]> = [
  [["ns", "nano"], 1n],
  [["us", "µs", "micro"], 1_000n],
  [["ms", "milli"], 1_000_000n],
  [["s", "sec"], 1_000_000_000n],
  [["m", "min"], 60_000_000_000n],
  [["h", "hr", "hour"], 3_600_000_000_000n],
  [["d", "day"], 86_400_000_000_000n],
  [["w", "wk", "week"], 604_800_000_000_000n],
];

/** Parses a duration such as 1h30m or 3 days into nanoseconds. */
export function parseFormatDuration(value: string): bigint | undefined {
  try {
    return parseGoDuration(value);
  } catch { /* Try the longer notation. */ }
  let total = 0n, found = false;
  for (const [, amount, name] of value.matchAll(/(?<![0-9])([0-9]+)\s*([A-Za-zµ]+)/g)) {
    const digits = amount!.replace(/^0+/, "");
    if (digits.length > 19 || BigInt(digits) >= 2n ** 63n) return undefined;
    const unit = name!.toLowerCase();
    // The last name of a unit is also a prefix, which covers plurals such as days.
    for (const [names, nanoseconds] of durationUnits) {
      if (!names.includes(unit) && !unit.startsWith(names.at(-1)!)) continue;
      total += BigInt(digits) * nanoseconds;
      found = true;
    }
  }
  return found ? BigInt.asIntN(64, total) : undefined;
}

/** Parses a date such as 2006-01-02. */
export function parseFormatDate(value: string): Date | undefined {
  if (!/^[0-9]{4}-[0-9]{2}-[0-9]{2}$/.test(value)) return undefined;
  const date = new Date(value + "T00:00:00Z");
  return !Number.isNaN(date.getTime()) && date.toISOString().startsWith(value) ? date : undefined;
}

/** Parses a date and time. Without a time zone, the time is in UTC. */
export function parseFormatDateTime(value: string): Date | undefined {
  if (value === "") return new Date(0);
  const match = /^([0-9]{4}-[0-9]{2}-[0-9]{2})T([0-9]{2}:[0-5][0-9]:[0-5][0-9])([.,][0-9]+)?(Z|[+-](?:[01][0-9]|2[0-4]):[0-5][0-9])?$/.exec(value);
  if (match === null || parseFormatDate(match[1]!) === undefined || match[2]! >= "24") return undefined;
  const milliseconds = (match[3] ?? "").slice(1, 4).padEnd(3, "0");
  const time = Date.parse(`${match[1]}T${match[2]}.${milliseconds}Z`);
  const zone = /^([+-])([0-9]{2}):([0-9]{2})$/.exec(match[4] ?? "");
  if (zone === null) return new Date(time);
  const offset = (Number(zone[2]) * 60 + Number(zone[3])) * 60_000;
  return new Date(zone[1] === "+" ? time - offset : time + offset);
}

function validDateTime(value: string): boolean {
  const [date, time] = value.toLowerCase().split("t");
  const match = /^([0-9]{2}):([0-9]{2}):([0-9]{2})(?:.[0-9]+)?(?:z|[+-][0-9]{2}:[0-9]{2})$/.exec(time ?? "");
  return match !== null && parseFormatDate(date!) !== undefined && match[1]! <= "23" && match[2]! <= "59" && match[3]! <= "59";
}

const hostname = /^(?:[a-zA-Z0-9\p{S}\p{L}](?:-?[a-zA-Z0-9\p{S}\p{L}]{0,62})?|(?:[a-zA-Z0-9\p{S}\p{L}](?:[-a-zA-Z0-9\p{S}\p{L}]{0,61}[a-zA-Z0-9\p{S}\p{L}])?\.)+[a-zA-Z\p{L}]{2,63})$/u;

function validHostname(value: string): boolean {
  return hostname.test(value) && Buffer.byteLength(value) <= 255 && value.split(".").every((label) => Buffer.byteLength(label) <= 63);
}

const atoms = "[^\\s()<>\\[\\]:;@\\\\,.\"]+(?:\\.[^\\s()<>\\[\\]:;@\\\\,.\"]+)*", quoted = '"(?:[^"\\\\]|\\\\.)*"';
const address = `(?:${atoms}|${quoted})@\\s*(?:${atoms}|\\[([^\\[\\]]+)\\])`;
/** An address, or a name and an address in angle brackets, before any comments. */
const email = new RegExp(`^(?:\\s*${address}|(?:[^<>@()\\[\\]:;\\\\,"]|${quoted})*<\\s*${address}>)(?:\\s*\\([^()\\\\]*\\))*\\s*$`, "u");

function validEmail(value: string): boolean {
  const match = email.exec(value), literal = match?.[1] ?? match?.[2];
  return match !== null && (literal === undefined || isIP(literal) !== 0);
}

function validMac(value: string): boolean {
  if (/^[0-9a-fA-F]{4}(?:\.[0-9a-fA-F]{4})+$/.test(value)) return [6, 8, 20].includes(value.split(".").length * 2);
  if (/^(?:[0-9a-fA-F]{2})+$/.test(value)) return [6, 8, 20].includes(value.length / 2);
  if (!/^[0-9a-fA-F]{2}(?:([:-])[0-9a-fA-F]{2})(?:\1[0-9a-fA-F]{2})*$/.test(value)) return false;
  return [6, 8, 20].includes(value.split(/[:-]/).length);
}

function validIsbn10(value: string): boolean {
  const digits = value.replace(/[\s-]+/g, "");
  if (!/^[0-9]{9}[0-9X]$/.test(digits)) return false;
  return [...digits].reduce((sum, digit, index) => sum + (index + 1) * (digit === "X" ? 10 : Number(digit)), 0) % 11 === 0;
}

function validIsbn13(value: string): boolean {
  const digits = value.replace(/[\s-]+/g, "");
  if (!/^[0-9]{13}$/.test(digits)) return false;
  return [...digits].reduce((sum, digit, index) => sum + Number(digit) * (index % 2 === 0 ? 1 : 3), 0) % 10 === 0;
}

const creditCard = /^(?:4[0-9]{12}(?:[0-9]{3})?|5[1-5][0-9]{14}|6(?:011|5[0-9][0-9])[0-9]{12}|3[47][0-9]{13}|3(?:0[0-5]|[68][0-9])[0-9]{11}|(?:2131|1800|35[0-9]{3})[0-9]{11})$/;

function validCreditCard(value: string): boolean {
  const digits = value.replace(/[^0-9]+/g, "");
  if (!creditCard.test(digits)) return false;
  return [...digits].reverse().reduce((sum, digit, index) => {
    const weighted = Number(digit) * (index % 2 === 0 ? 1 : 2);
    return sum + (weighted > 9 ? weighted - 9 : weighted);
  }, 0) % 10 === 0;
}

const uuid = (version: string, variant: string): RegExp =>
  new RegExp(`^[0-9a-f]{8}-?[0-9a-f]{4}-?${version}[0-9a-f]{3}-?${variant}[0-9a-f]{3}-?[0-9a-f]{12}$`, "i");
const uuids = { uuid: uuid("[0-9a-f]", "[0-9a-f]"), uuid3: uuid("3", "[0-9a-f]"), uuid4: uuid("4", "[89ab]"), uuid5: uuid("5", "[89ab]") };
const color = "\\s*(0|[1-9][0-9]?|1[0-9][0-9]?|2[0-4][0-9]|25[0-5])\\s*";
const rgbColor = new RegExp(`^rgb\\(${color},${color},${color}\\)$`);

/** The string formats that CustomResourceDefinition schemas can use. Upstream ignores dashes in their names. */
const formats = new Map<string, (value: string) => boolean>([
  ["bsonobjectid", (value) => /^[0-9a-fA-F]{24}$/.test(value)],
  ["uri", isKubernetesRequestURL],
  ["email", validEmail],
  ["hostname", validHostname],
  ["ipv4", (value) => value.includes(".") && parseLegacyIpNetwork(value + (value.includes(":") ? "/128" : "/32")) !== undefined],
  ["ipv6", (value) => isIP(value) === 6 && !value.includes("%")],
  ["cidr", (value) => parseLegacyIpNetwork(value) !== undefined],
  ["mac", validMac],
  ...Object.entries(uuids).map(([name, pattern]): [string, (value: string) => boolean] => [name, (value) => pattern.test(value)]),
  ["isbn", (value) => validIsbn10(value) || validIsbn13(value)],
  ["isbn10", validIsbn10],
  ["isbn13", validIsbn13],
  ["creditcard", validCreditCard],
  ["ssn", (value) => value.length === 11 && /^[0-9]{3}[- ]?[0-9]{2}[- ]?[0-9]{4}$/.test(value)],
  ["hexcolor", (value) => /^#?(?:[0-9a-fA-F]{3}|[0-9a-fA-F]{6})$/.test(value)],
  ["rgbcolor", (value) => rgbColor.test(value)],
  ["byte", (value) => value !== "" && /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(value)],
  ["date", (value) => parseFormatDate(value) !== undefined],
  ["duration", (value) => parseFormatDuration(value) !== undefined],
  ["datetime", validDateTime],
  ["k8sshortname", validateDnsLabel],
  ["k8slongname", validateDnsSubdomain],
]);

/** Whether a string has the given format. Unknown formats accept every string. */
export function matchesStringFormat(format: string, value: string): boolean {
  return formats.get(format.replaceAll("-", ""))?.(value) ?? true;
}
