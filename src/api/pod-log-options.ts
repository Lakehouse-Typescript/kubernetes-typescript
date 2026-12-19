import { ApiError, invalid } from "./errors.js";

export interface PodLogOptions {
  container?: string;
  follow: boolean;
  previous: boolean;
  timestamps: boolean;
  insecureSkipTLSVerifyBackend: boolean;
  tailLines?: number;
  limitBytes?: number;
  sinceSeconds?: number;
  sinceTime?: bigint;
}

export function logTimestamp(value: string): bigint | undefined {
  const match = /^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:\d{2})$/.exec(value);
  if (!match) return undefined;
  const local = Date.parse(match[1]! + "Z");
  if (!Number.isFinite(local) || new Date(local).toISOString().slice(0, 19) !== match[1]) return undefined;
  const milliseconds = Date.parse(match[1]! + match[3]!);
  if (!Number.isFinite(milliseconds)) return undefined;
  return BigInt(milliseconds) * 1_000_000n + BigInt((match[2] ?? "").padEnd(9, "0") || "0");
}

export function formatLogTimestamp(value: bigint): string {
  const nanos = (value % 1_000_000_000n + 1_000_000_000n) % 1_000_000_000n;
  const seconds = (value - nanos) / 1_000_000_000n;
  return new Date(Number(seconds * 1000n)).toISOString().replace(/\.\d{3}Z$/, `.${nanos.toString().padStart(9, "0")}Z`);
}

export function parsePodLogOptions(query: URLSearchParams, name?: string): PodLogOptions {
  const boolean = (key: string): boolean => {
    const value = query.get(key);
    if (value === null || value === "" || /^(0|f|F|false|FALSE|False)$/.test(value)) return false;
    if (/^(1|t|T|true|TRUE|True)$/.test(value)) return true;
    throw new ApiError("BadRequest", `Unable to decode ${key}`);
  };
  const integer = (key: string): number | undefined => {
    const value = query.get(key);
    if (value === null || value === "") return undefined;
    if (!/^-?\d+$/.test(value) || !Number.isSafeInteger(Number(value))) throw new ApiError("BadRequest", `Unable to decode ${key}`);
    return Number(value);
  };
  const tailLines = integer("tailLines");
  const limitBytes = integer("limitBytes");
  const sinceSeconds = integer("sinceSeconds");
  const time = query.get("sinceTime");
  const sinceTime = time === null || time === "" ? undefined : logTimestamp(time);
  if (time && sinceTime === undefined) throw new ApiError("BadRequest", "Unable to decode sinceTime");
  const causes: Array<{ reason: string; message: string; field: string }> = [];
  const add = (field: string, message: string) => causes.push({ reason: "FieldValueInvalid", field, message });
  if (tailLines !== undefined && tailLines < 0) add("tailLines", "must be greater than or equal to 0");
  if (limitBytes !== undefined && limitBytes < 1) add("limitBytes", "must be greater than 0");
  if (sinceSeconds !== undefined && sinceSeconds < 1) add("sinceSeconds", "must be greater than 0");
  if (sinceSeconds !== undefined && sinceTime !== undefined) add("", "at most one of sinceTime or sinceSeconds may be specified");
  if (query.has("stream")) add("stream", "may not be specified");
  if (causes.length) throw invalid("PodLogOptions", name, causes);
  return {
    ...(query.get("container") ? { container: query.get("container")! } : {}),
    follow: boolean("follow"), previous: boolean("previous"), timestamps: boolean("timestamps"),
    insecureSkipTLSVerifyBackend: boolean("insecureSkipTLSVerifyBackend"),
    ...(tailLines === undefined ? {} : { tailLines }),
    ...(limitBytes === undefined ? {} : { limitBytes }),
    ...(sinceSeconds === undefined ? {} : { sinceSeconds }),
    ...(sinceTime === undefined ? {} : { sinceTime }),
  };
}
