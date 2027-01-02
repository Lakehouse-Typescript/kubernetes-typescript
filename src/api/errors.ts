import type { KubernetesStatus, StatusCause } from "./types.js";

export type ApiErrorReason =
  | "BadRequest"
  | "UnsupportedMediaType"
  | "NotAcceptable"
  | "NotFound"
  | "AlreadyExists"
  | "Conflict"
  | "Invalid"
  | "MethodNotAllowed"
  | "Gone"
  | "Timeout"
  | "TooManyRequests"
  | "RequestEntityTooLarge"
  | "Unauthorized"
  | "Forbidden"
  | "InternalError"
  | "ServiceUnavailable";

const defaultCodes: Record<ApiErrorReason, number> = {
  BadRequest: 400,
  UnsupportedMediaType: 415,
  NotAcceptable: 406,
  Unauthorized: 401,
  Forbidden: 403,
  NotFound: 404,
  MethodNotAllowed: 405,
  Conflict: 409,
  Gone: 410,
  Invalid: 422,
  TooManyRequests: 429,
  RequestEntityTooLarge: 413,
  Timeout: 504,
  InternalError: 500,
  ServiceUnavailable: 503,
  AlreadyExists: 409,
};

export class ApiError extends Error {
  readonly code: number;

  constructor(
    readonly reason: ApiErrorReason,
    message: string,
    readonly details: {
      name?: string;
      group?: string;
      kind?: string;
      uid?: string;
      causes?: StatusCause[];
      retryAfterSeconds?: number;
    } = {},
    code = defaultCodes[reason],
    private readonly statusReason?: string,
  ) {
    super(message);
    this.name = "ApiError";
    this.code = code;
  }

  toStatus(): KubernetesStatus {
    return {
      apiVersion: "v1",
      kind: "Status",
      metadata: {},
      status: "Failure",
      message: this.message,
      reason: this.statusReason ?? this.reason,
      details: Object.keys(this.details).length === 0 ? undefined : this.details,
      code: this.code,
    };
  }
}

export function notFound(kind: string, name: string, namespace?: string): ApiError {
  const scope = namespace === undefined ? "" : " in namespace " + namespace;
  return new ApiError("NotFound", kind + " " + name + " not found" + scope, {
    name,
    kind,
  });
}

export function objectModified(kind: string, name: string | undefined): ApiError {
  return new ApiError("Conflict", "the object has been modified; please apply your changes to the latest version and try again", { name, kind });
}

export function namespaceTerminating(name: string): ApiError {
  return new ApiError("Forbidden", "unable to create new content in namespace " + name + " because it is being terminated", {
    causes: [{ reason: "NamespaceTerminating", message: "namespace " + name + " is being terminated", field: "metadata.namespace" }],
  });
}

export function isNamespaceTerminating(error: unknown): boolean {
  return error instanceof ApiError && error.reason === "Forbidden" &&
    error.details.causes?.some((cause) => cause.reason === "NamespaceTerminating") === true;
}

export function tooLargeResourceVersion(requested: bigint, current: bigint): ApiError {
  return new ApiError("Timeout", "Too large resource version: " + requested + ", current: " + current, {
    causes: [{ reason: "ResourceVersionTooLarge", message: "Too large resource version" }],
  }, 504);
}

export function resourceExpired(message: string): ApiError {
  return new ApiError("Gone", message, {}, 410, "Expired");
}

export function invalid(
  kind: string,
  name: string | undefined,
  causes: StatusCause[],
  message?: string,
): ApiError {
  const fields = [...new Set(causes.map((cause) => [cause.field, cause.message].filter((part) => part !== undefined && part !== "").join(": ")).filter(Boolean))];
  const description = kind + " " + JSON.stringify(name ?? "") + " is invalid" +
    (fields.length === 0 ? "" : fields.length === 1 ? ": " + fields[0] : ": [" + fields.join(", ") + "]");
  return new ApiError("Invalid", message ?? description, {
    name,
    kind,
    causes,
  });
}

export function isApiError<Value extends ApiError["code"]>(
  error: unknown, code: Value, ...others: Value[]
): error is ApiError & { readonly code: Value };
export function isApiError(error: unknown, ...codes: ApiError["code"][]): error is ApiError;
export function isApiError(error: unknown, ...codes: ApiError["code"][]): error is ApiError {
  return error instanceof ApiError &&
    (codes.length === 0 || codes.includes(error.code));
}
