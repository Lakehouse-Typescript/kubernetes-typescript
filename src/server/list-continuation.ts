import { ApiError } from "../api/errors.js";
import { isRecord, type KubernetesObject, type KubernetesStatus } from "../api/types.js";
import { compareListKeys, parseStorageRevision } from "../storage/object-store.js";

export interface ListCursor {
  resource: string;
  namespace?: string;
  selector: string;
  resourceVersion: string;
  lastNamespace: string;
  lastName: string;
}

export function compareListCursor(object: KubernetesObject, cursor: ListCursor): number {
  return compareListKeys(object.metadata.namespace ?? "", object.metadata.name ?? "", cursor.lastNamespace, cursor.lastName);
}

export class ListContinuationTokens {
  // The cursor is portable across replicas. Authorization is applied to each
  // list request, and the resource and namespace are checked against the cursor.
  encode(cursor: ListCursor): string {
    const revision = parseStorageRevision(cursor.resourceVersion);
    if (revision === 0n) throw new Error("cannot continue a list at resourceVersion 0");
    const fields = JSON.stringify({
      start: cursor.lastNamespace + "/" + cursor.lastName + "\0",
      resource: cursor.resource, namespace: cursor.namespace, selector: cursor.selector,
    });
    const payload = '{"v":"meta.k8s.io/v1","rv":' + revision.toString() + "," + fields.slice(1);
    return Buffer.from(payload, "utf8").toString("base64url");
  }

  decode(token: string): ListCursor | undefined {
    if (token.length > 16_384 || !/^[A-Za-z0-9_-]+$/.test(token)) return undefined;
    const bytes = Buffer.from(token, "base64url");
    if (bytes.toString("base64url") !== token) return undefined;
    const payload = bytes.toString("utf8");
    const version = /^\{"v":"meta\.k8s\.io\/v1","rv":(\d+),/.exec(payload)?.[1];
    if (version === undefined) return undefined;
    try {
      if (parseStorageRevision(version) === 0n) return undefined;
      const cursor: unknown = JSON.parse(payload);
      if (!isRecord(cursor) || typeof cursor.start !== "string" || typeof cursor.resource !== "string" ||
        typeof cursor.selector !== "string" || (cursor.namespace !== undefined && typeof cursor.namespace !== "string")) return undefined;
      if (!cursor.start.endsWith("\0")) return undefined;
      const parts = cursor.start.slice(0, -1).split("/");
      const [lastNamespace, lastName] = parts;
      if (parts.length !== 2 || lastNamespace === undefined || lastName === undefined || lastName === "" ||
        lastNamespace.includes("\0") || lastName.includes("\0") || lastName === "." || lastName === "..") return undefined;
      return { resource: cursor.resource, namespace: cursor.namespace, selector: cursor.selector,
        resourceVersion: version, lastNamespace, lastName };
    } catch {
      return undefined;
    }
  }
}

export class ExpiredListContinuation extends ApiError {
  constructor(private readonly token: string) {
    super("Gone", "the list snapshot has expired; the replacement token resumes from the last key", {}, 410, "Expired");
  }

  override toStatus(): KubernetesStatus {
    return { ...super.toStatus(), metadata: { continue: this.token } };
  }
}

export function isExpiredListContinuation<Value extends ExpiredListContinuation["code"]>(
  error: unknown, code: Value, ...others: Value[]
): error is ExpiredListContinuation & { readonly code: Value };
export function isExpiredListContinuation(error: unknown, ...codes: ExpiredListContinuation["code"][]): error is ExpiredListContinuation;
export function isExpiredListContinuation(error: unknown, ...codes: ExpiredListContinuation["code"][]): error is ExpiredListContinuation {
  return error instanceof ExpiredListContinuation &&
    (codes.length === 0 || codes.includes(error.code));
}
