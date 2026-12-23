import { ApiError } from "../api/errors.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import { isRecord } from "../api/types.js";
import type { ParsedRoute } from "./request-route.js";

function requestedName(route: ParsedRoute, body: unknown): string {
  if (route.name !== undefined) return route.name;
  const metadata = isRecord(body) && isRecord(body.metadata) ? body.metadata : {};
  if (typeof metadata.name === "string" && metadata.name !== "") return metadata.name;
  return typeof metadata.generateName === "string" ? metadata.generateName : "";
}

function failedResource(kind: string | undefined, resource: ResourceDefinition, registry: ResourceRegistry): ResourceDefinition | undefined {
  if (kind === undefined || kind === resource.kind || kind === resource.plural) return resource;
  const candidates = registry.list().filter((candidate) => candidate.kind === kind);
  return candidates.find((candidate) => candidate.group === resource.group) ??
    candidates.find((candidate) => candidate.group === "") ?? candidates[0];
}

/**
 * Gives an error raised while serving a resource the message and details that kube-apiserver sends.
 * kubectl and client-go print the message and read the plural resource name and group from the details.
 */
export function resourceRequestError(
  error: ApiError, route: ParsedRoute, resource: ResourceDefinition, registry: ResourceRegistry, body: unknown,
): ApiError {
  const { details, message, reason } = error;
  // A webhook's denial is passed on as the webhook wrote it.
  if (message.startsWith('admission webhook "')) return error;
  const policyDenial = message.startsWith("ValidatingAdmissionPolicy '");
  if (!policyDenial && !["AlreadyExists", "Conflict", "Forbidden", "Invalid", "NotFound"].includes(reason)) return error;

  const target = failedResource(details.kind, resource, registry);
  if (target === undefined) return error;
  const name = details.name ?? (target === resource ? requestedName(route, body) : "");
  const group = target.group === "" ? {} : { group: target.group };
  const qualified = target.plural + (target.group === "" ? "" : "." + target.group);
  const describe = (text: string, kind = target.plural): ApiError =>
    new ApiError(reason, text, { ...details, name, ...group, kind }, error.code);

  if (policyDenial || reason === "Forbidden") {
    return / is forbidden: |^forbidden: /.test(message) ? error : describe(`${qualified} ${JSON.stringify(name)} is forbidden: ${message}`);
  }
  if (reason === "Invalid") {
    if (target.group === "" || details.group !== undefined || details.kind !== target.kind) return error;
    const prefix = target.kind + " ";
    return describe(message.startsWith(prefix + '"') ? `${target.kind}.${target.group} ${message.slice(prefix.length)}` : message, target.kind);
  }
  if (name === "" || details.causes?.some((cause) => cause.reason === "FieldManagerConflict")) return error;
  if (reason === "NotFound") {
    return details.kind === undefined ? error : describe(`${qualified} ${JSON.stringify(name)} not found`);
  }
  if (reason === "AlreadyExists") return describe(`${qualified} ${JSON.stringify(name)} already exists`);
  return describe(`Operation cannot be fulfilled on ${qualified} ${JSON.stringify(name)}: ${message}`);
}
