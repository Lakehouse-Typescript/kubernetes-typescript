import { ApiError } from "./errors.js";
import { isRecord } from "./types.js";

export interface ResponseRepresentation {
  format: "json" | "protobuf" | "yaml";
  version?: "v1" | "v1beta1";
  kind?: "PartialObjectMetadata" | "PartialObjectMetadataList" | "Table";
}

export function negotiateResponseRepresentation(
  accept: string | undefined,
  list: boolean,
  watch: boolean,
  supportsProtobuf: boolean,
  supportsTable: boolean,
): ResponseRepresentation | undefined {
  if (accept === undefined || accept.trim() === "") return undefined;
  const alternatives = accept.split(",").map((part, index) => {
    const [media, ...parameters] = part.trim().split(";").map((entry) => entry.trim());
    const params = new Map(parameters.map((entry) => {
      const separator = entry.indexOf("=");
      return separator < 0 ? [entry.toLowerCase(), ""] :
        [entry.slice(0, separator).trim().toLowerCase(), entry.slice(separator + 1).trim().replace(/^"|"$/g, "")];
    }));
    return { media: media?.toLowerCase(), params, quality: Number(params.get("q") ?? "1"), index };
  }).filter(({ quality }) => Number.isFinite(quality) && quality > 0 && quality <= 1)
    .sort((a, b) => b.quality - a.quality || a.index - b.index);
  const transforms = alternatives.some(({ params }) => params.has("as"));
  for (const { media, params } of alternatives) {
    const format = media === "application/vnd.kubernetes.protobuf" ? "protobuf" :
      media === "application/json" || media === "application/*" || media === "*/*" ? "json" :
        media === "application/yaml" && !watch ? "yaml" : undefined;
    const stream = params.get("stream");
    if (format === undefined || (stream !== undefined && stream !== "" && (!watch || stream !== "watch"))) continue;
    const kind = params.get("as");
    if (kind === undefined && !params.has("g") && !params.has("v")) {
      // Without a transform, JSON and Protobuf keep the server's own preference between the two.
      if (!transforms && format !== "yaml") return undefined;
      if (format !== "protobuf" || supportsProtobuf) return { format };
      continue;
    }
    const version = params.get("v");
    if (kind === "Table" && params.get("g") === "meta.k8s.io" && (version === "v1" || version === "v1beta1") &&
        (media === "application/json" || format === "yaml") && supportsTable) return { format, version, kind };
    const expectedKind = list && !watch ? "PartialObjectMetadataList" : "PartialObjectMetadata";
    if (params.get("g") !== "meta.k8s.io" || (version !== "v1" && version !== "v1beta1") || kind !== expectedKind) continue;
    return { format, version, kind: expectedKind };
  }
  throw new ApiError("NotAcceptable", "the requested response representation is not available; " +
    "only the following media types are accepted: application/json, application/yaml, application/vnd.kubernetes.protobuf");
}

function projectMetadata(value: unknown, representation: ResponseRepresentation, owned: boolean): unknown {
  if (representation.kind === undefined || representation.kind === "Table" || representation.version === undefined || !isRecord(value) ||
      !isRecord(value.metadata) || (value.kind === "Status" && value.apiVersion === "v1")) return value;
  const apiVersion = "meta.k8s.io/" + representation.version;
  if (representation.kind === "PartialObjectMetadataList" && Array.isArray(value.items)) {
    const itemRepresentation = { ...representation, kind: "PartialObjectMetadata" } as const;
    return {
      apiVersion, kind: representation.kind, metadata: owned ? value.metadata : structuredClone(value.metadata),
      items: value.items.map((item: unknown) => projectMetadata(item, itemRepresentation, owned)),
    };
  }
  if (representation.kind === "PartialObjectMetadata") {
    return { apiVersion, kind: representation.kind, metadata: owned ? value.metadata : structuredClone(value.metadata) };
  }
  return value;
}

export function projectPartialMetadata(value: unknown, representation: ResponseRepresentation): unknown {
  return projectMetadata(value, representation, false);
}

// The caller transfers ownership of the input and may consume the result.
export function projectOwnedPartialMetadata(value: unknown, representation: ResponseRepresentation): unknown {
  return projectMetadata(value, representation, true);
}
