import { ApiError } from "./errors.js";
import { isRecord } from "./types.js";

export interface ResponseRepresentation {
  format: "json" | "protobuf";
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
  if (accept === undefined || !/(?:^|;)\s*as\s*=/i.test(accept)) return undefined;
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
  for (const { media, params } of alternatives) {
    const format = media === "application/vnd.kubernetes.protobuf" ? "protobuf" :
      media === "application/json" || media === "application/*" || media === "*/*" ? "json" : undefined;
    const stream = params.get("stream");
    if (format === undefined || (stream !== undefined && stream !== "" && (!watch || stream !== "watch"))) continue;
    const kind = params.get("as");
    if (kind === undefined && !params.has("g") && !params.has("v")) {
      if (format === "json" || supportsProtobuf) return { format };
      continue;
    }
    const version = params.get("v");
    if (kind === "Table" && params.get("g") === "meta.k8s.io" && (version === "v1" || version === "v1beta1") &&
        media === "application/json" && supportsTable) return { format: "json", version, kind };
    const expectedKind = list && !watch ? "PartialObjectMetadataList" : "PartialObjectMetadata";
    if (params.get("g") !== "meta.k8s.io" || (version !== "v1" && version !== "v1beta1") || kind !== expectedKind) continue;
    return { format, version, kind: expectedKind };
  }
  throw new ApiError("NotAcceptable", "the requested response representation is not available");
}

export function projectPartialMetadata(value: unknown, representation: ResponseRepresentation): unknown {
  if (representation.kind === undefined || representation.kind === "Table" || representation.version === undefined || !isRecord(value) ||
      !isRecord(value.metadata) || (value.kind === "Status" && value.apiVersion === "v1")) return value;
  const apiVersion = "meta.k8s.io/" + representation.version;
  if (representation.kind === "PartialObjectMetadataList" && Array.isArray(value.items)) {
    return {
      apiVersion, kind: representation.kind, metadata: structuredClone(value.metadata),
      items: value.items.map((item: unknown) => projectPartialMetadata(item, { ...representation, kind: "PartialObjectMetadata" })),
    };
  }
  if (representation.kind === "PartialObjectMetadata") {
    return { apiVersion, kind: representation.kind, metadata: structuredClone(value.metadata) };
  }
  return value;
}
