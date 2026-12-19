import { isDeepStrictEqual } from "node:util";
import { record } from "./json.js";
import type { KubernetesObject, StatusCause } from "./types.js";
import { parseResourceQuantity } from "../scheduler/quantities.js";

export const podLevelResizeFeature = "InPlacePodLevelResourcesVerticalScaling";

export function nodeDeclaredFeatureCauses(node: KubernetesObject): StatusCause[] {
  const features = node.status?.declaredFeatures;
  if (!Array.isArray(features)) return [];
  const causes: StatusCause[] = [];
  features.forEach((feature: unknown, index: number) => {
    const field = `status.declaredFeatures[${index}]`;
    if (typeof feature !== "string" || feature.length > 253 || !/^[A-Z][a-zA-Z0-9]*(\/[a-zA-Z][a-zA-Z0-9]*)*$/.test(feature)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be a valid declared feature name", field });
    } else if (index > 0 && typeof features[index - 1] === "string" && feature <= features[index - 1]) {
      causes.push({ reason: feature === features[index - 1] ? "FieldValueDuplicate" : "FieldValueInvalid",
        message: "features must be unique and sorted alphabetically", field });
    }
  });
  return causes;
}

function normalizedResources(value: unknown): unknown {
  const result = structuredClone(record(value) ?? {});
  for (const section of ["requests", "limits"]) {
    const resources = record(result[section]);
    if (!resources) continue;
    for (const [name, quantity] of Object.entries(resources)) resources[name] = parseResourceQuantity(quantity, name) ?? quantity;
    if (Object.keys(resources).length === 0) delete result[section];
  }
  return result;
}

export function podLevelResizeNeedsNodeFeature(pod: KubernetesObject, previous: KubernetesObject): boolean {
  return typeof pod.spec?.nodeName === "string" && pod.spec.nodeName !== "" &&
    !isDeepStrictEqual(normalizedResources(pod.spec.resources), normalizedResources(previous.spec?.resources));
}
