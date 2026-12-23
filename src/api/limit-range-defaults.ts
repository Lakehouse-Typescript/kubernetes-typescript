import { record, records } from "./json.js";
import type { KubernetesObject } from "./types.js";

/** Fills the container defaults that follow from the other limits: max, then default, then min. */
export function defaultLimitRange(object: KubernetesObject): void {
  for (const item of records(object.spec?.limits)) {
    if (item.type !== "Container") continue;
    const limits = { ...record(item.max), ...record(item.default) };
    const requests = { ...record(item.min), ...limits, ...record(item.defaultRequest) };
    if (Object.keys(limits).length > 0) item.default = limits;
    if (Object.keys(requests).length > 0) item.defaultRequest = requests;
  }
}
