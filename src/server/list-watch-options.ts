import { ApiError } from "../api/errors.js";
import type { StatusCause } from "../api/types.js";

function queryBoolean(value: string | null): boolean | undefined {
  if (value === null) return undefined;
  return value !== "0" && value.toLowerCase() !== "false";
}

export interface ListWatchOptions {
  resourceVersion: string;
  resourceVersionMatch: string;
  sendInitialEvents?: boolean;
  allowBookmarks: boolean;
}

export function listWatchOptions(query: URLSearchParams, watch: boolean): ListWatchOptions {
  const resourceVersion = query.get("resourceVersion") ?? "";
  let resourceVersionMatch = query.get("resourceVersionMatch") ?? "";
  let sendInitialEvents = queryBoolean(query.get("sendInitialEvents"));
  const allowBookmarks = queryBoolean(query.get("allowWatchBookmarks")) === true;
  if (watch && sendInitialEvents === undefined && resourceVersionMatch === "" &&
    (resourceVersion === "" || resourceVersion === "0")) {
    sendInitialEvents = true;
    resourceVersionMatch = "NotOlderThan";
  }
  const causes: StatusCause[] = [];
  const forbidden = (field: string, message: string): void => {
    causes.push({ reason: "FieldValueForbidden", field, message });
  };
  const unsupported = (value: string): void => {
    causes.push({ reason: "FieldValueNotSupported", field: "resourceVersionMatch", message: "unsupported value " + JSON.stringify(value) });
  };
  if (watch) {
    if (sendInitialEvents !== undefined && resourceVersionMatch !== "NotOlderThan") {
      forbidden("resourceVersionMatch", "sendInitialEvents requires resourceVersionMatch=NotOlderThan");
    }
    if (resourceVersionMatch !== "") {
      if (sendInitialEvents === undefined) forbidden("resourceVersionMatch", "resourceVersionMatch requires sendInitialEvents");
      if (resourceVersionMatch !== "NotOlderThan") unsupported(resourceVersionMatch);
      if ((query.get("continue") ?? "") !== "") forbidden("resourceVersionMatch", "resourceVersionMatch is forbidden with continue");
    }
  } else {
    if (sendInitialEvents !== undefined) forbidden("sendInitialEvents", "sendInitialEvents is forbidden for list");
    if (resourceVersionMatch !== "") {
      if (resourceVersion === "") forbidden("resourceVersionMatch", "resourceVersionMatch requires resourceVersion");
      if ((query.get("continue") ?? "") !== "") forbidden("resourceVersionMatch", "resourceVersionMatch is forbidden with continue");
      if (resourceVersionMatch !== "Exact" && resourceVersionMatch !== "NotOlderThan") unsupported(resourceVersionMatch);
      if (resourceVersionMatch === "Exact" && resourceVersion === "0") {
        forbidden("resourceVersionMatch", "resourceVersionMatch=Exact is forbidden for resourceVersion 0");
      }
    }
  }
  if (causes.length > 0) {
    throw new ApiError("Invalid", 'ListOptions.meta.k8s.io "" is invalid: ' +
      causes.map((cause) => cause.field + ": " + cause.message).join(", "),
    { group: "meta.k8s.io", kind: "ListOptions", causes });
  }
  return { resourceVersion, resourceVersionMatch, sendInitialEvents, allowBookmarks };
}
