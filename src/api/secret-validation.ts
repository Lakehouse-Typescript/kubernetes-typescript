import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";

function add(causes: StatusCause[], field: string, message: string, reason = "FieldValueRequired"): void {
  causes.push({ reason, field, message });
}

function validJSONMap(data: string): boolean {
  try {
    const value: unknown = JSON.parse(Buffer.from(data, "base64").toString("utf8"));
    if (value !== null && !isRecord(value)) return false;
    const pending: unknown[] = [value];
    while (pending.length) {
      const item = pending.pop();
      if (typeof item === "number" && !Number.isFinite(item)) return false;
      if (Array.isArray(item)) for (const child of item) pending.push(child);
      else if (isRecord(item)) for (const child of Object.values(item)) pending.push(child);
    }
    return true;
  } catch {
    return false;
  }
}

export function secretTypeCauses(object: KubernetesObject): StatusCause[] {
  const causes: StatusCause[] = [];
  const data = isRecord(object.data) ? object.data : {};
  const required = (key: string): void => {
    if (!Object.hasOwn(data, key)) add(causes, "data[" + key + "]", "is required");
  };
  switch (object.type) {
    case "kubernetes.io/service-account-token":
      if (!object.metadata.annotations?.["kubernetes.io/service-account.name"]) {
        add(causes, "metadata.annotations[kubernetes.io/service-account.name]", "service account name is required");
      }
      break;
    case "kubernetes.io/dockercfg":
    case "kubernetes.io/dockerconfigjson": {
      const key = object.type === "kubernetes.io/dockercfg" ? ".dockercfg" : ".dockerconfigjson";
      required(key);
      const value = data[key];
      if (typeof value === "string" && !validJSONMap(value)) {
        add(causes, "data[" + key + "]", "must contain a JSON object", "FieldValueInvalid");
      }
      break;
    }
    case "kubernetes.io/basic-auth":
      if (!Object.hasOwn(data, "username") && !Object.hasOwn(data, "password")) {
        required("username");
        required("password");
      }
      break;
    case "kubernetes.io/ssh-auth":
      if (typeof data["ssh-privatekey"] !== "string" || data["ssh-privatekey"] === "") {
        add(causes, "data[ssh-privatekey]", "is required");
      }
      break;
    case "kubernetes.io/tls":
      required("tls.crt");
      required("tls.key");
      break;
  }
  return causes;
}
