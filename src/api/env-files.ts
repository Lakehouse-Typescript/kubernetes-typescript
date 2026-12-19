import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";
import { workloadPodSpec } from "./pod-defaults.js";

function visitEnvironment(spec: Record<string, unknown>, visit: (env: Record<string, unknown>, field: string) => void, path: string): void {
  for (const group of ["containers", "initContainers", "ephemeralContainers"]) {
    if (!Array.isArray(spec[group])) continue;
    spec[group].forEach((container: unknown, index: number) => {
      if (!isRecord(container) || !Array.isArray(container.env)) return;
      container.env.forEach((env: unknown, envIndex: number) => {
        if (isRecord(env)) visit(env, `${path}.${group}[${index}].env[${envIndex}]`);
      });
    });
  }
}

export function dropDisabledEnvFiles(object: KubernetesObject, previous?: KubernetesObject): void {
  let inUse = false;
  const old = previous === undefined ? undefined : workloadPodSpec(previous);
  if (old !== undefined) visitEnvironment(old.spec, (env) => {
    if (isRecord(env.valueFrom) && env.valueFrom.fileKeyRef != null) inUse = true;
  }, old.path);
  const workload = workloadPodSpec(object);
  if (!inUse && workload !== undefined) visitEnvironment(workload.spec, (env) => {
    if (isRecord(env.valueFrom)) delete env.valueFrom.fileKeyRef;
  }, workload.path);
}

export function validateEnvFiles(spec: Record<string, unknown>, path: string, causes: StatusCause[]): void {
  const volumes = new Map<string, Record<string, unknown>>();
  if (Array.isArray(spec.volumes)) for (const volume of spec.volumes) {
    if (isRecord(volume) && typeof volume.name === "string") volumes.set(volume.name, volume);
  }
  visitEnvironment(spec, (env, field) => {
    if (!isRecord(env.valueFrom)) return;
    const source = env.valueFrom;
    const ref = source.fileKeyRef;
    if (ref == null) return;
    const base = field + ".valueFrom.fileKeyRef";
    const add = (key: string, message: string, reason = "FieldValueInvalid"): void => {
      causes.push({ reason, message, field: base + "." + key });
    };
    if (!isRecord(ref)) return;
    if (typeof ref.key !== "string" || ref.key === "") add("key", "is required", "FieldValueRequired");
    else if (!/^[\x20-\x3c\x3e-\x7e]+$/.test(ref.key)) add("key", "must contain printable ASCII characters other than =");
    const name = ref.volumeName;
    if (typeof name !== "string" || name === "") add("volumeName", "is required", "FieldValueRequired");
    else if (name.length > 63 || !/^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(name)) add("volumeName", "must be a DNS label");
    else if (!volumes.has(name)) add("volumeName", "volume was not found", "FieldValueNotFound");
    else if (!isRecord(volumes.get(name)?.emptyDir)) add("volumeName", "referenced volume must be of type emptyDir");
    if (typeof ref.path !== "string" || ref.path === "") add("path", "is required", "FieldValueRequired");
    else if (ref.path.startsWith("/") || ref.path.startsWith("..") || ref.path.split(/[\\/]/).includes("..")) {
      add("path", "must be a relative path without backsteps");
    }
  }, path);
}
