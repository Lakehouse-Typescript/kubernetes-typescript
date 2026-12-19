import { isRecord, type StatusCause } from "./types.js";
import { validPortName } from "./validation-names.js";

function portNumber(value: unknown): boolean {
  return typeof value === "number" && Number.isInteger(value) && value >= 1 && value <= 65535;
}

export function validateContainerPortsAndVolumes(
  spec: Record<string, unknown>, path: string, causes: StatusCause[], pod: boolean,
): void {
  const volumes = new Map<string, Record<string, unknown>>();
  if (Array.isArray(spec.volumes)) for (const volume of spec.volumes) {
    if (isRecord(volume) && typeof volume.name === "string") volumes.set(volume.name, volume);
  }
  const add = (field: string, message: string, reason = "FieldValueInvalid"): void => {
    causes.push({ reason, field, message });
  };
  const regularHostPorts = new Set<string>();
  for (const group of ["containers", "initContainers", "ephemeralContainers"]) {
    const containers = spec[group];
    if (!Array.isArray(containers)) continue;
    containers.forEach((container: unknown, index: number) => {
      if (!isRecord(container)) return;
      const base = `${path}.${group}[${index}]`;
      const hostPorts = group === "containers" ? regularHostPorts : new Set<string>();
      const names = new Set<string>();
      if (Array.isArray(container.ports)) container.ports.forEach((port: unknown, portIndex: number) => {
        if (!isRecord(port)) return;
        const field = `${base}.ports[${portIndex}]`;
        if (typeof port.name === "string" && port.name !== "") {
          if (!validPortName(port.name)) add(field + ".name", "must be a valid port name");
          else if (names.has(port.name)) add(field + ".name", "must be unique within the container", "FieldValueDuplicate");
          else names.add(port.name);
        }
        if (port.containerPort == null || port.containerPort === 0) add(field + ".containerPort", "Required value", "FieldValueRequired");
        else if (!portNumber(port.containerPort)) add(field + ".containerPort", "must be between 1 and 65535");
        if (port.hostPort != null && port.hostPort !== 0 && !portNumber(port.hostPort)) {
          add(field + ".hostPort", "must be between 1 and 65535");
        }
        if (port.protocol != null && !["TCP", "UDP", "SCTP"].includes(String(port.protocol))) {
          add(field + ".protocol", "must be TCP, UDP, or SCTP", "FieldValueNotSupported");
        }
        if (group === "containers" && spec.hostNetwork === true &&
          (pod || (port.hostPort ?? 0) !== 0) && port.hostPort !== port.containerPort) {
          add(field + ".hostPort", "must match containerPort when hostNetwork is true");
        }
        if (group !== "ephemeralContainers" && typeof port.hostPort === "number" && port.hostPort !== 0) {
          const key = `${String(port.protocol ?? "TCP")}/${String(port.hostIP ?? "")}/${port.hostPort}`;
          if (hostPorts.has(key)) add(field + ".hostPort", "must be unique for the protocol and host IP", "FieldValueDuplicate");
          hostPorts.add(key);
        }
      });

      const mounts = Array.isArray(container.volumeMounts) ? container.volumeMounts.filter(isRecord) : [];
      const devices = Array.isArray(container.volumeDevices) ? container.volumeDevices.filter(isRecord) : [];
      const mountNames = new Map<string, string>(), deviceNames = new Map<string, string>();
      for (const mount of mounts) mountNames.set(String(mount.name ?? ""), String(mount.mountPath ?? ""));
      for (const device of devices) deviceNames.set(String(device.name ?? ""), String(device.devicePath ?? ""));
      const devicePaths = new Set(deviceNames.values()), mountPaths = new Set(mountNames.values());
      const seenMountPaths = new Set<string>();
      if (Array.isArray(container.volumeMounts)) container.volumeMounts.forEach((mount: unknown, mountIndex: number) => {
        if (!isRecord(mount)) return;
        const field = `${base}.volumeMounts[${mountIndex}]`;
        const name = String(mount.name ?? ""), target = String(mount.mountPath ?? "");
        if (!name) add(field + ".name", "Required value", "FieldValueRequired");
        if (!volumes.has(name)) add(field + ".name", "volume was not found", "FieldValueNotFound");
        if (!target) add(field + ".mountPath", "Required value", "FieldValueRequired");
        if (seenMountPaths.has(target)) add(field + ".mountPath", "must be unique");
        seenMountPaths.add(target);
        if (deviceNames.has(name)) add(field + ".name", "must not also be used in volumeDevices");
        if (devicePaths.has(target)) add(field + ".mountPath", "must not also be used in volumeDevices");
      });
      const seenDeviceNames = new Set<string>(), seenDevicePaths = new Set<string>();
      if (Array.isArray(container.volumeDevices)) container.volumeDevices.forEach((device: unknown, deviceIndex: number) => {
        if (!isRecord(device)) return;
        const field = `${base}.volumeDevices[${deviceIndex}]`;
        const name = String(device.name ?? ""), target = String(device.devicePath ?? "");
        const volume = volumes.get(name);
        if (!name) add(field + ".name", "Required value", "FieldValueRequired");
        if (seenDeviceNames.has(name)) add(field + ".name", "must be unique");
        if (volume === undefined) add(field + ".name", "volume was not found", "FieldValueNotFound");
        else if (volume.persistentVolumeClaim == null && volume.ephemeral == null) {
          add(field + ".name", "block devices require a persistentVolumeClaim or ephemeral volume");
        }
        if (!target) add(field + ".devicePath", "Required value", "FieldValueRequired");
        if (seenDevicePaths.has(target)) add(field + ".devicePath", "must be unique");
        if (target.split("/").includes("..")) add(field + ".devicePath", "must not contain backsteps");
        else seenDevicePaths.add(target);
        if (name) seenDeviceNames.add(name);
        if (mountNames.has(name)) add(field + ".name", "must not also be used in volumeMounts");
        if (mountPaths.has(target)) add(field + ".devicePath", "must not also be used in volumeMounts");
      });
    });
  }
}
