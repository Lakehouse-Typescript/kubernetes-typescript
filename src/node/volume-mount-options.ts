export function resolveRecursiveReadOnly(mount: Record<string, unknown>, supported: boolean): boolean {
  const mode = mount.recursiveReadOnly;
  if (mode == null || mode === "Disabled") return false;
  const name = String(mount.name ?? "");
  if (mount.readOnly !== true) throw new Error(`Volume ${name} requests recursive read only but is not read only`);
  if (mount.mountPropagation != null && mount.mountPropagation !== "None") {
    throw new Error(`Volume ${name} requests recursive read only with incompatible mount propagation`);
  }
  if (mode === "IfPossible") return supported;
  if (mode === "Enabled") {
    if (!supported) throw new Error(`Volume ${name} requests recursive read only, which the runtime does not support`);
    return true;
  }
  throw new Error(`Volume ${name} has an unknown recursive read only mode`);
}

export function bindMountOptions(mount: Record<string, unknown>): string[] {
  if (mount.bindMountOptions == null) return [];
  if (!Array.isArray(mount.bindMountOptions)) throw new Error("bindMountOptions must be an array");
  const options: string[] = [];
  for (const option of mount.bindMountOptions) {
    if (typeof option !== "string" || !["noexec", "nodev", "nosuid"].includes(option) || options.includes(option)) {
      throw new Error("bindMountOptions must contain unique noexec, nodev, or nosuid values");
    }
    options.push(option);
  }
  return options;
}
