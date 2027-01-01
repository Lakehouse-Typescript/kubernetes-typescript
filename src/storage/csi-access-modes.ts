// A claim selects the modes it needs from the capabilities advertised by the volume.
export function csiAccessModes(volumeModes: unknown, claimModes?: unknown): string[] {
  const values = Array.isArray(claimModes) && claimModes.length ? claimModes : volumeModes;
  const modes = Array.isArray(values) ? values.filter((value): value is string => typeof value === "string") : [];
  const preferred = ["ReadWriteOncePod", "ReadWriteMany", "ReadWriteOnce"].find((mode) => modes.includes(mode));
  if (preferred === undefined) return modes;
  return [preferred, ...modes.filter((mode) => mode !== preferred)];
}
