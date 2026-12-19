export type EmulationVersion = "1.36" | "1.37";

export function parseEmulationVersion(value: string | undefined): EmulationVersion {
  if (value === undefined || value === "" || value === "1.37") return "1.37";
  if (value === "1.36") return value;
  throw new Error("emulation version must be 1.36 or 1.37");
}
