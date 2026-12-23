export function validateDnsLabel(value: string): boolean {
  return value.length > 0 && value.length <= 63 && /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(value);
}

export function validDns1035Label(value: string): boolean {
  return validateDnsLabel(value) && /^[a-z]/.test(value);
}

export function validateDnsSubdomain(value: string): boolean {
  if (value.length < 1 || value.length > 253) return false;
  return value.split(".").every((part) =>
    part.length > 0 && /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(part),
  );
}

export function validQualifiedName(value: unknown): value is string {
  if (typeof value !== "string" || value.length === 0 || value.length > 317) return false;
  const parts = value.split("/");
  if (parts.length > 2) return false;
  const name = parts[parts.length - 1]!;
  if (name.length === 0 || name.length > 63 || !/^[A-Za-z0-9](?:[-A-Za-z0-9_.]*[A-Za-z0-9])?$/.test(name)) return false;
  return parts.length === 1 || validateDnsSubdomain(parts[0]!);
}

export function validPortName(value: string): boolean {
  return value.length <= 15 && /^[-a-z0-9]+$/.test(value) && /[a-z]/.test(value) &&
    !value.includes("--") && !value.startsWith("-") && !value.endsWith("-");
}
