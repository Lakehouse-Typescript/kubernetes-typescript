export function taintInteger(value: unknown): bigint | undefined {
  if (typeof value !== "string" || value.length > 20 || !/^(?:0|-?[1-9][0-9]*)$/.test(value)) return undefined;
  const parsed = BigInt(value);
  return parsed >= -(1n << 63n) && parsed < (1n << 63n) ? parsed : undefined;
}

export function toleratesTaint(
  toleration: Record<string, unknown>, taint: Record<string, unknown>, comparisonOperators = false,
): boolean {
  if (toleration.effect && toleration.effect !== taint.effect) return false;
  if (toleration.key && toleration.key !== taint.key) return false;
  const operator = toleration.operator || "Equal";
  if (operator === "Exists") return true;
  if (operator === "Equal") return (toleration.value ?? "") === (taint.value ?? "");
  if (!comparisonOperators || (operator !== "Lt" && operator !== "Gt")) return false;
  const threshold = taintInteger(toleration.value), value = taintInteger(taint.value);
  return threshold !== undefined && value !== undefined && (operator === "Lt" ? value < threshold : value > threshold);
}
