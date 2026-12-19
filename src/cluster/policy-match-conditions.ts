import { isRecord } from "../api/types.js";

export async function policyMatchConditions(
  conditions: unknown,
  evaluate: (expression: string) => unknown,
): Promise<boolean> {
  const errors: string[] = [];
  for (const condition of Array.isArray(conditions) ? conditions : []) {
    if (!isRecord(condition) || typeof condition.expression !== "string") {
      errors.push("match condition requires an expression");
      continue;
    }
    try {
      const result: unknown = await evaluate(condition.expression);
      if (typeof result !== "boolean") throw new Error("match condition must return a boolean");
      if (!result) return false;
    } catch (error) {
      errors.push((typeof condition.name === "string" ? condition.name + ": " : "") +
        (error instanceof Error ? error.message : String(error)));
    }
  }
  if (errors.length > 0) throw new Error(errors.join("; "));
  return true;
}
