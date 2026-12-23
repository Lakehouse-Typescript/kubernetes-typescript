import { setImmediate } from "node:timers/promises";
import { isRecord } from "../api/types.js";

type Context = Record<string, unknown>;
type Evaluate = (expression: string, context: Context) => unknown;

class PendingPolicyVariable extends Error {
  constructor(readonly result: Promise<unknown>) { super("policy variable is pending"); }
}

/** How many milliseconds an expression can take before other requests get their turn. */
const longEvaluation = 20;

export function policyExpressionEvaluator(spec: Context, context: Context, evaluate: Evaluate): (expression: string) => Promise<unknown> {
  const expressions = new Map<string, string>();
  for (const variable of Array.isArray(spec.variables) ? spec.variables : []) {
    if (isRecord(variable) && typeof variable.name === "string" && typeof variable.expression === "string") {
      expressions.set(variable.name, variable.expression);
    }
  }
  const values: Context = {};
  const cache = new Map<string, unknown>();
  const pending = new Set<string>();
  context.variables = values;
  for (const [name, expression] of expressions) {
    Object.defineProperty(values, name, {
      enumerable: true,
      get: () => {
        if (cache.has(name)) return cache.get(name);
        if (pending.has(name)) throw new Error("cyclic variable reference: " + name);
        pending.add(name);
        try {
          const result = evaluate(expression, context);
          if (result instanceof Promise) {
            throw new PendingPolicyVariable(result.then((value: unknown) => { cache.set(name, value); }));
          }
          cache.set(name, result);
          return result;
        } finally {
          pending.delete(name);
        }
      },
    });
  }
  return async (expression) => {
    while (true) {
      const started = performance.now();
      try { return await evaluate(expression, context); }
      catch (error) {
        if (!(error instanceof PendingPolicyVariable)) throw error;
        await error.result;
      } finally {
        if (performance.now() - started > longEvaluation) await setImmediate();
      }
    }
  };
}
