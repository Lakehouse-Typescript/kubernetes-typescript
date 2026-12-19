import type { Environment } from "@marcbachmann/cel-js";

class SetsNamespace {}

export function registerKubernetesSetsCel(environment: Environment): void {
  environment.registerType("KubernetesSetsNamespace", { ctor: SetsNamespace, fields: {} })
    .registerConstant("sets", "KubernetesSetsNamespace", new SetsNamespace());
  const equal = environment.parse("left == right");
  const contains = (values: unknown[], item: unknown): boolean => {
    for (const value of values) {
      try { if (equal({ left: value, right: item }) === true) return true; } catch { /* Values of different types do not match. */ }
    }
    return false;
  };
  const includes = (values: unknown[], items: unknown[]): boolean => items.every((item) => contains(values, item));
  environment.registerFunction("KubernetesSetsNamespace.contains(list<dyn>, list<dyn>): bool", (_ns: unknown, a: unknown[], b: unknown[]) => includes(a, b))
    .registerFunction("KubernetesSetsNamespace.equivalent(list<dyn>, list<dyn>): bool", (_ns: unknown, a: unknown[], b: unknown[]) => includes(a, b) && includes(b, a))
    .registerFunction("KubernetesSetsNamespace.intersects(list<dyn>, list<dyn>): bool", (_ns: unknown, a: unknown[], b: unknown[]) => a.some((item) => contains(b, item)));
}
