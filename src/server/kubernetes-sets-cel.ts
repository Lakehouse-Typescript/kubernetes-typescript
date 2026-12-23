import type { Environment } from "@marcbachmann/cel-js";
import { celEquals, type Evaluator } from "./kubernetes-values-cel.js";

class SetsNamespace {}

export function registerKubernetesSetsCel(environment: Environment): void {
  environment.registerType("KubernetesSetsNamespace", { ctor: SetsNamespace, fields: {} })
    .registerConstant("sets", "KubernetesSetsNamespace", new SetsNamespace());
  const contains = (values: unknown[], item: unknown, evaluator: Evaluator): boolean => values.some((value) => celEquals(value, item, evaluator));
  const includes = (values: unknown[], items: unknown[], evaluator: Evaluator): boolean => items.every((item) => contains(values, item, evaluator));
  environment.registerFunction("KubernetesSetsNamespace.contains(list<dyn>, list<dyn>): bool", function (this: Evaluator, _ns: unknown, a: unknown[], b: unknown[]) {
    return includes(a, b, this);
  }).registerFunction("KubernetesSetsNamespace.equivalent(list<dyn>, list<dyn>): bool", function (this: Evaluator, _ns: unknown, a: unknown[], b: unknown[]) {
    return includes(a, b, this) && includes(b, a, this);
  }).registerFunction("KubernetesSetsNamespace.intersects(list<dyn>, list<dyn>): bool", function (this: Evaluator, _ns: unknown, a: unknown[], b: unknown[]) {
    return a.some((item) => contains(b, item, this));
  });
}
