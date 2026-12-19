import type { Environment } from "@marcbachmann/cel-js";
import { KubernetesSemver } from "../api/kubernetes-semver.js";

export function registerKubernetesSemverCel(environment: Environment): void {
  const parse = (value: string, normalize = false): KubernetesSemver => {
    const version = KubernetesSemver.parse(value, normalize);
    if (version === undefined) throw new Error("invalid semantic version");
    return version;
  };
  environment.registerType("KubernetesSemver", { ctor: KubernetesSemver, fields: {} })
    .registerFunction("semver(string): KubernetesSemver", (value) => parse(value))
    .registerFunction("semver(string, bool): KubernetesSemver", (value, normalize) => parse(value, normalize))
    .registerFunction("isSemver(string): bool", (value) => KubernetesSemver.parse(value) !== undefined)
    .registerFunction("isSemver(string, bool): bool", (value, normalize) => KubernetesSemver.parse(value, normalize) !== undefined)
    .registerFunction("KubernetesSemver.major(): int", (value) => BigInt.asIntN(64, value.majorVersion))
    .registerFunction("KubernetesSemver.minor(): int", (value) => BigInt.asIntN(64, value.minorVersion))
    .registerFunction("KubernetesSemver.patch(): int", (value) => BigInt.asIntN(64, value.patchVersion))
    .registerFunction("KubernetesSemver.isLessThan(KubernetesSemver): bool", (a, b) => a.compare(b) < 0n)
    .registerFunction("KubernetesSemver.isGreaterThan(KubernetesSemver): bool", (a, b) => a.compare(b) > 0n)
    .registerFunction("KubernetesSemver.compareTo(KubernetesSemver): int", (a, b) => a.compare(b))
    .registerOperator("KubernetesSemver == KubernetesSemver: bool", (a, b) => a.compare(b) === 0n);
}
