const maxUint = (1n << 64n) - 1n;

export class KubernetesSemver {
  private constructor(
    readonly majorVersion: bigint,
    readonly minorVersion: bigint,
    readonly patchVersion: bigint,
    readonly prerelease: Array<string | bigint>,
  ) {}

  static parse(input: string, normalize = false): KubernetesSemver | undefined {
    if (input.length === 0 || input.length > 4096) return undefined;
    if (normalize) {
      const segments = input.replace(/^v/, "").split(".");
      const parts = segments.length > 3 ? [...segments.slice(0, 2), segments.slice(2).join(".")] : segments;
      for (let index = 0; index < parts.length; index++) {
        let part = parts[index] ?? "";
        if (part.length > 1) {
          part = part.replace(/^0+/, "");
          if (!/^[0-9]/.test(part)) part = "0" + part;
          parts[index] = part;
        }
      }
      if (parts.length < 3 && /[+-]/.test(parts.at(-1) ?? "")) return undefined;
      while (parts.length < 3) parts.push("0");
      input = parts.join(".");
    }
    const match = /^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(?:-([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?(?:\+([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?$/.exec(input);
    if (match === null) return undefined;
    const versions = [BigInt(match[1] as string), BigInt(match[2] as string), BigInt(match[3] as string)];
    if (versions.some((value) => value > maxUint)) return undefined;
    const prerelease: Array<string | bigint> = [];
    for (const part of match[4]?.split(".") ?? []) {
      if (/^[0-9]+$/.test(part)) {
        if (part.length > 1 && part.startsWith("0")) return undefined;
        const value = BigInt(part);
        if (value > maxUint) return undefined;
        prerelease.push(value);
      } else prerelease.push(part);
    }
    return new KubernetesSemver(versions[0] as bigint, versions[1] as bigint, versions[2] as bigint, prerelease);
  }

  compare(other: KubernetesSemver): bigint {
    const compare = (a: bigint | string, b: bigint | string): bigint => {
      if (typeof a !== typeof b) return typeof a === "bigint" ? -1n : 1n;
      return a < b ? -1n : a > b ? 1n : 0n;
    };
    for (const [a, b] of [
      [this.majorVersion, other.majorVersion], [this.minorVersion, other.minorVersion], [this.patchVersion, other.patchVersion],
    ] as const) {
      const result = compare(a, b);
      if (result !== 0n) return result;
    }
    if (this.prerelease.length === 0 || other.prerelease.length === 0) {
      return this.prerelease.length === other.prerelease.length ? 0n : this.prerelease.length === 0 ? 1n : -1n;
    }
    for (let index = 0; index < Math.min(this.prerelease.length, other.prerelease.length); index++) {
      const result = compare(this.prerelease[index] as string | bigint, other.prerelease[index] as string | bigint);
      if (result !== 0n) return result;
    }
    return this.prerelease.length < other.prerelease.length ? -1n : this.prerelease.length > other.prerelease.length ? 1n : 0n;
  }
}

