import type { Image__Output } from "../runtime/generated/runtime/v1/Image.js";

type ImageUser = Pick<Image__Output, "uid" | "username">;

export function needsImageUser(security: Record<string, unknown>): boolean {
  return security.runAsNonRoot === true && security.runAsUser == null;
}

export function runAsNonRootError(
  security: Record<string, unknown>, image: ImageUser | null | undefined, pod: string, container: string,
): string | undefined {
  if (security.runAsNonRoot !== true) return undefined;
  const location = `(pod: ${JSON.stringify(pod)}, container: ${container})`;
  if (security.runAsUser != null) {
    if (security.runAsUser === 0) return `container's runAsUser breaks non-root policy ${location}`;
    if (typeof security.runAsUser !== "number" || !Number.isInteger(security.runAsUser) ||
        security.runAsUser < 0 || security.runAsUser > 2147483647) {
      return `container has an invalid runAsUser ${location}`;
    }
    return undefined;
  }
  if (image?.uid == null && image?.username) {
    return `container has runAsNonRoot and image has non-numeric user (${image.username}), cannot verify user is non-root ${location}`;
  }
  const value = image?.uid?.value ?? "0";
  if (!/^-?\d+$/.test(value)) return `container has runAsNonRoot and image has an invalid user id (${value}) ${location}`;
  const uid = BigInt(value);
  if (uid === 0n) return `container has runAsNonRoot and image will run as root ${location}`;
  if (uid < 0n || uid > 2147483647n) return `container has runAsNonRoot and image has an invalid user id (${value}) ${location}`;
  return undefined;
}
