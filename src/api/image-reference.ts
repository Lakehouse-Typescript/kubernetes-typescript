export interface ImageReference {
  repository: string;
  canonicalRepository: string;
  image: string;
  tag?: string;
  digest?: string;
}

const pathComponent = /^[a-z0-9]+(?:(?:[._]|__|[-]+)[a-z0-9]+)*$/;
const registryHost = /^(?:[a-zA-Z0-9](?:[a-zA-Z0-9-]*[a-zA-Z0-9])?(?:\.[a-zA-Z0-9](?:[a-zA-Z0-9-]*[a-zA-Z0-9])?)*|\[[a-fA-F0-9:]+\])(?::[0-9]+)?$/;
const tagPattern = /^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$/;
const digestLengths: Record<string, number> = { sha256: 64, sha384: 96, sha512: 128 };

export function parseImageReference(input: string): ImageReference {
  const invalid = (): never => { throw new Error("Invalid image reference " + JSON.stringify(input)); };
  if (input === "" || /^[a-f0-9]{64}$/.test(input) || /[\s?#]/.test(input)) return invalid();
  const segments = input.split("@");
  if (segments.length > 2) return invalid();
  const named = segments[0] ?? "";
  const digest = segments[1];
  if (digest !== undefined) {
    const match = /^(sha256|sha384|sha512):([a-f0-9]+)$/.exec(digest);
    if (match === null || match[2]?.length !== digestLengths[match[1] ?? ""]) return invalid();
  }
  const colon = named.lastIndexOf(":");
  const hasTag = colon > named.lastIndexOf("/");
  const tag = hasTag ? named.slice(colon + 1) : undefined;
  const repository = hasTag ? named.slice(0, colon) : named;
  if (tag !== undefined && !tagPattern.test(tag)) return invalid();
  const components = repository.split("/");
  const first = components[0] ?? "";
  const hasRegistry = components.length > 1 &&
    (first === "localhost" || /[.:]/.test(first) || first !== first.toLowerCase() || first.startsWith("["));
  let registry = hasRegistry ? first : "docker.io";
  const path = hasRegistry ? components.slice(1) : components;
  if (!registryHost.test(registry) || path.length === 0 || !path.every((part) => pathComponent.test(part))) return invalid();
  if (registry === "index.docker.io") registry = "docker.io";
  const remote = registry === "docker.io" && path.length === 1 ? ["library", ...path] : path;
  const canonicalRepository = registry + "/" + remote.join("/");
  if (canonicalRepository.length > 255) return invalid();
  return {
    repository, canonicalRepository,
    image: tag === undefined && digest === undefined ? input + ":latest" : input,
    ...(tag === undefined ? {} : { tag }), ...(digest === undefined ? {} : { digest }),
  };
}
